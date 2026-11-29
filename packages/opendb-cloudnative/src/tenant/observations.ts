import { createHash } from "node:crypto";
import type { Seal } from "./checks.js";

export interface SnapshotReader {
  read(sql: string): Promise<string>;
  // SHA-256 of the complete unaligned, tuples-only output, streamed with one LF per record.
  hashRows(sql: string): Promise<string>;
}

const ident = (s: string) => '"' + s.replaceAll('"', '""') + '"';
const userSchema = "n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'";
const relations = `SELECT c.*, n.nspname FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
  WHERE ${userSchema} AND c.relkind IN ('r','p','v','m','S','f')`;

function roleLiteral(role: string) {
  if (!/^[a-z][a-z0-9_]{0,62}$/.test(role)) throw new Error("Invalid owner role");
  return "'" + role + "'";
}

// Compare grants by role and privilege, independent of ACL storage order and local OIDs.
const roleName = (oid: string) => `(SELECT logical FROM roles WHERE oid=${oid})`;
const acl = (column: string, kind: string, owner: string) => `(SELECT jsonb_agg(
  jsonb_build_array(grantor.logical,grantee.logical,priv.privilege_type,priv.is_grantable)
  ORDER BY grantor.logical COLLATE "C",grantee.logical COLLATE "C",priv.privilege_type COLLATE "C",priv.is_grantable)
  FROM aclexplode(coalesce(${column},acldefault(${kind}::"char",${owner}))) priv
  JOIN roles grantor ON grantor.oid=priv.grantor JOIN roles grantee ON grantee.oid=priv.grantee)`;

export function catalogSqlFor(owner?: string) {
  const physical = owner === undefined ?
    "(SELECT pg_get_userbyid(datdba) FROM pg_database WHERE datname=current_database())" : roleLiteral(owner);
  return `WITH owner_name AS (SELECT ${physical}::text AS name), roles AS (
    SELECT oid,rolname,CASE rolname WHEN name THEN '$owner' WHEN name||'_ro' THEN '$ro'
      WHEN name||'_ops' THEN '$ops' ELSE 'role:'||rolname END AS logical FROM pg_roles CROSS JOIN owner_name
    UNION ALL SELECT 0::oid,'public','$public'
  ), rel AS (${relations}), objects AS (
  SELECT jsonb_build_array('schema', n.nspname,${roleName("n.nspowner")},${acl("n.nspacl", "'n'", "n.nspowner")}) AS item
    FROM pg_namespace n WHERE ${userSchema}
  UNION ALL SELECT jsonb_build_array('relation',r.nspname,r.relname,r.relkind,${roleName("r.relowner")},
    ${acl("r.relacl", "(CASE WHEN r.relkind='S' THEN 's' ELSE 'r' END)", "r.relowner")},r.reloptions,r.relrowsecurity,r.relforcerowsecurity,r.relreplident,
    pg_get_expr(r.relpartbound,r.oid),pg_get_partkeydef(r.oid),
    CASE WHEN r.relkind IN ('m','v') THEN pg_get_viewdef(r.oid) END) FROM rel r
  UNION ALL SELECT jsonb_build_array('column',r.nspname,r.relname,a.attnum,a.attname,format_type(a.atttypid,a.atttypmod),
    a.attnotnull,a.attidentity,a.attgenerated,a.attcollation::regcollation::text,${acl("a.attacl", "'c'", "r.relowner")},pg_get_expr(d.adbin,d.adrelid))
    FROM rel r JOIN pg_attribute a ON a.attrelid=r.oid LEFT JOIN pg_attrdef d ON d.adrelid=r.oid AND d.adnum=a.attnum
    WHERE a.attnum>0 AND NOT a.attisdropped
  UNION ALL SELECT jsonb_build_array('index',r.nspname,r.relname,i.indisvalid,i.indisready,pg_get_indexdef(i.indexrelid))
    FROM rel r JOIN pg_index i ON i.indrelid=r.oid
  UNION ALL SELECT jsonb_build_array('constraint',n.nspname,c.conrelid::regclass::text,c.conname,c.convalidated,pg_get_constraintdef(c.oid))
    FROM pg_constraint c JOIN pg_namespace n ON n.oid=c.connamespace WHERE ${userSchema}
  UNION ALL SELECT jsonb_build_array('trigger',r.nspname,r.relname,t.tgenabled,pg_get_triggerdef(t.oid))
    FROM rel r JOIN pg_trigger t ON t.tgrelid=r.oid WHERE NOT t.tgisinternal
  UNION ALL SELECT jsonb_build_array('policy',schemaname,tablename,policyname,permissive,
    (SELECT jsonb_agg(logical ORDER BY logical COLLATE "C") FROM roles WHERE rolname=ANY(p.roles)),
    cmd,qual,with_check) FROM pg_policies p
  UNION ALL SELECT jsonb_build_array('sequence',r.nspname,r.relname,s.seqtypid::regtype::text,s.seqstart,s.seqincrement,
    s.seqmax,s.seqmin,s.seqcache,s.seqcycle) FROM rel r JOIN pg_sequence s ON s.seqrelid=r.oid
  UNION ALL SELECT jsonb_build_array('routine',n.nspname,pg_get_functiondef(p.oid),${roleName("p.proowner")},${acl("p.proacl", "'f'", "p.proowner")})
    FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE ${userSchema} AND p.prokind IN ('f','p','w')
  UNION ALL SELECT jsonb_build_array('type',n.nspname,t.typname,t.typtype,format_type(t.typbasetype,t.typtypmod),
    t.typdefault,t.typnotnull,e.enumlabel,e.enumsortorder) FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace
    LEFT JOIN pg_enum e ON e.enumtypid=t.oid WHERE ${userSchema}
  UNION ALL SELECT jsonb_build_array('extension',extname,extversion) FROM pg_extension
  UNION ALL SELECT jsonb_build_array('search_path',current_setting('search_path'))
) SELECT digest FROM (SELECT encode(sha256(convert_to(item::text,'UTF8')),'hex') AS digest FROM objects) hashes
  ORDER BY digest COLLATE "C"`;
}
export const catalogSql = catalogSqlFor();

// Quoted identifiers come only from catalog rows. Each record yields one fixed-size digest;
// the database can spill its sort and the consumer incrementally hashes the ordered stream.
export function tableHashSql(schema: string, name: string) {
  return `SELECT h FROM (SELECT encode(sha256(convert_to(ROW(t.*)::text,'UTF8')),'hex') AS h
    FROM ONLY ${ident(schema)}.${ident(name)} AS t) AS rows ORDER BY h COLLATE "C"`;
}
function checkedDigest(s: string) {
  if (!/^[a-f0-9]{64}$/.test(s)) throw new Error("Missing streamed SHA-256");
  return s;
}
async function relationNames(sql: SnapshotReader, kinds: "'S'" | "'r','m'") {
  const list = await sql.read(`SELECT json_build_array(nspname,relname) FROM (${relations}) r
    WHERE relkind IN (${kinds}) ORDER BY nspname COLLATE "C",relname COLLATE "C"`);
  return list.split("\n").filter(Boolean).map((line): [string, string] => {
    const pair = JSON.parse(line);
    if (!Array.isArray(pair) || pair.length !== 2 || !pair.every(n => typeof n === "string" && n.length))
      throw new Error("Incomplete relation metadata");
    return [pair[0], pair[1]];
  });
}
async function observeCatalog(sql: SnapshotReader, owner?: string) {
  const ddl = checkedDigest(await sql.hashRows(catalogSqlFor(owner)));
  const sequences = createHash("sha256");
  for (const [schema, name] of await relationNames(sql, "'S'")) {
    const state = await sql.read("SELECT last_value,is_called FROM " + ident(schema) + "." + ident(name));
    if (!/^-?\d+\|[tf]$/.test(state)) throw new Error("Incomplete sequence state");
    sequences.update(JSON.stringify([schema, name, state]) + "\n");
  }
  return { ddl, sequences: sequences.digest("hex") };
}
export async function observeContent(sql: SnapshotReader, owner?: string) {
  const catalog = await observeCatalog(sql, owner);
  const content = createHash("sha256");
  for (const [schema, name] of await relationNames(sql, "'r','m'")) {
    const digest = checkedDigest(await sql.hashRows(tableHashSql(schema, name)));
    content.update(JSON.stringify([schema, name, digest]) + "\n");
  }
  return { ...catalog, content: content.update(catalog.ddl + catalog.sequences).digest("hex") };
}

export function writerRolesSql(owner: string) {
  const role = roleLiteral(owner);
  // Superusers have implicit pg_has_role membership in every role. Traverse the actual grants
  // so that a granted superuser fails the fence, without treating the cluster DBA as a tenant login.
  return `WITH RECURSIVE members(oid) AS (
    SELECT oid FROM pg_roles WHERE rolname=${role}
    UNION SELECT m.member FROM pg_auth_members m JOIN members ON members.oid=m.roleid
  ) SELECT r.* FROM pg_roles r JOIN members USING (oid)
    WHERE r.rolcanlogin AND pg_has_role(r.oid,${role},'MEMBER')`;
}
export async function observeSeal(owner: string, sql: SnapshotReader): Promise<Seal> {
  const members = writerRolesSql(owner);
  const data = await sql.read(`SELECT pg_stat_clear_snapshot();
    WITH writers AS (${members})
    SELECT json_build_object('lsn',pg_current_wal_insert_lsn(),'commits',xact_commit::text,'reset',stats_reset,
      'tuples',(SELECT concat_ws('/',coalesce(sum(n_tup_ins),0),coalesce(sum(n_tup_upd),0),coalesce(sum(n_tup_del),0))
                FROM pg_stat_user_tables),
      'limit',(SELECT CASE WHEN count(*)=0 THEN -1 ELSE count(*) FILTER (WHERE rolconnlimit <> 0 OR rolsuper) END FROM writers),
      'writers',(SELECT count(*) FROM pg_stat_activity a JOIN writers w ON w.oid=a.usesysid WHERE a.datname=current_database()),
      'prepared',(SELECT count(*) FROM pg_prepared_xacts),'maxPrepared',current_setting('max_prepared_transactions'))
      FROM pg_stat_database WHERE datname=current_database()`);
  return { ...JSON.parse(data), ...(await observeCatalog(sql, owner)) };
}
