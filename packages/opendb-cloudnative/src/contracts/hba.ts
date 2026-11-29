import { isIP } from "node:net";

// Only the TLS/SCRAM allows and explicit host rejects used by the managed database roles.
const reserved = new Set(["all", "sameuser", "samerole", "samegroup", "replication"]);
export const finalHostReject = "host all all all reject";
function named(value: string): boolean {
  return /^[a-z][a-z0-9_]{0,62}$/.test(value) && !reserved.has(value);
}
function validAddress(address: string): boolean {
  if (address === "all") return true;
  const parts = address.split("/");
  const family = isIP(parts[0]!);
  return (
    parts.length === 2 &&
    family !== 0 &&
    /^(0|[1-9]\d{0,2})$/.test(parts[1]!) &&
    Number(parts[1]) <= (family === 4 ? 32 : 128)
  );
}
export function validatePgHbaRule(line: string): string {
  if (/[\r\n\0]/.test(line)) throw new Error("Expected one pg_hba rule");
  const tokens = line.trim().split(/[ \t]+/);
  if (tokens.length !== 5) throw new Error("A managed pg_hba rule requires exactly five tokens");
  const [host, database, role, address, method] = tokens as [string, string, string, string, string];
  if (tokens.join(" ") === finalHostReject) return finalHostReject;
  const allow = host === "hostssl" && method === "scram-sha-256" && named(database);
  const reject = host === "host" && method === "reject" && (database === "all" || named(database));
  if (!(allow || reject) || !named(role) || !validAddress(address))
    throw new Error("Invalid managed pg_hba rule");
  return tokens.join(" ");
}
export interface LoginPair {
  database: string;
  role: string;
}
/** The supplied logins come from the retained database's owner-membership observation. */
export function retainedSlotLogins(
  database: string,
  owner: string,
  loginMembers: readonly string[],
): LoginPair[] {
  return [...new Set([owner, ...loginMembers])].map((role) => ({ database, role }));
}

export function buildPgHbaRules(allowed: readonly LoginPair[], retained: readonly LoginPair[] = []) {
  const grants = new Map<string, Set<string>>();
  const rules: string[] = [];
  const refusalProbes: LoginPair[] = [];
  const databases = new Set([...allowed, ...retained].map((p) => p.database));
  for (const { database, role } of [...allowed, ...retained]) {
    if (!named(database) || !named(role)) throw new Error("Invalid managed login pair");
    if (!grants.has(role)) grants.set(role, new Set());
  }
  if (!grants.size) throw new Error("At least one login and refusal probe are required");
  for (const { database, role } of allowed) grants.get(role)!.add(database);
  for (const { database, role } of retained) {
    if (grants.get(role)!.has(database)) throw new Error("Retained login also granted");
    rules.push(validatePgHbaRule("host " + database + " " + role + " all reject"));
  }
  for (const [role, permitted] of grants) {
    for (const database of permitted)
      rules.push(validatePgHbaRule("hostssl " + database + " " + role + " all scram-sha-256"));
    rules.push(validatePgHbaRule("host all " + role + " all reject"));
    const denied = [...databases].filter((database) => !permitted.has(database));
    // A dedicated database still needs a real cross-database refusal on the same endpoint.
    if (!denied.length) {
      const fallback = ["postgres", "template1"].find((database) => !permitted.has(database));
      if (!fallback) throw new Error("No reachable database for a refusal probe");
      denied.push(fallback);
    }
    for (const database of denied) refusalProbes.push({ role, database });
  }
  rules.push(finalHostReject);
  return { rules, refusalProbes };
}
