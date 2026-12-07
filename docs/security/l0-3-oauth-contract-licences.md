# L0-3 OAuth Stores Conformance Suite — Licence & Pin Record

Policy: **D-A** (`MIT`, `Apache-2.0`, `BSD`, `ISC`, `CC0`, `PostgreSQL License`, `Zlib`,
`CDLA-Permissive-2.0`; copyleft and source-available refused).

## Published package closure

- **Package**: `@sentropic/sentbase-oauth-contract` (`packages/sentbase-oauth-contract`)
- **Licence**: `MIT`
- **Production / peer / optional dependencies**: none (`src/` imports `node:` builtins only)
- **Tarball verification**: `make pack-oauth-contract` asserts an empty production closure and clean
  import of `./ports`, `./conformance`, and `./receipt` in an empty consumer directory.

## Test-only (unpacked, CI-only) inputs

| Component | Pin / Lock | Licence | Policy D-A | Scope | Lot 0.2 verdict |
|---|---|---|---|---|---|
| `docker.io/library/postgres:16-alpine` | `sha256:9d9e487c1bd6413c52ccb3c02f46c8e37fa1e1d1a32a84519eb4e68d0ad1da30` (reused from `tools/cnpg-lab/versions.json`, `standard-python-free`) | PostgreSQL License | Admitted | CI-only ephemeral test container (`make test-oauth-contract`) | `unverified` (pending lot 0.2 record) |
| `pg` | `8.20.0` (root `package-lock.json`, `devDependencies`, never packed) | MIT | Admitted | `test-pg/` model & kill matrix only | Existing root devDependency |
| `pg-cloudflare` | `1.3.0` (`pg` optional transitive, root `package-lock.json`) | MIT | Admitted | `test-pg/` only | Existing root devDependency |
| `pg-connection-string` | `2.12.0` (`pg` transitive, root `package-lock.json`) | MIT | Admitted | `test-pg/` only | Existing root devDependency |
| `pg-int8` | `1.0.1` (`pg-types` transitive, root `package-lock.json`) | ISC | Admitted | `test-pg/` only | Existing root devDependency |
| `pg-pool` | `3.13.0` (`pg` transitive, root `package-lock.json`) | MIT | Admitted | `test-pg/` only | Existing root devDependency |
| `pg-protocol` | `1.13.0` (`pg` transitive, root `package-lock.json`) | MIT | Admitted | `test-pg/` only | Existing root devDependency |
| `pg-types` | `2.2.0` (`pg` transitive, root `package-lock.json`) | MIT | Admitted | `test-pg/` only | Existing root devDependency |
| `pgpass` | `1.0.5` (`pg` transitive, root `package-lock.json`) | MIT | Admitted | `test-pg/` only | Existing root devDependency |
| `postgres-array` | `2.0.0` (`pg-types` transitive, root `package-lock.json`) | MIT | Admitted | `test-pg/` only | Existing root devDependency |
| `postgres-bytea` | `1.0.1` (`pg-types` transitive, root `package-lock.json`) | MIT | Admitted | `test-pg/` only | Existing root devDependency |
| `postgres-date` | `1.0.7` (`pg-types` transitive, root `package-lock.json`) | MIT | Admitted | `test-pg/` only | Existing root devDependency |
| `postgres-interval` | `1.2.0` (`pg-types` transitive, root `package-lock.json`) | MIT | Admitted | `test-pg/` only | Existing root devDependency |
| `split2` | `4.2.0` (`pgpass` transitive, root `package-lock.json`) | ISC | Admitted | `test-pg/` only | Existing root devDependency |
| `xtend` | `4.0.2` (`postgres-interval` transitive, root `package-lock.json`) | MIT | Admitted | `test-pg/` only | Existing root devDependency |
