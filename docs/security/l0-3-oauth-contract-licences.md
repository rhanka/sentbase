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
| `pg` | Root `package-lock.json` (`devDependencies`, never packed) | MIT (transitive `split2` ISC) | Admitted | `test-pg/` model & kill matrix only | Existing root devDependency |
