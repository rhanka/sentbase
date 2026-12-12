# pgwire extended protocol: residual limits (review round 4)

Scope decision: branch `feat/pgwire-binary-params-portals` does not build a planner or a streaming executor.
Two limits stay open and are tracked as follow-up Track items.

## 1. Semantic Parse is partial — Track item "pgwire semantic Parse via a typed planner"
- Parse validates relations and columns of select lists, single-table predicates, ORDER BY / GROUP BY of single-table
  selects and INSERT/UPDATE/DELETE targets (`analyze`).
- Not covered: columns referenced in JOIN `ON`, and in WHERE / ORDER BY / GROUP BY of joined selects; expression-level typing.
  A JOIN `ON` clause naming a missing column passes Parse and fails at Execute.
- Parameter types: declared OID, else the type of the compared column (`col = $n`), else text (25). Full inference needs a typed planner.
- Describe of a table-less constant SELECT still evaluates stand-in values; when evaluation fails it falls back to
  declared/inferred types (text otherwise) instead of failing.

## 2. Result quota is not enforced during execution — Track item "streaming executor for bounded portal reads"
- Portal reads cap LIMIT by the remaining session quota, but the engine materializes the full result of joins, sorts and
  aggregates before LIMIT applies. RETURNING writes and simple Query are not capped.
- Needs a streaming executor with allocation limits inside execution.
