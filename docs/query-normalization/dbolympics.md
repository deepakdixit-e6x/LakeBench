# dbOlympics query rendering

The immutable source is the 409 `workload/queries/qNNN.sql` files from commit
`0526939d825d3d613318ec33a63d9aed7423ce07`. Each contains standard/PostgreSQL-style
SQL plus upstream `{{point(arguments)}}` customization points.

`benchmarks/dbolympics/_render.py` expands nested placeholders from the inside
out. Strings, quoted identifiers and SQL comments are opaque; argument splitting
honors parentheses and array brackets. Unknown points, wrong arities and malformed
placeholders fail explicitly. The 16 default templates follow the vendored
`resources/bench/src/dialect.rs`; the source SQL files are never modified.

Expanded SQL is parsed with SQLGlot's PostgreSQL reader, qualified with the
engine's catalog/schema, and rendered with unsupported transformations treated
as errors. DuckDB receives the default templates through its SQLGlot renderer;
the benchmark temporarily sets `integer_division=true`, as upstream requires.

For e6data, column qualification and type annotation use the pinned schema to
preserve typed integer division through the Spark-compatible generator.
`DBOlympicsE6` adds e6data's native temporal function signatures to
the rendering/parser profile. These changes are local to this benchmark and do
not change TPC-H, TPC-DS, ClickBench or the global e6data adapter dialect.

The following upstream points get explicit e6data expressions after source parsing:

| Point | Expression |
|---|---|
| `date_diff_days(a,b)` | `DATE_DIFF('DAY', CAST(a AS DATE), CAST(b AS DATE))` |
| `seconds_between(a,b)` | Microsecond `TIMESTAMP_DIFF(b,a,'MICROSECOND')` divided by decimal 1,000,000 and cast to `DECIMAL(18,6)` |
| `whole_days_between(a,b)` | Microsecond difference divided by 86,400,000,000, with FLOOR for nonnegative intervals and CEIL for negative intervals |
| `timestamp_midpoint(a,b)` | Add half the microsecond difference to a; half-microsecond ties round to even through FLOOR, parity tests and CASE |
| `add_minutes(ts,n)` | `TIMESTAMP_ADD('MINUTE',n,ts)` |
| `equals_any(x,arr)` | `ARRAY_CONTAINS(arr,x)` |

The e6data rule for `PERCENTILE_CONT` preserves the exact ordered-set aggregate.
SQLGlot's stock Spark generator would emit `PERCENTILE_APPROX`, which changes the
workload. Sorted string aggregation remains ordered; explicit NULL ordering,
limits, numeric precision/scale, filtering and projections are retained.

All canonical sources are hashed. Reference comparison is mandatory before
claiming verified compatibility on a target cluster: local rendering is not
evidence that the server supports every emitted function or correlated query.
