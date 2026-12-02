# ADR-0005: Custom query sets

Status: accepted (2026-12-02). Requested by the benchmarking service; decisions agreed with
the user.

## Decisions

1. **Upload format** `lakebench.query_set/1`: a folder or zip with `manifest.json` and one SQL
   file per query (or the same content inline), documented in `docs/e6/query-sets.md` and
   published as a JSON Schema (`describe_query_set_format`).
2. **The manifest declares the SQL dialect** (any SQLGlot read dialect, overridable per query)
   instead of requiring each benchmark's canonical dialect (TPC's canonical text is ANSI read
   through SQLGlot's T-SQL parser, which users would not write).
3. **Same rendering path as built-ins**: parse in the declared dialect, the benchmark's and
   engine's shared rewrite rules, SQLGlot translation and table qualification. Custom ids may
   not reuse built-in ids, so query-specific rules never apply. Untranslatable constructs
   raise instead of producing wrong SQL.
4. **Per-engine overrides** (`overrides/<engine_id>/<id>.sql`) for queries translation cannot
   express; they are sent exactly as written (no parsing, translation or qualification) and
   marked `override` in validation and results. Embedded engines register the tables the SQL
   that actually runs reads (all benchmark tables if that SQL cannot be parsed).
5. **Validation collects every problem** (set-level and per query, per engine) and never stops
   at the first; runs refuse sets that do not render before connecting.
6. **Runs use the execution machinery as custom workloads**: one job per engine with the same
   set; `query_set_id` (sha256 over manifest and texts), name and version identify results;
   `source_sql_hash` is equal across engines, `rendered_sql_hash` differs per engine.
7. `workload.custom_sql` stays unchanged for "send this exact SQL" (no translation).
