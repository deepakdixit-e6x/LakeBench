"""Query-only dbOlympics snapshot benchmark on registered tables."""

import hashlib
import json

from ...engines.duckdb import DuckDB
from ...engines.e6data import E6Data
from ..base import BaseBenchmark
from ._check import compare_rows, normalize_arrow_value, reference_rows
from ._render import render_query
from ._resources import resource_bytes, source_manifest, source_schema


class DBOlympics(BaseBenchmark):
    """Run the pinned 409-query workload over the fully loaded 2025-Q4 snapshot.

    Tables must already be registered in the selected engine. For e6data these
    are catalog tables; for DuckDB they may be registered Delta views or native
    tables on ``engine.duckdb``. No schema, data or catalog changes are made.
    ``validate=True`` compares results outside query timing against the pinned
    seed-42 references. It requires SF1, SF10, SF100 or SF1000. A successful query
    has validation_status='unchecked' until validation is explicitly requested.
    """

    BENCHMARK_NAME = "DBOlympics"
    VERSION = source_manifest()["upstream_commit"]
    BENCHMARK_IMPL_REGISTRY = {DuckDB: None, E6Data: None}
    TABLE_REGISTRY = [table["name"] for table in source_schema()["tables"]]
    QUERY_REGISTRY = [f"q{number:03}" for number in range(1, 410)]
    MODE_REGISTRY = ["query", "power_test"]
    RESULT_SCHEMA = BaseBenchmark.RESULT_SCHEMA

    def __init__(
        self,
        engine,
        scenario_name: str,
        scale_factor: int = 1,
        query_list=None,
        validate: bool = False,
        result_table_uri=None,
        save_results: bool = False,
        run_id=None,
        dataset_manifest_id=None,
    ):
        if not any(isinstance(engine, kind) for kind in self.BENCHMARK_IMPL_REGISTRY):
            raise ValueError(f"DBOlympics is not registered for {type(engine).__name__}.")
        if isinstance(scale_factor, bool) or not isinstance(scale_factor, int) or scale_factor <= 0:
            raise ValueError("scale_factor must be a positive integer.")
        if validate and scale_factor not in source_manifest()["reference_scales"]:
            raise ValueError("Pinned validation references are available only for SF1, SF10, SF100 and SF1000.")
        self.scale_factor = scale_factor
        self.validate = validate
        #: `lakebench.dataset.DatasetManifest.manifest_id` of the queried data, recorded on attempts.
        self.dataset_manifest_id = dataset_manifest_id
        self.query_list = list(self.QUERY_REGISTRY if query_list is None or query_list == ["*"] else query_list)
        if not self.query_list or set(self.query_list) - set(self.QUERY_REGISTRY):
            raise ValueError("query_list must contain dbOlympics query names q001 through q409.")
        super().__init__(engine, scenario_name, None, result_table_uri, save_results, run_id)
        # Added to engine properties only while this benchmark runs (see run()), so a
        # shared engine does not carry dbOlympics metadata into other benchmarks' results.
        self._run_metadata = {
            "dbolympics_upstream_commit": self.VERSION,
            "dbolympics_snapshot": "through-2025-Q4",
            "dbolympics_reference_seed": "42",
            "dbolympics_validation": str(validate),
            "dbolympics_methodology": "query-only snapshot; not upstream incremental/container benchmark",
        }

    @classmethod
    def render_query(cls, query_name: str, engine, schema=None, catalog=None) -> str:
        """Render a pinned query for an engine class or instance without connecting."""
        if query_name not in cls.QUERY_REGISTRY:
            raise ValueError(f"Unknown dbOlympics query: {query_name}")
        relative = f"workload/queries/{query_name}.sql"
        data = resource_bytes(relative)
        if hashlib.sha256(data).hexdigest() != source_manifest()["sha256"][relative]:
            raise ValueError(f"Canonical query checksum mismatch: {query_name}")
        return render_query(data.decode("utf-8"), engine, schema=schema, catalog=catalog)

    def _return_query_definition(self, query_name: str) -> str:
        return self.render_query(
            query_name,
            self.engine,
            schema=getattr(self.engine, "schema_name", None),
            catalog=getattr(self.engine, "catalog_name", None),
        )

    def _execute(self, query):
        rows = [] if self.validate else None
        if isinstance(self.engine, E6Data):
            with self.engine.connection.cursor(
                catalog_name=self.engine.catalog_name, db_name=self.engine.schema_name
            ) as cursor:
                query_id = cursor.execute(query)
                count = 0
                for batch in cursor.fetchall_buffer():
                    count += len(batch)
                    if rows is not None:
                        rows.extend(batch)
            return rows, {"query_id": str(query_id), "row_count": str(count)}
        cursor = self.engine.duckdb.execute(query)
        count = 0
        while True:
            batch = cursor.fetchmany(4096)
            if not batch:
                break
            count += len(batch)
            if rows is not None:
                rows.extend(batch)
        return rows, {"row_count": str(count)}

    def run(self, mode: str = "query", *, observer=None, cancellation=None, plan=None, session_settings=None):
        """
        Runs the selected queries on existing tables.

        Passing any of `observer`, `cancellation`, `plan` or `session_settings` runs them
        through `lakebench.execution.WorkloadRunner` (native query IDs, cancellation,
        warm-ups/repetitions); `self.last_run_result` then holds the versioned records and
        pinned-reference validation uses rows captured from the timed execution.
        """
        if mode not in self.MODE_REGISTRY:
            raise ValueError("DBOlympics supports mode='query' or 'power_test' on existing tables.")
        if any(option is not None for option in (observer, cancellation, plan, session_settings)):
            self.mode = mode
            result_start = len(self.results)
            try:
                self._run_with_runner(observer, cancellation, plan, session_settings)
            finally:
                self._log_benchmark_summary(result_start)
            return
        self.mode = mode
        result_start = len(self.results)
        engine_metadata = self.engine.extended_engine_metadata
        saved_metadata = dict(engine_metadata)
        engine_metadata.update(self._run_metadata)
        previous_integer_division = None
        if isinstance(self.engine, DuckDB):
            previous_integer_division = self.engine.duckdb.execute(
                "SELECT current_setting('integer_division')"
            ).fetchone()[0]
            self.engine.duckdb.execute("SET integer_division = true")
        try:
            for index, name in enumerate(self.query_list, 1):
                # Resolve SQL and read expected results before starting the query timer.
                # Rendering failures are recorded as query failures, not dropped.
                rows = None
                expected = None
                validation_error = None
                if self.validate:
                    try:
                        expected = reference_rows(self.scale_factor, name)
                    except Exception as error:
                        validation_error = error
                try:
                    query = self._return_query_definition(name)
                except Exception as error:
                    with self.timer(phase="Query", test_item=name, engine=self.engine):
                        raise error
                else:
                    with self.timer(
                        phase="Query", test_item=name, engine=self.engine, progress=f"{index}/{len(self.query_list)}"
                    ) as context:
                        context.sql_text = query
                        rows, context.execution_telemetry = self._execute(query)
                # Finalize correctness after timing and before post_results() can
                # persist the result. The timer's record is the shared result contract.
                timed = list(self.timer.results[-1])
                telemetry = timed[8]
                telemetry["validation_status"] = "error" if not timed[6] else "unchecked"
                if timed[6] and self.validate:
                    differences = None
                    if validation_error is None:
                        try:
                            differences = compare_rows(expected, rows)
                        except Exception as error:
                            validation_error = error
                    if validation_error is not None:
                        # The query ran; correctness could not be determined. Keep it
                        # distinct from wrong results and continue with the next query.
                        telemetry["validation_status"] = "validation_error"
                        telemetry["validation_error"] = f"{type(validation_error).__name__}: {validation_error}"
                    else:
                        telemetry["validation_status"] = "wrong_result" if differences else "passed"
                        if differences:
                            telemetry["validation_differences"] = json.dumps(differences)
                            timed[6] = False
                            timed[7] = "WrongResult: " + "; ".join(differences)
                self.timer.results[-1] = tuple(timed)
                self.post_results()
        finally:
            if previous_integer_division is not None:
                self.engine.duckdb.execute(f"SET integer_division = {str(previous_integer_division).lower()}")
            engine_metadata.clear()
            engine_metadata.update(saved_metadata)
            self._log_benchmark_summary(result_start)

    def _run_with_runner(self, observer, cancellation, plan, session_settings):
        import dataclasses

        from ...execution import (
            QuerySpec,
            ReferenceSpec,
            RunPlan,
            SessionCapable,
            ValidationInfo,
            Workload,
            WorkloadRunner,
            open_session,
            to_timer_results,
        )

        # Load references and render SQL before anything is timed.
        if session_settings and not isinstance(self.engine, SessionCapable):
            raise ValueError(
                f"{type(self.engine).__name__} has no native query session, so session_settings cannot be applied."
            )
        expected_rows = {}
        reference_errors = {}
        specs = []
        name_by_id = {}
        for name in self.query_list:
            # Repeated names run each time (as on the legacy path) under unique IDs.
            query_id, occurrence = name, 1
            while query_id in name_by_id:
                occurrence += 1
                query_id = f"{name}#{occurrence}"
            name_by_id[query_id] = name
            reference = None
            if self.validate:
                reference = ReferenceSpec(f"dbolympics:seed42:sf{self.scale_factor}:{name}")
                try:
                    expected_rows[name] = reference_rows(self.scale_factor, name)
                except Exception as error:
                    reference_errors[name] = error
            source = resource_bytes(f"workload/queries/{name}.sql").decode("utf-8")
            try:
                rendered = self._return_query_definition(name)
            except Exception as error:
                spec = QuerySpec.unrenderable(query_id, source, error)
            else:
                spec = QuerySpec.from_sql(query_id, rendered, source_sql=source, source_dialect="postgres")
            specs.append(dataclasses.replace(spec, reference=reference))

        plan = plan or RunPlan()
        if self.validate and plan.capture == "discard":
            # Validation compares rows from the timed run itself (LB-VAL-02), so validate=True
            # always captures: one row more than the largest reference, so extra rows are
            # detected. The effective policy is recorded in every attempt's capture_policy.
            largest = max((len(rows) for rows in expected_rows.values()), default=0)
            plan = dataclasses.replace(plan, capture=f"bounded:{largest + 1}")

        def validator(query, captured):
            reference_id = query.reference.reference_id if query.reference else None
            name = name_by_id[query.query_id]
            if name in reference_errors:
                raise reference_errors[name]
            if captured.truncated and captured.captured_rows <= len(expected_rows[name]):
                raise ValueError(f"capture limit {plan.capture} is smaller than the reference result")
            rows = [tuple(normalize_arrow_value(v) for v in row) for row in captured.rows()]
            differences = compare_rows(expected_rows[name], rows)
            return ValidationInfo(
                method="pinned_reference",
                status="wrong_result" if differences else "passed",
                reference_id=reference_id,
                differences=tuple(differences),
            )

        settings = dict(session_settings or {})
        if isinstance(self.engine, DuckDB):
            # dbOlympics' DuckDB workload requires integer division (restored on close).
            settings.setdefault("integer_division", "true")
        workload = Workload(
            workload_id=f"dbolympics:{self.mode}",
            kind="builtin",
            queries=tuple(specs),
            benchmark_id="dbolympics",
            benchmark_version=self.VERSION,
            scale_factor=self.scale_factor,
            snapshot="through-2025-Q4",
            dataset_manifest_id=self.dataset_manifest_id,
            metadata={k: str(v) for k, v in self._run_metadata.items()},
        )
        engine_metadata = self.engine.extended_engine_metadata
        saved_metadata = dict(engine_metadata)
        session = None
        try:
            session = open_session(self.engine, settings or None)
            engine_metadata.update(self._run_metadata)
            result = WorkloadRunner(
                session,
                workload,
                plan,
                observer=observer,
                cancellation=cancellation,
                validator=validator if self.validate else None,
                run_id=self.header_detail_dict["run_id"],
            ).run()
            self.last_run_result = result
            sql_by_query = {spec.query_id: spec.sql or None for spec in specs}
            final_attempts = {(a.query_id, a.repetition): a for a in result.attempts if not a.is_warmup}
            for row in to_timer_results(result.attempts):
                row = list(row)
                query_id = row[1]
                attempt = final_attempts[(query_id, row[5])]
                row[1] = name_by_id.get(query_id, query_id)
                row[9] = sql_by_query.get(query_id)
                telemetry = row[8]
                # Same telemetry meaning as the legacy path.
                if not attempt.succeeded:
                    telemetry["validation_status"] = "error"
                elif attempt.validation.status == "validation_error" and attempt.validation.detail:
                    telemetry["validation_error"] = attempt.validation.detail
                self.timer.results.append(tuple(row))
            self.post_results()
        finally:
            if session is not None:
                session.close()
            engine_metadata.clear()
            engine_metadata.update(saved_metadata)
