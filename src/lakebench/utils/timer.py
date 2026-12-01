import logging
import time
from contextlib import contextmanager
from datetime import datetime

from ..engines.spark import Spark

logger = logging.getLogger(__name__)


def _format_timer_label(phase: str, test_item: str, sub_phase: str = None, progress: str = None) -> str:
    return " - ".join(part for part in (phase, sub_phase, progress, test_item) if part)


def _has_spark_context(engine):
    """Check if engine has a usable sparkContext (not available in Databricks Connect)."""
    if not isinstance(engine, Spark):
        return False
    try:
        engine.spark.sparkContext
        return True
    except Exception:
        return False


class _TimerContext:
    def __init__(self, label: str, iteration: int):
        self.execution_telemetry = {}
        self.sql_text = None
        self.context_decorator = f"{label} [i:{iteration}]"


class Timer:
    """
    Times benchmark phases and collects one result tuple per timed block.

    Each benchmark owns its own `Timer`, so benchmarks in the same process do not
    share or clear each other's results. Durations come from a monotonic clock
    (`time.perf_counter_ns`), so system clock adjustments cannot change or negate
    them; `start_datetime` is a wall-clock timestamp for correlation only.

    Calling the instance returns the timing context manager, which keeps the
    call signature of the former module-level `timer` function.

    Each entry in `results` is the tuple
    `(phase, test_item, sub_phase, start_datetime, duration_ms, iteration,
    success, error_message, execution_telemetry, sql_text)`.
    """

    def __init__(self):
        self.results = []

    def clear_results(self):
        self.results = []

    @contextmanager
    def __call__(
        self,
        phase: str = "Elapsed time",
        test_item: str = "",
        engine: str = None,
        sub_phase: str = None,
        progress: str = None,
    ):
        iteration = (
            sum(
                1 for result in self.results if result[0] == phase and result[1] == test_item and result[2] == sub_phase
            )
            + 1
        )
        timer_label = _format_timer_label(phase, test_item, sub_phase, progress)
        timer_context = _TimerContext(timer_label, iteration)

        has_sc = _has_spark_context(engine)
        if has_sc:
            engine.spark.sparkContext.setJobDescription(timer_context.context_decorator)
            if engine.spark_measure_telemetry:
                engine.capture_metrics.begin()
                engine.spark.sparkContext.setLocalProperty("spark.scheduler.pool", "lakebench")

        start_datetime = datetime.now()
        start_ns = time.perf_counter_ns()
        completed = False
        error_message = None
        error_type = None

        # Exceptions raised in the block are recorded and not re-raised, so a failed test
        # item does not abort the benchmark. BaseExceptions (Ctrl+C, SystemExit) are
        # recorded as failures and propagate.
        try:
            yield timer_context
            completed = True
        except Exception as e:
            error_message = str(e)
            error_type = type(e).__name__
            logger.error("Error during %s... %s: %s", timer_label, error_type, error_message)
        except BaseException as e:
            error_message = str(e)
            error_type = type(e).__name__
            raise

        finally:
            # Stop the clock before any telemetry collection or bookkeeping.
            duration = (time.perf_counter_ns() - start_ns) // 1_000_000
            logger.info(
                "%s%s: %.2f seconds",
                timer_label,
                f" [i:{iteration}]" if iteration > 1 else "",
                duration / 1000,
            )
            # Set execution metadata to an empty dict if it is not set or was set to anything other than a dict
            if not isinstance(timer_context.execution_telemetry, dict):
                timer_context.execution_telemetry = {}

            if has_sc:
                try:
                    engine.spark.sparkContext.setJobDescription(None)
                    if engine.spark_measure_telemetry:
                        engine.capture_metrics.end()
                        listener_metrics_agg = engine.capture_metrics.aggregate_stagemetrics_DF()
                        listener_metrics_dict = listener_metrics_agg.toPandas().iloc[0].to_dict()
                        listener_metrics_str_dict = {k: str(v) for k, v in listener_metrics_dict.items()}
                        timer_context.execution_telemetry.update(listener_metrics_str_dict)
                except Exception:
                    # Telemetry is best effort; never lose the timing row or mask the block's error.
                    logger.warning("Could not collect Spark telemetry for %s", timer_label, exc_info=True)

            self.results.append(
                (
                    phase,
                    test_item,
                    sub_phase,
                    start_datetime,
                    duration,
                    iteration,
                    completed,
                    f"{error_type}: {error_message}" if error_type is not None else "",
                    timer_context.execution_telemetry,
                    timer_context.sql_text if isinstance(timer_context.sql_text, str) else None,
                )
            )


#: Process-wide timer kept for backward compatibility with code that imports
#: `lakebench.utils.timer.timer` directly. Each `BaseBenchmark` has its own `Timer`
#: (`self.timer`); `BaseBenchmark.post_results` still collects rows left here, with a
#: DeprecationWarning, so existing custom benchmark code keeps posting its results.
timer = Timer()
