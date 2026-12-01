"""Query handle for SDKs whose execute call blocks but publish a query ID early."""

from __future__ import annotations

import logging
import threading
import time
from typing import Any, Callable, Dict, Iterator, Optional

from .cancel import CancelOutcome
from .session import Batch

logger = logging.getLogger(__name__)


class ThreadedExecuteHandle:
    """
    Runs a blocking `execute()` on a helper thread so the native query ID becomes
    observable as soon as the SDK assigns it, and the query can be cancelled while
    `execute()` is still blocked (LB-EXEC-05, LB-CANCEL-01).

    Construction returns once the ID is known, `execute()` has finished, or `id_wait_s`
    (bounded by the deadline) has passed, so a slow prepare or an SDK that never
    publishes an early ID cannot block the runner's cancellation watcher. `batches()`
    waits for `execute()` and then streams results, so the whole execution stays inside
    the runner's timing boundary. Polling for the ID overlaps with server execution.

    Parameters are SDK callables:
    - `execute()`: blocking submit-and-wait.
    - `read_native_id()`: current ID or None; must be safe to call from another thread.
    - `fetch()`: iterator of result batches, called after `execute()` returns.
    - `cancel(native_id)`: requests server-side cancellation; safe from another thread.
      With `cancel_needs_id=False` it is called even when no ID is known. It may return
      a `CancelOutcome` when the SDK reports what happened (e.g. termination confirmed);
      any other return value is reported as `REQUESTED`.
    - `id_from_result(value)`: optional; extracts the ID from `execute()`'s return value.
    - `close()`: releases the cursor/handle.
    - `classify(error, native_id)`: optional mapping of SDK errors to `ExecutionError`.
    """

    def __init__(
        self,
        execute: Callable[[], Any],
        read_native_id: Callable[[], Optional[str]],
        fetch: Callable[[], Iterator[Batch]],
        cancel: Callable[[Optional[str]], None],
        close: Callable[[], None],
        classify: Optional[Callable[[BaseException, Optional[str]], BaseException]] = None,
        id_from_result: Optional[Callable[[Any], Optional[str]]] = None,
        cancel_needs_id: bool = True,
        deadline: Optional[float] = None,
        id_wait_s: float = 1.0,
        poll_interval_s: float = 0.002,
        close_wait_s: float = 30.0,
        thread_name: str = "lakebench-execute",
    ):
        self._read_native_id = read_native_id
        self._fetch = fetch
        self._cancel = cancel
        self._close = close
        self._classify = classify
        self._id_from_result = id_from_result
        self._cancel_needs_id = cancel_needs_id
        self._close_wait_s = close_wait_s
        self._cancel_sent = False
        self._done = threading.Event()
        self._error: Optional[BaseException] = None
        self._returned: Any = None
        self._finished = False
        self.native_id: Optional[str] = None

        def run():
            try:
                self._returned = execute()
            except BaseException as error:  # re-raised on the caller's thread
                self._error = error
            finally:
                self._done.set()

        self._thread = threading.Thread(target=run, name=thread_name, daemon=True)
        self._thread.start()
        wait_until = time.monotonic() + id_wait_s
        if deadline is not None:
            wait_until = min(wait_until, deadline)
        while not self._done.is_set() and not self.native_id and time.monotonic() < wait_until:
            self.native_id = self._current_id()
            if not self.native_id:
                self._done.wait(poll_interval_s)
        self.native_id = self._current_id() or self.native_id
        if self._done.is_set() and self._error is not None and not self.native_id:
            # Failed before the engine accepted it (e.g. parse error, auth): a submit error.
            self._raise()

    def _current_id(self) -> Optional[str]:
        try:
            value = self._read_native_id()
        except Exception:
            return None
        return str(value) if value else None

    def _raise(self):
        self.native_id = self._current_id() or self.native_id
        error = self._error
        if self._classify is not None:
            raise self._classify(error, self.native_id) from error
        raise error

    def batches(self) -> Iterator[Batch]:
        self._done.wait()
        if self._error is not None:
            self._raise()
        if not self.native_id and self._id_from_result is not None and self._returned is not None:
            returned_id = self._id_from_result(self._returned)
            self.native_id = str(returned_id) if returned_id else None
        self.native_id = self._current_id() or self.native_id
        try:
            yield from self._fetch()
        except Exception as error:
            self.native_id = self._current_id() or self.native_id
            if self._classify is not None:
                raise self._classify(error, self.native_id) from error
            raise
        self._finished = True

    def cancel(self) -> CancelOutcome:
        if self._finished:
            return CancelOutcome.ALREADY_COMPLETED
        # Prefer the live ID: SDKs may re-prepare (new ID) after a retryable error.
        native_id = self._current_id() or self.native_id
        if not native_id and self._cancel_needs_id:
            return CancelOutcome.UNKNOWN
        self._cancel_sent = True
        outcome = self._cancel(native_id)
        return outcome if isinstance(outcome, CancelOutcome) else CancelOutcome.REQUESTED

    def engine_timings(self) -> Dict[str, Optional[int]]:
        return {}

    def close(self) -> None:
        if not self._done.is_set() and not self._cancel_sent:
            # Closed before results were consumed (e.g. an observer error): stop the query
            # instead of leaving it running on the engine.
            try:
                self.cancel()
            except Exception:
                logger.warning("Cancelling query %s on close failed", self.native_id, exc_info=True)
        if not self._done.wait(self._close_wait_s):
            # Never close a cursor under a running execute(); the helper thread still uses it.
            logger.warning(
                "Query %s still executing %.0fs after close; leaving its cursor open",
                self.native_id,
                self._close_wait_s,
            )
            return
        self._close()
