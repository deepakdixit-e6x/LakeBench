"""Query handle for SDKs whose execute call blocks but publish a query ID early."""

from __future__ import annotations

import logging
import threading
from typing import Any, Callable, Dict, Iterator, Optional

from .cancel import CancelOutcome
from .session import Batch

logger = logging.getLogger(__name__)


class ThreadedExecuteHandle:
    """
    Runs a blocking `execute()` on a helper thread so the native query ID becomes
    observable as soon as the SDK assigns it, and the query can be cancelled while
    `execute()` is still blocked (LB-EXEC-05, LB-CANCEL-01).

    Construction returns once the ID is known or `execute()` has finished. `batches()`
    waits for `execute()` and then streams results, so the whole execution stays inside
    the runner's timing boundary. Polling for the ID overlaps with server execution and
    does not delay completion.

    Parameters are SDK callables:
    - `execute()`: blocking submit-and-wait; its return value may be the query ID.
    - `read_native_id()`: current ID or None; must be safe to call from another thread.
    - `fetch()`: iterator of result batches, called after `execute()` returns.
    - `cancel(native_id)`: requests server-side cancellation; safe from another thread.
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
        poll_interval_s: float = 0.002,
        close_wait_s: float = 60.0,
        thread_name: str = "lakebench-execute",
    ):
        self._read_native_id = read_native_id
        self._fetch = fetch
        self._cancel = cancel
        self._close = close
        self._classify = classify
        self._close_wait_s = close_wait_s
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
        while not self._done.is_set() and not self.native_id:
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
        error = self._error
        if self._classify is not None:
            raise self._classify(error, self.native_id) from error
        raise error

    def batches(self) -> Iterator[Batch]:
        self._done.wait()
        if self._error is not None:
            self._raise()
        if not self.native_id and self._returned:
            self.native_id = str(self._returned)
        self.native_id = self._current_id() or self.native_id
        try:
            yield from self._fetch()
        except Exception as error:
            if self._classify is not None:
                raise self._classify(error, self.native_id) from error
            raise
        self._finished = True

    def cancel(self) -> CancelOutcome:
        if self._finished:
            return CancelOutcome.ALREADY_COMPLETED
        native_id = self.native_id or self._current_id()
        if not native_id:
            return CancelOutcome.UNKNOWN
        self._cancel(native_id)
        return CancelOutcome.REQUESTED

    def engine_timings(self) -> Dict[str, Optional[int]]:
        return {}

    def close(self) -> None:
        # Give a cancelled or failing execute() time to return before releasing its cursor.
        if not self._done.wait(self._close_wait_s):
            logger.warning("Query %s still executing at close; releasing the cursor anyway", self.native_id)
        self._close()
