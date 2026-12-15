"""Batch-wide wall clock fuse for serial cron collectors."""
from __future__ import annotations

import signal
import threading
import time
from contextlib import contextmanager
from contextvars import ContextVar


_deadline: ContextVar[float | None] = ContextVar("realtime_fetch_deadline", default=None)


class RealtimeFetchTimeout(TimeoutError):
    pass


class _Expired(BaseException):
    # TimeoutError is an OSError. HTTP libraries may wrap or swallow it.
    # Translate only after unwinding SDK and requests exception handlers.
    pass


def remaining_seconds() -> float | None:
    """Expose the collector's one monotonic deadline to serial page requests."""
    end = _deadline.get()
    return None if end is None else end - time.monotonic()


@contextmanager
def fetch_deadline(timeout_seconds: float, source: str = "stock_zh_a_spot"):
    timeout = max(float(timeout_seconds), 0.0)
    if timeout <= 0:
        yield
        return

    if _deadline.get() is not None:
        raise RuntimeError("active fetch timer")
    token = _deadline.set(time.monotonic() + timeout)
    try:
        with _alarm(timeout, source):
            yield
    finally:
        _deadline.reset(token)


@contextmanager
def _alarm(timeout: float, source: str):
    timeout_message = f"{source} exceeded {timeout:g}s hard timeout"
    is_main_thread = threading.current_thread() is threading.main_thread()
    has_posix_alarm = is_main_thread and all(
        hasattr(signal, attribute)
        for attribute in ("SIGALRM", "ITIMER_REAL", "setitimer")
    )

    started = time.monotonic()
    if has_posix_alarm:
        if signal.getitimer(signal.ITIMER_REAL)[0]:
            raise RuntimeError("active fetch timer")
        previous_handler = signal.getsignal(signal.SIGALRM)

        def handle_timeout(_signum, _frame):
            raise _Expired

        signal.signal(signal.SIGALRM, handle_timeout)
        try:
            signal.setitimer(signal.ITIMER_REAL, timeout)
            yield
            if time.monotonic() - started >= timeout:
                raise _Expired
        except _Expired:
            raise RealtimeFetchTimeout(timeout_message) from None
        finally:
            signal.setitimer(signal.ITIMER_REAL, 0)
            signal.signal(signal.SIGALRM, previous_handler)
        return

    # Windows does not expose SIGALRM/setitimer.  SIGINT raised from a timer
    # thread wakes the CPython main thread even while it is in time.sleep or a
    # blocking socket wait, so it provides the closest equivalent without
    # installing another service or spawning a subprocess for every request.
    if is_main_thread and hasattr(signal, "SIGINT") and hasattr(signal, "raise_signal"):
        expired = threading.Event()
        active = threading.Event()
        active.set()
        previous_handler = signal.getsignal(signal.SIGINT)

        def handle_timeout(signum, frame):
            if expired.is_set():
                raise _Expired
            if callable(previous_handler):
                previous_handler(signum, frame)
                return
            if previous_handler == signal.SIG_IGN:
                return
            raise KeyboardInterrupt

        def expire() -> None:
            if not active.is_set():
                return
            expired.set()
            signal.raise_signal(signal.SIGINT)

        timer = threading.Timer(timeout, expire)
        timer.daemon = True
        signal.signal(signal.SIGINT, handle_timeout)
        timer.start()
        try:
            yield
            if time.monotonic() - started >= timeout:
                raise _Expired
        except _Expired:
            raise RealtimeFetchTimeout(timeout_message) from None
        finally:
            active.clear()
            timer.cancel()
            try:
                timer.join()
            finally:
                signal.signal(signal.SIGINT, previous_handler)
        return

    # Python only permits signal handlers in the main thread.  Calls made from
    # a worker thread still receive a deterministic timeout error once control
    # returns to Python, instead of failing with ValueError/AttributeError.
    started_at = time.monotonic()
    try:
        yield
    except BaseException as exc:
        if time.monotonic() - started_at >= timeout:
            raise RealtimeFetchTimeout(timeout_message) from exc
        raise
    if time.monotonic() - started_at >= timeout:
        raise RealtimeFetchTimeout(timeout_message)
