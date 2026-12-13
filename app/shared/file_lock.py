"""Process locks for local evidence and singleton maintenance jobs."""
from __future__ import annotations

import errno
import os
from typing import IO


def lock_until_close(stream: IO, *, blocking: bool = True) -> None:
    """Acquire an exclusive lock; the caller's 'with open(...)' owns its lifetime."""
    if os.name == "nt":
        import msvcrt

        # Windows supports locking a region beyond EOF. All participants
        # lock byte zero, independent of the append cursor.
        stream.seek(0)
        try:
            msvcrt.locking(stream.fileno(), msvcrt.LK_LOCK if blocking else msvcrt.LK_NBLCK, 1)
        except OSError as exc:
            if exc.errno in (errno.EACCES, errno.EDEADLK, errno.EAGAIN):
                raise BlockingIOError("lock busy") from exc
            raise
    else:
        import fcntl

        fcntl.flock(stream, fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB))
