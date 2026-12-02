"""Cross-process lock shared by the catalog and the receipt journal.

Generation activation and receipt landing must not interleave: a decision may
only be stored while the generation it was computed against is still active.
The catalog takes the lock exclusively around an activation; the journal takes
it shared around the "generation still current?" check and the insert.
"""
from contextlib import contextmanager
import fcntl
import os
from pathlib import Path


@contextmanager
def generation_lock(path, *, exclusive):
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    handle = os.open(target, os.O_RDWR | os.O_CREAT, 0o644)
    try:
        fcntl.flock(handle, fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH)
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)
    finally:
        os.close(handle)
