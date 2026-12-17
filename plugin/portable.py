"""File locking and private-file checks for POSIX and Windows profiles.

Windows has no fcntl, and NTFS reports permission bits that only reflect the
read-only attribute, so a POSIX group/other check would refuse every file. On
Windows the profile directory's inherited ACL is what keeps the file private.
"""

from contextlib import contextmanager
import os
import stat

WINDOWS = os.name == "nt"


@contextmanager
def exclusive_lock(path):
    """Yield whether this process holds the non-blocking lock on `path`."""
    with open(path, "a+") as stream:
        if WINDOWS:
            import msvcrt

            stream.seek(0)
            try:
                msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
            except OSError:
                yield False
                return
            try:
                yield True
            finally:
                stream.seek(0)
                msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
            return
        import fcntl

        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
            return
        yield True


def private_file_problem(path):
    """Why `path` cannot hold a secret, or None. Raises FileNotFoundError."""
    status = path.lstat()
    if not stat.S_ISREG(status.st_mode):
        return "Ando credentials must be a private regular file"
    if not WINDOWS and status.st_mode & 0o077:
        return "Ando credentials must be a private regular file (mode 600)"
    return None
