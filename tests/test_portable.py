"""Setup lock and credential checks on POSIX and (simulated) Windows profiles."""

import errno
import os
from pathlib import Path
import sys
import tempfile
import types
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from plugin.cli import profile_lock
from plugin.connection import private_write, read_connection
from plugin.protocol import SetupRequired
from test_invitation import VALUE


def fake_msvcrt():
    """msvcrt.locking semantics: a held byte range refuses other handles."""
    held = set()
    calls = []

    def locking(fd, mode, length):
        key = (os.fstat(fd).st_ino, os.lseek(fd, 0, os.SEEK_CUR), length)
        calls.append((mode, key[1]))
        if mode == module.LK_UNLCK:
            held.remove(key)
        elif key in held:
            raise PermissionError(errno.EACCES, "Permission denied")
        else:
            held.add(key)

    module = types.SimpleNamespace(LK_NBLCK=2, LK_UNLCK=0, locking=locking)
    return module, held, calls


class WindowsProfile(unittest.TestCase):
    def setUp(self):
        self.msvcrt, self.held, self.calls = fake_msvcrt()
        # fcntl does not exist on Windows; importing it there raises.
        modules = patch.dict(sys.modules, {"fcntl": None, "msvcrt": self.msvcrt})
        modules.start()
        self.addCleanup(modules.stop)
        windows = patch("plugin.portable.WINDOWS", True)
        windows.start()
        self.addCleanup(windows.stop)

    def test_setup_lock_uses_msvcrt_and_refuses_a_second_setup(self):
        with tempfile.TemporaryDirectory() as directory:
            home = Path(directory)
            with profile_lock(home):
                self.assertEqual(len(self.held), 1)
                with self.assertRaisesRegex(SetupRequired, "Another Ando setup"):
                    with profile_lock(home):
                        pass
            self.assertEqual(self.held, set())
            with profile_lock(home):
                pass
        self.assertEqual({offset for _, offset in self.calls}, {0})

    def test_credentials_are_not_refused_for_ntfs_permission_bits(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "connection.json"
            private_write(path, VALUE)
            # NTFS reports 0o666 for every writable file.
            path.chmod(0o666)
            self.assertEqual(read_connection(path), VALUE)

    def test_credentials_must_still_be_a_regular_file(self):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaisesRegex(SetupRequired, "private regular file"):
                read_connection(Path(directory))
            target = Path(directory) / "target.json"
            private_write(target, VALUE)
            link = Path(directory) / "connection.json"
            try:
                link.symlink_to(target)
            except OSError:
                self.skipTest("Creating symlinks needs a privilege on this Windows host")
            with self.assertRaisesRegex(SetupRequired, "private regular file"):
                read_connection(link)


@unittest.skipIf(os.name == "nt", "POSIX permissions and flock")
class PosixProfile(unittest.TestCase):
    def test_setup_lock_refuses_a_second_setup(self):
        with tempfile.TemporaryDirectory() as directory:
            home = Path(directory)
            with profile_lock(home):
                with self.assertRaisesRegex(SetupRequired, "Another Ando setup"):
                    with profile_lock(home):
                        pass
            with profile_lock(home):
                pass

    def test_credentials_readable_by_others_are_refused(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "connection.json"
            private_write(path, VALUE)
            path.chmod(0o640)
            with self.assertRaisesRegex(SetupRequired, "mode 600"):
                read_connection(path)
            path.chmod(0o600)
            self.assertEqual(read_connection(path), VALUE)


if __name__ == "__main__":
    unittest.main()
