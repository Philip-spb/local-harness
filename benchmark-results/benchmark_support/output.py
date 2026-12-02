"""Descriptor-relative, append-only publication for operator evidence."""

import ctypes
import errno
import fcntl
import json
import os
import stat
import sys
import uuid
from contextlib import ExitStack, contextmanager
from pathlib import Path

DIRECTORY_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
FILE_FLAGS = os.O_NOFOLLOW | os.O_NONBLOCK
MAX_RECORD_BYTES = 16 * 1024 * 1024
LIBC = ctypes.CDLL(None, use_errno=True)


def identity(info: os.stat_result) -> tuple[int, int]:
    return info.st_dev, info.st_ino


def publish_exclusive(directory: int, source: str, target: str) -> None:
    # A true no-replace rename leaves no hardlink behind if the writer dies
    # after publication. Both supported hosts offer a descriptor-relative form.
    if sys.platform == "darwin":
        rename, exclusive = LIBC.renameatx_np, 0x4  # RENAME_EXCL
    elif sys.platform == "linux":
        rename, exclusive = LIBC.renameat2, 0x1  # RENAME_NOREPLACE
    else:
        raise OSError("no supported atomic no-replace rename")
    rename.argtypes = [
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_uint,
    ]
    rename.restype = ctypes.c_int
    if rename(
        directory, os.fsencode(source), directory, os.fsencode(target), exclusive
    ):
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error), target)


def reject_acl_grants(fd: int) -> None:
    # POSIX ACLs are bounded by the group mode mask. macOS extended ACLs
    # can grant access despite 0700, so inspect the ACL on the same descriptor.
    if sys.platform != "darwin":
        return
    LIBC.acl_get_fd_np.argtypes = [ctypes.c_int, ctypes.c_int]
    LIBC.acl_get_fd_np.restype = ctypes.c_void_p
    LIBC.acl_get_entry.argtypes = [
        ctypes.c_void_p,
        ctypes.c_int,
        ctypes.POINTER(ctypes.c_void_p),
    ]
    LIBC.acl_get_tag_type.argtypes = [ctypes.c_void_p, ctypes.POINTER(ctypes.c_int)]
    LIBC.acl_free.argtypes = [ctypes.c_void_p]
    acl = LIBC.acl_get_fd_np(fd, 0x100)  # ACL_TYPE_EXTENDED
    if not acl:
        if ctypes.get_errno() != errno.ENOENT:
            raise ValueError("could not validate extended file permissions")
        return
    try:
        entry = ctypes.c_void_p()
        cursor = 0  # ACL_FIRST_ENTRY
        while LIBC.acl_get_entry(acl, cursor, ctypes.byref(entry)) == 0:
            tag = ctypes.c_int()
            if LIBC.acl_get_tag_type(entry, ctypes.byref(tag)) or tag.value != 2:
                raise ValueError("path grants access through an extended ACL")
            cursor = -1  # ACL_NEXT_ENTRY
        if ctypes.get_errno() != errno.EINVAL:
            raise ValueError("could not validate extended file permissions")
    finally:
        LIBC.acl_free(acl)


def private_file(info: os.stat_result) -> None:
    if (
        not stat.S_ISREG(info.st_mode)
        or info.st_uid != os.geteuid()
        or info.st_nlink != 1
        or info.st_mode & 0o077
    ):
        raise ValueError("expected an operator-owned private regular file")


class OutputDirectory:
    def __init__(self, path: Path) -> None:
        self.path = path.absolute()
        self._stack = ExitStack()
        self._chain: list[tuple[int, str, int]] = []

    def __enter__(self):
        if len(self.path.parts) <= 1 or ".." in self.path.parts:
            raise ValueError("expected an explicit private output directory")
        try:
            self.fd = self._open("/")
            for name in self.path.parts[1:]:
                parent = self.fd
                self.fd = self._open(name, parent)
                self._chain.append((parent, name, self.fd))
            self._validate()
        except BaseException:
            self._stack.close()
            raise
        return self

    def __exit__(self, *_):
        self._stack.close()

    def _open(self, name: str, parent: int | None = None) -> int:
        fd = os.open(name, DIRECTORY_FLAGS, dir_fd=parent)
        self._stack.callback(os.close, fd)
        return fd

    def _validate(self) -> None:
        uid = os.geteuid()
        for parent, name, fd in self._chain:
            info = os.fstat(fd)
            reject_acl_grants(fd)
            if identity(
                os.stat(name, dir_fd=parent, follow_symlinks=False)
            ) != identity(info):
                raise ValueError("output directory path changed")
            if fd == self.fd:
                if info.st_uid != uid or info.st_mode & 0o077:
                    raise ValueError(
                        "output directory must be operator-owned and private"
                    )
            elif info.st_uid not in (0, uid) or (
                info.st_mode & 0o022
                and not (info.st_uid == 0 and info.st_mode & stat.S_ISVTX)
            ):
                raise ValueError("unsafe parent of output directory")

    def _entry(self, name: str) -> None:
        if not name or Path(name).name != name or name in (".", ".."):
            raise ValueError("expected a single output file name")
        self._validate()

    def exists(self, name: str) -> bool:
        self._entry(name)
        try:
            info = os.stat(name, dir_fd=self.fd, follow_symlinks=False)
        except FileNotFoundError:
            return False
        private_file(info)
        return True

    def read(self, name: str, limit: int = MAX_RECORD_BYTES) -> bytes:
        self._entry(name)
        with os.fdopen(
            os.open(name, os.O_RDONLY | FILE_FLAGS, dir_fd=self.fd), "rb"
        ) as stream:
            before = os.fstat(stream.fileno())
            private_file(before)
            reject_acl_grants(stream.fileno())
            if before.st_size > limit:
                raise ValueError("record exceeds the read limit")
            raw = stream.read(limit + 1)
            after = os.fstat(stream.fileno())
            entry = os.stat(name, dir_fd=self.fd, follow_symlinks=False)
            check = lambda info: (
                identity(info),
                info.st_mode,
                info.st_uid,
                info.st_nlink,
                info.st_size,
                info.st_mtime_ns,
                info.st_ctime_ns,
            )
            if (
                len(raw) != before.st_size
                or check(before) != check(after)
                or check(before) != check(entry)
            ):
                raise ValueError("record changed during the read")
        self._validate()
        return raw

    def names(self) -> list[str]:
        self._validate()
        return os.listdir(self.fd)

    def read_json(self, name: str, limit: int = MAX_RECORD_BYTES) -> dict:
        from local_harness.json_data import json_object

        return json_object(self.read(name, limit))

    def publish(self, name: str, raw: bytes) -> None:
        self._entry(name)
        if len(raw) > MAX_RECORD_BYTES:
            raise ValueError("record exceeds the publication limit")
        temporary = f".publish-{uuid.uuid4().hex}"
        fd = os.open(
            temporary,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | FILE_FLAGS,
            0o600,
            dir_fd=self.fd,
        )
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(raw)
                stream.flush()
                os.fsync(stream.fileno())
                reject_acl_grants(stream.fileno())
                self._validate()
                if identity(os.fstat(stream.fileno())) != identity(
                    os.stat(temporary, dir_fd=self.fd, follow_symlinks=False)
                ):
                    raise ValueError("temporary publication path changed")
                publish_exclusive(self.fd, temporary, name)
                os.fsync(self.fd)
                self._validate()
        finally:
            try:
                os.unlink(temporary, dir_fd=self.fd)
            except FileNotFoundError:
                pass

    def publish_json(self, name: str, value: dict) -> None:
        self.publish(
            name, (json.dumps(value, indent=2, allow_nan=False) + "\n").encode()
        )


def state_directory() -> Path:
    return Path.home() / ".local-harness-benchmark"


@contextmanager
def benchmark_lock(output: OutputDirectory | None = None, *, resolving: bool = False):
    from .lifecycle import JOURNAL, guard_journal, guard_output

    # A shared private lock also serializes work across fresh output directories.
    state = state_directory()
    state.mkdir(mode=0o700, exist_ok=True)
    with OutputDirectory(state) as directory:
        fd = os.open(
            "lock", os.O_RDWR | os.O_CREAT | FILE_FLAGS, 0o600, dir_fd=directory.fd
        )
        with os.fdopen(fd, "r+b") as lock:
            private_file(os.fstat(lock.fileno()))
            reject_acl_grants(lock.fileno())
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            directory._validate()
            if identity(os.fstat(lock.fileno())) != identity(
                os.stat("lock", dir_fd=directory.fd, follow_symlinks=False)
            ):
                raise ValueError("benchmark lock path changed")
            if not resolving:
                guard_journal(directory)
            token = JOURNAL.set(directory)
            try:
                if output is not None:
                    guard_output(output)
                yield directory
            finally:
                JOURNAL.reset(token)
