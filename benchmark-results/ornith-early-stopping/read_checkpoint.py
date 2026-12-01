"""Fixed guest-side sampler. The host passes this source, never candidate code."""

import base64
import os
import stat
import sys

MAX_BYTES = 8192
MAX_READS = 24
MODULES = ("inventory.py", "limiter.py")
DIRECTORIES = ("home", "agent", "workspace", "benchmark-case")


def fingerprint(info: os.stat_result) -> tuple[int, ...]:
    return (
        info.st_dev,
        info.st_ino,
        info.st_mode,
        info.st_nlink,
        info.st_size,
        info.st_mtime_ns,
        info.st_ctime_ns,
    )


def snapshot(module: str) -> bytes:
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    directory = os.open("/", flags)
    try:
        for component in DIRECTORIES:
            child = os.open(component, flags, dir_fd=directory)
            os.close(directory)
            directory = child
        fd = os.open(
            module, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory
        )
        with os.fdopen(fd, "rb") as stream:
            before = os.fstat(stream.fileno())
            if (
                not stat.S_ISREG(before.st_mode)
                or before.st_nlink != 1
                or before.st_size > MAX_BYTES
            ):
                raise ValueError("artifact rejected")
            data = stream.read(MAX_BYTES + 1)
            after = os.fstat(stream.fileno())
            entry = os.stat(module, dir_fd=directory, follow_symlinks=False)
            if (
                len(data) != before.st_size
                or fingerprint(before) != fingerprint(after)
                or fingerprint(before) != fingerprint(entry)
            ):
                raise ValueError("artifact changed during read")
        # Check that the opened directory still occupies the allowlisted path.
        current = os.stat("/" + "/".join(DIRECTORIES), follow_symlinks=False)
        opened = os.fstat(directory)
        if (opened.st_dev, opened.st_ino) != (current.st_dev, current.st_ino):
            raise ValueError("artifact directory changed during read")
        return data
    finally:
        os.close(directory)


def main() -> None:
    module = sys.argv[1]
    if module not in MODULES:
        raise ValueError("unexpected module")
    output = sys.stdout.buffer
    output.write(b"R" + base64.b64encode(snapshot(module)) + b"\n")
    for _ in range(MAX_READS):
        if sys.stdin.buffer.read(1) != b"S":
            break
        try:
            data = snapshot(module)
        except (OSError, ValueError):
            output.write(b"X\n")
        else:
            output.write(b"D" + base64.b64encode(data) + b"\n")
    # Keep the pipe open until the host closes it, even at the request cap.
    sys.stdin.buffer.read(1)


if __name__ == "__main__":
    main()
