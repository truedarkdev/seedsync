"""Native no-replace operations and exact filesystem metadata stamps."""

import errno
import os
import re


_NOREPLACE_UNAVAILABLE = frozenset({errno.EXDEV, errno.EINVAL, errno.ENOSYS, errno.ENOTSUP,
                                    getattr(errno, "EOPNOTSUPP", errno.ENOTSUP)})
_HARDLINK_COPY_ERRORS = _NOREPLACE_UNAVAILABLE | {errno.EPERM, errno.EACCES, errno.EMLINK}
PRIVATE_COLLISION_ARTIFACT = re.compile(r"\.seedsync-retire-([0-9a-f]{48})(\.json)?")


def rename_no_replace(src: str, dst: str) -> None:
    """Atomically publish src at dst without replacing an existing target."""
    if os.name == "nt":
        # Windows rename fails when dst exists. Its operation is the
        # no-clobber primitive; any unsupported filesystem fails closed.
        os.rename(src, dst)
        return
    if os.path.lexists(dst):
        raise FileExistsError(errno.EEXIST, "destination already exists", dst)
    try:
        import ctypes
        libc = ctypes.CDLL(None, use_errno=True)
        renameat2 = libc.renameat2
    except (AttributeError, OSError):
        raise OSError(errno.ENOTSUP, "atomic no-replace rename is unavailable")
    renameat2.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
    renameat2.restype = ctypes.c_int
    if renameat2(-100, os.fsencode(src), -100, os.fsencode(dst), 1) != 0:
        error_no = ctypes.get_errno()
        raise OSError(error_no, os.strerror(error_no), dst)


def is_no_replace_capability_error(error: OSError) -> bool:
    """Return whether the platform reports an unavailable namespace operation."""
    return error.errno in _NOREPLACE_UNAVAILABLE


def can_copy_instead_of_link(error: OSError) -> bool:
    """Whether a failed hardlink can safely fall back to exclusive copy."""
    return error.errno in _HARDLINK_COPY_ERRORS


def file_metadata(info: os.stat_result) -> tuple[int, int, int, int]:
    return info.st_mode, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def file_stamp(info: os.stat_result) -> tuple[int, int, int, int, int, int]:
    return info.st_dev, info.st_ino, *file_metadata(info)
