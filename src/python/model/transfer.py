"""Transfer measurements shared by engine adapters and download progress."""

from typing import NamedTuple


class TransferCounters(NamedTuple):
    """One immutable observation. An unavailable measurement is distinct from zero."""

    size_local: int | None
    size_remote: int | None
    percent_local: int | float | None
    speed: int | None
    eta: int | None
