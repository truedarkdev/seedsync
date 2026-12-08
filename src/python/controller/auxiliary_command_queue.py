"""Parent-to-child auxiliary commands with bounded post-exit disposal."""

import multiprocessing
from multiprocessing.queues import Queue
from typing import TypeVar

_Command = TypeVar("_Command")


class AuxiliaryCommandQueue(Queue[_Command]):
    """Only the parent writes and only the auxiliary child reads."""

    def __init__(self) -> None:
        super().__init__(ctx=multiprocessing.get_context())
        # The sole consumer may exit with obsolete controls still buffered.
        self._ignore_epipe = True

    def close_after_consumer(self) -> None:
        # Queue.close() only enqueues a feeder sentinel. Once the exact child
        # has exited, the parent's read handle can keep a full pipe open
        # forever. Retire that handle so the blocked write can finish.
        self.cancel_join_thread()
        self._reader.close()
        self.close()
        feeder = self._thread
        if feeder is not None:
            feeder.join(timeout=1.0)
            if feeder.is_alive():
                raise TimeoutError("Auxiliary command queue feeder did not exit")
        self._writer.close()
