# Copyright 2017, Inderpreet Singh, All rights reserved.

from __future__ import annotations

import logging
import queue
import signal
import sys
import threading
import time
from abc import abstractmethod
from datetime import datetime
import multiprocessing
from multiprocessing import Process
from multiprocessing.queues import Queue as MPQueue
from multiprocessing.synchronize import Event as EventType
from typing import Protocol

import tblib.pickling_support

from common import overrides, ServiceExit


tblib.pickling_support.install()


class _CloseableQueue(Protocol):
    def close(self) -> None: ...
    def join_thread(self) -> None: ...


class ExceptionWrapper:
    """
    An exception wrapper that works across processes
    Source: https://stackoverflow.com/a/26096355/8571324
    """
    def __init__(self, ee: BaseException):
        self.ee = ee
        __,  __, self.tb = sys.exc_info()

    def re_raise(self) -> None:
        raise self.ee.with_traceback(self.tb)


class AppProcess(Process):
    """
    Process with some additional functionality and fixes
      * Support for a multiprocessing logger
      * Removes signals to prevent join problems
      * Propagates exceptions to owner process
      * Safe terminate with timeout, followed by force terminate
    """

    # Timeout before process is force terminated
    TERMINATION_GRACE_SECONDS = 1.0
    __TERMINATE_WAIT_POLL_INTERVAL_S = 0.01

    def __init__(self, name: str, *, capture_exceptions: bool = True):
        self.__name = name
        super().__init__(name=self.__name)

        self._mp_log_queue: MPQueue[logging.LogRecord] | None = None
        self._mp_log_level: int | None = None
        self.logger = logging.getLogger(self.__name)
        self.__exception_queue: MPQueue[ExceptionWrapper] | None = (
            multiprocessing.Queue() if capture_exceptions else None
        )
        self._terminate: EventType | None = multiprocessing.Event()

    def set_mp_log_queue(self, log_queue: MPQueue[logging.LogRecord], log_level: int) -> None:
        """Configure child logging with spawn-safe transport data."""
        self._mp_log_queue = log_queue
        self._mp_log_level = log_level

    @overrides(Process)
    def run(self):
        # Replace the signal handlers that may have been set by main process to
        # default handlers. Having non-default handlers in subprocesses causes
        # a deadlock when attempting to join the process
        # Info: https://stackoverflow.com/a/631605

        # NOTE: There is a minuscule chance of deadlock if a signal is received
        #       between start of the method and these resets.
        #       The ideal solution is to remove the signal before the process is
        #       started. Unfortunately that's difficult to do here because the
        #       subprocess is started from a job thread, and python doesn't
        #       allow setting signals from outside the main thread.
        #       So we accept this risk for the quick and easy solution here
        signal.signal(signal.SIGTERM, signal.SIG_DFL)
        signal.signal(signal.SIGINT, signal.SIG_DFL)

        # Set the thread name for convenience
        threading.current_thread().name = self.__name

        # Configure the logger for this process
        if self._mp_log_queue is not None:
            from logging.handlers import QueueHandler

            root_logger = logging.getLogger()
            for handler in root_logger.handlers[:]:
                handler.close()
                root_logger.removeHandler(handler)
            root_logger.addHandler(QueueHandler(self._mp_log_queue))
            if self._mp_log_level is not None:
                root_logger.setLevel(self._mp_log_level)
            self.logger = root_logger.getChild(self.__name)

        self.logger.debug("Started process")

        self.run_init()

        try:
            assert self._terminate is not None
            while not self._terminate.is_set():
                self.run_loop()
            self.logger.debug("Process received terminate flag")
        except ServiceExit:
            self.logger.debug("Process received a ServiceExit")
        except Exception as e:
            self.logger.debug("Process caught an exception")
            if self.__exception_queue is not None:
                self.__exception_queue.put(ExceptionWrapper(e))
            raise
        finally:
            self.run_cleanup()

        self.logger.debug("Exiting process")

    @overrides(Process)
    def terminate(self):
        # Send a terminate signal, and force terminate after a timeout
        if self._terminate is None:
            return
        self.request_termination()

        def elapsed_ms(start: datetime) -> int:
            delta_in_s = (datetime.now() - start).total_seconds()
            delta_in_ms = int(delta_in_s * 1000)
            return delta_in_ms

        timestamp_start = datetime.now()
        while self.is_alive() and \
                elapsed_ms(timestamp_start) < AppProcess.TERMINATION_GRACE_SECONDS * 1000:
            time.sleep(AppProcess.__TERMINATE_WAIT_POLL_INTERVAL_S)

        self.force_termination()

    def request_termination(self) -> None:
        """Request a graceful exit without waiting for it."""
        if self._terminate is not None:
            self._terminate.set()

    def force_termination(self) -> None:
        """Signal termination without waiting for the child to exit."""
        super().terminate()

    def close_queues(self):
        """
        Release multiprocessing resources after the process has been joined.
        """
        self.__exception_queue = self._close_multiprocessing_queue(self.__exception_queue)
        self._terminate = None
        self._mp_log_queue = None
        self._mp_log_level = None

    @staticmethod
    def _close_multiprocessing_queue(mp_queue: _CloseableQueue | None) -> None:
        if mp_queue is None:
            return None
        mp_queue.close()
        mp_queue.join_thread()
        return None

    def propagate_exception(self):
        """
        Raises any exception that was caught by the process
        :return:
        """
        if self.__exception_queue is None:
            return
        try:
            exc = self.__exception_queue.get(block=False)
            exc.re_raise()
        except queue.Empty:
            pass

    @abstractmethod
    def run_init(self):
        """
        Called once before the run loop
        :return:
        """
        pass

    @abstractmethod
    def run_cleanup(self):
        """
        Called once before cleanup
        :return:
        """
        pass

    @abstractmethod
    def run_loop(self):
        """
        Process behaviour should be implemented here.
        This function is repeatedly called until process exits.
        The check for graceful shutdown is performed between the loop iterations,
        so try to limit the run time for this method.
        :return:
        """
        pass


class AppOneShotProcess(AppProcess):
    """
    App process that runs only once and then exits
    """
    def run_loop(self):
        self.run_once()
        assert self._terminate is not None
        self._terminate.set()

    def run_cleanup(self):
        pass

    def run_init(self):
        pass

    @abstractmethod
    def run_once(self):
        """
        Process behaviour should be implemented here
        :return:
        """
        pass
