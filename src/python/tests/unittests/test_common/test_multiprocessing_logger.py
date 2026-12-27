# Copyright 2017, Inderpreet Singh, All rights reserved.

import io
import unittest
import logging
import sys
import threading
import time
import multiprocessing
import queue
from logging.handlers import QueueHandler

from testfixtures import LogCapture
import pytest
from unittest.mock import MagicMock, patch

from common import MultiprocessingLogger


pytestmark = pytest.mark.timeout(5)


def _child_logger(log_queue, log_level, name):
    root_logger = logging.getLogger()
    root_logger.handlers.clear()
    root_logger.addHandler(QueueHandler(log_queue))
    root_logger.setLevel(log_level)
    return root_logger.getChild(name)


def _process_1(log_queue, log_level):
    logger = _child_logger(log_queue, log_level, "process_1")
    logger.debug("Debug line")
    time.sleep(0.1)
    logger.info("Info line")
    time.sleep(0.1)
    logger.warning("Warning line")
    time.sleep(0.1)
    logger.error("Error line")


def _process_1_children(log_queue, log_level):
    logger = _child_logger(log_queue, log_level, "process_1")
    logger.debug("Debug line")
    logger.getChild("child_1").debug("Debug line")
    logger.getChild("child_1_1").debug("Debug line")


def _continuous_producer(log_queue, log_level, stop_event):
    # This producer deliberately outlives the reader. Its trailing test records
    # cannot be flushed once the listener stops draining the pipe.
    log_queue.cancel_join_thread()
    logger = _child_logger(log_queue, log_level, "continuous")
    while not stop_event.is_set():
        logger.info("record")
        time.sleep(0.001)


class TestMultiprocessingLogger(unittest.TestCase):
    def setUp(self):
        self.logger = logging.getLogger(TestMultiprocessingLogger.__name__)
        handler = logging.StreamHandler(sys.stdout)
        self.logger.addHandler(handler)
        self.addCleanup(self.logger.removeHandler, handler)
        self.logger.setLevel(logging.DEBUG)
        formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(name)s - %(message)s")
        handler.setFormatter(formatter)

    def test_main_logger_receives_records(self):
        mp_logger = MultiprocessingLogger(self.logger)
        p_1 = multiprocessing.Process(target=_process_1,
                                      args=(mp_logger.queue, mp_logger.log_level))

        with LogCapture("TestMultiprocessingLogger.MPLogger.process_1") as log_capture:
            mp_logger.start()
            p_1.start()
            time.sleep(1)
            p_1.join()
            mp_logger.stop()

            log_capture.check(
                ("process_1", "DEBUG", "Debug line"),
                ("process_1", "INFO", "Info line"),
                ("process_1", "WARNING", "Warning line"),
                ("process_1", "ERROR", "Error line")
            )

    def test_stop_before_start_and_repeated_stop_are_safe(self):
        mp_logger = MultiprocessingLogger(self.logger)
        mp_logger.stop()
        mp_logger.stop()

    def test_children_names(self):
        mp_logger = MultiprocessingLogger(self.logger)
        p_1 = multiprocessing.Process(target=_process_1_children,
                                      args=(mp_logger.queue, mp_logger.log_level))

        with LogCapture("TestMultiprocessingLogger.MPLogger.process_1") as log_capture:
            mp_logger.start()
            p_1.start()
            time.sleep(1)
            p_1.join()
            mp_logger.stop()

            log_capture.check(
                ("process_1", "DEBUG", "Debug line"),
                ("process_1.child_1", "DEBUG", "Debug line"),
                ("process_1.child_1_1", "DEBUG", "Debug line"),
            )

    def test_stop_is_bounded_while_producer_is_still_live(self):
        mp_logger = MultiprocessingLogger(self.logger)
        received = threading.Event()

        def mark_received(record):
            received.set()
            return True

        records = mp_logger.logger.getChild("continuous")
        records.addFilter(mark_received)
        self.addCleanup(records.removeFilter, mark_received)
        stop_event = multiprocessing.Event()
        producer = multiprocessing.Process(
            target=_continuous_producer,
            args=(mp_logger.queue, mp_logger.log_level, stop_event),
        )
        self.addCleanup(mp_logger.stop)
        mp_logger.start()
        try:
            producer.start()
            self.assertTrue(received.wait(timeout=2), "Listener received no producer records")
            self.assertTrue(producer.is_alive())
            started_at = time.monotonic()
            mp_logger.stop()
            elapsed = time.monotonic() - started_at
            self.assertLess(elapsed, 2.0)
            self.assertTrue(producer.is_alive())
            mp_logger.propagate_exception()
        finally:
            if producer.pid is not None:
                try:
                    stop_event.set()
                    producer.join(timeout=0.5)
                finally:
                    if producer.is_alive():
                        producer.kill()
                        producer.join(timeout=0.5)
        self.assertEqual(producer.exitcode, 0)

    def test_stop_limits_an_already_busy_drain(self):
        for seconds_per_record, expected in ((0.5, 2), (0.0, 10000)):
            with self.subTest(seconds_per_record=seconds_per_record):
                mp_logger = MultiprocessingLogger(self.logger)
                # Keep the listener's nonblocking reads continuously ready, with
                # one record beyond the budget so a missed limit fails promptly.
                backlog = queue.SimpleQueue()
                record = self.logger.makeRecord("busy", logging.INFO, "", 0, "record", (), None)
                for _ in range(expected + 2):
                    backlog.put(record)

                entered = threading.Event()
                handled = 0

                def on_record(record):
                    nonlocal handled
                    handled += 1
                    if handled == 1:
                        entered.set()
                        self.assertTrue(mp_logger._MultiprocessingLogger__listener_shutdown.wait(timeout=2))
                    return False

                records = mp_logger.logger.getChild("busy")
                records.addFilter(on_record)
                try:
                    with patch.object(mp_logger.queue, "get", backlog.get), \
                            patch("common.multiprocessing_logger.time", wraps=time) as clock:
                        clock.monotonic.side_effect = lambda: handled * seconds_per_record
                        mp_logger.start()
                        try:
                            self.assertTrue(entered.wait(timeout=2))
                        finally:
                            mp_logger.stop()
                        mp_logger.propagate_exception()
                        self.assertEqual(handled, 1 + expected)
                finally:
                    records.removeFilter(on_record)

    def test_closed_stream_handlers_are_pruned_without_breaking_logging(self):
        closed_stream = io.StringIO()
        closed_handler = logging.StreamHandler(closed_stream)
        closed_handler.handleError = MagicMock()
        self.logger.addHandler(closed_handler)
        closed_stream.close()

        mp_logger = MultiprocessingLogger(self.logger)
        p_1 = multiprocessing.Process(target=_process_1,
                                      args=(mp_logger.queue, mp_logger.log_level))

        with LogCapture("TestMultiprocessingLogger.MPLogger.process_1") as log_capture:
            mp_logger.start()
            p_1.start()
            time.sleep(1)
            p_1.join()
            mp_logger.stop()

            log_capture.check(
                ("process_1", "DEBUG", "Debug line"),
                ("process_1", "INFO", "Info line"),
                ("process_1", "WARNING", "Warning line"),
                ("process_1", "ERROR", "Error line")
            )

        self.assertNotIn(closed_handler, self.logger.handlers)
        closed_handler.handleError.assert_not_called()

    @pytest.mark.timeout(15)
    def test_logger_levels(self):
        def _wait_for_records(log_capture, expected_count):
            deadline = time.time() + 5
            while len(log_capture.actual()) < expected_count and time.time() < deadline:
                time.sleep(0.01)
            self.assertEqual(expected_count, len(log_capture.actual()))

        # Debug level
        self.logger.setLevel(logging.DEBUG)
        with LogCapture("TestMultiprocessingLogger.MPLogger.process_1") as log_capture:
            mp_logger = MultiprocessingLogger(self.logger)
            p_1 = multiprocessing.Process(target=_process_1,
                                          args=(mp_logger.queue, mp_logger.log_level))
            mp_logger.start()
            p_1.start()
            time.sleep(0.2)
            p_1.join()
            _wait_for_records(log_capture, 4)
            mp_logger.stop()

            log_capture.check(
                ("process_1", "DEBUG", "Debug line"),
                ("process_1", "INFO", "Info line"),
                ("process_1", "WARNING", "Warning line"),
                ("process_1", "ERROR", "Error line")
            )

        # Info level
        self.logger.setLevel(logging.INFO)
        with LogCapture("TestMultiprocessingLogger.MPLogger.process_1") as log_capture:
            mp_logger = MultiprocessingLogger(self.logger)
            p_1 = multiprocessing.Process(target=_process_1,
                                          args=(mp_logger.queue, mp_logger.log_level))
            mp_logger.start()
            p_1.start()
            time.sleep(0.2)
            p_1.join()
            _wait_for_records(log_capture, 3)
            mp_logger.stop()

            log_capture.check(
                ("process_1", "INFO", "Info line"),
                ("process_1", "WARNING", "Warning line"),
                ("process_1", "ERROR", "Error line")
            )

        # Warning level
        self.logger.setLevel(logging.WARNING)
        with LogCapture("TestMultiprocessingLogger.MPLogger.process_1") as log_capture:
            mp_logger = MultiprocessingLogger(self.logger)
            p_1 = multiprocessing.Process(target=_process_1,
                                          args=(mp_logger.queue, mp_logger.log_level))
            mp_logger.start()
            p_1.start()
            time.sleep(0.2)
            p_1.join()
            _wait_for_records(log_capture, 2)
            mp_logger.stop()

            log_capture.check(
                ("process_1", "WARNING", "Warning line"),
                ("process_1", "ERROR", "Error line")
            )

        # Error level
        self.logger.setLevel(logging.ERROR)
        with LogCapture("TestMultiprocessingLogger.MPLogger.process_1") as log_capture:
            mp_logger = MultiprocessingLogger(self.logger)
            p_1 = multiprocessing.Process(target=_process_1,
                                          args=(mp_logger.queue, mp_logger.log_level))
            mp_logger.start()
            p_1.start()
            time.sleep(0.2)
            p_1.join()
            _wait_for_records(log_capture, 1)
            mp_logger.stop()

            log_capture.check(
                ("process_1", "ERROR", "Error line")
            )
