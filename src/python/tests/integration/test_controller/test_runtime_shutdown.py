import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event
from unittest.mock import Mock, patch

import pytest

from controller import Controller, ControllerJob
from controller.controller import ControllerError
from controller.extract import ExtractProcess
from controller.validate import ValidateProcess
from lftp import Lftp
from tests.integration.test_controller import test_controller_multi_path as fixtures
from tests.utils import requires_live_ssh


@pytest.fixture
def paths():
    fixture = fixtures.TestControllerMultiPath()
    fixture.setUp()
    try:
        yield fixture
    finally:
        try:
            fixture.tearDown()
        finally:
            fixture.doCleanups()


@requires_live_ssh
def test_controller_job_preflight_refusal_closes_live_local_pty(paths):
    controller = paths.controller = Controller(paths.context, paths.controller_persist)
    backend = controller._Controller__lftp
    assert isinstance(backend, Lftp)
    pty = backend._Lftp__process
    assert pty.isalive()
    local = Path(paths.local_movies)
    local.rename(local.with_name("held-final"))
    local.write_bytes(b"fixture blocks the configured directory")
    backend_pid = pty.pid

    job = ControllerJob(paths.context, controller, Mock())
    try:
        job.start()
        job.join(10)
        assert not job.is_alive()
        with pytest.raises(ControllerError, match="Required runtime storage root"):
            job.propagate_exception()
        alive_after_cleanup = pty.isalive()
        print(json.dumps({"pty_pid": backend_pid, "preflight_refused": True,
                          "pty_alive_after_job_cleanup": alive_after_cleanup}), flush=True)
        assert not alive_after_cleanup, "failed ControllerJob setup retained the live LFTP child"
        assert controller._Controller__mp_logger.queue._closed
    finally:
        if pty.isalive():
            backend.force_close()


@requires_live_ssh
def test_held_native_extract_start_allows_validate_process_to_exit(paths):
    paths._start_controller()
    controller = paths.controller
    extract, validate = controller.extract_process, controller.validate_process
    extract_entered, release, validate_released = (Event() for _ in range(3))
    start_extract = ExtractProcess.start
    close_extract, close_validate = ExtractProcess.close_queues, ValidateProcess.close_queues
    released = []

    def held_start(process):
        if process is extract:
            extract_entered.set()
            assert release.wait(10)
        start_extract(process)

    def finish_extract(process):
        close_extract(process)
        if process is extract:
            released.append(process)

    def finish_validate(process):
        close_validate(process)
        if process is validate:
            released.append(process)
            validate_released.set()

    with (patch.object(ExtractProcess, "start", new=held_start),
          patch.object(ExtractProcess, "close_queues", new=finish_extract),
          patch.object(ValidateProcess, "close_queues", new=finish_validate)):
        ready = controller._Controller__validate_worker.ready(False)
        assert ready.finished.result(timeout=3)
        assert validate.pid is not None
        pending = controller._Controller__extract_worker.ready(False)
        try:
            assert extract_entered.wait(3)
            with ThreadPoolExecutor(max_workers=1) as executor:
                closing = executor.submit(controller.exit)
                try:
                    assert validate_released.wait(5), "Validate teardown waited for the held Extract start"
                    assert released == [validate] and not validate.is_alive()
                    assert not closing.done()
                    assert not controller._Controller__mp_logger.queue._closed
                finally:
                    release.set()
                closing.result(timeout=8)
        finally:
            release.set()
        assert pending.finished.result(timeout=3)
        assert released == [validate, extract]
        assert extract.pid is not None and not extract.is_alive()
        assert controller._Controller__mp_logger.queue._closed
