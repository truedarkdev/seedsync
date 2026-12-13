# Copyright 2017, Inderpreet Singh, All rights reserved.

import json
import os
import re
import time
from threading import BoundedSemaphore, Event
from typing import Optional, TypeGuard
from urllib.parse import unquote

import bottle
from bottle import HTTPResponse

from common import Constants, overrides
from controller.controller import Controller
from ..web_app import IHandler, WebApp


def _is_string_object_dict(value: object) -> TypeGuard[dict[str, object]]:
    return isinstance(value, dict)


def _is_object_list(value: object) -> TypeGuard[list[object]]:
    return isinstance(value, list)


class WebResponseActionCallback(Controller.Command.ICallback):
    """
    Controller action callback used by model streams to wait for action
    status.
    Clients should call wait() method to wait for the status,
    then query the status from 'success' and 'error'
    """

    def __init__(self) -> None:
        self.__event = Event()
        self.success: bool | None = None
        self.error: str | None = None
        self.error_code = 400
        # Transient diagnostic transport from the admitted Queue command;
        # never derive this from the request file identity or retained state.
        self.queue_trace_flow_id: str | None = None
        self.queue_ingress_token: str | None = None
        self.completion_trace_correlation: str | None = None

    @overrides(Controller.Command.ICallback)
    def on_failure(self, error: str, error_code: int = 400) -> None:
        self.success = False
        self.error = error
        self.error_code = error_code
        self.__event.set()

    @overrides(Controller.Command.ICallback)
    def on_success(self) -> None:
        self.success = True
        self.__event.set()

    def wait(self, timeout: float | None = None) -> bool:
        return self.__event.wait(timeout=timeout)


class ControllerHandler(IHandler):
    _ACTION_TIMEOUT = 30.0
    _QUEUE_ACTION_TIMEOUT = Constants.QUEUE_HTTP_WAIT_TIMEOUT_IN_SECS

    @classmethod
    def _queue_action_timeout(cls) -> float:
        """Return the Queue HTTP wait derived from the authority fence."""
        return float(cls._QUEUE_ACTION_TIMEOUT)
    _MAX_BULK_ITEMS = 100
    _MAX_CONCURRENT_BULK_REQUESTS = 1
    _GUARDED_ACTIONS = {
        Controller.Command.Action.EXTRACT,
        Controller.Command.Action.DELETE_LOCAL,
        Controller.Command.Action.DELETE_REMOTE
    }

    def __init__(self, controller: Controller, local_path: str | None = None) -> None:
        self.__controller = controller
        self.__local_path_root = self.__normalize_local_path(local_path)
        self.__bulk_request_limiter = BoundedSemaphore(self._MAX_CONCURRENT_BULK_REQUESTS)

    @staticmethod
    def __normalize_local_path(local_path: str | None) -> Optional[str]:
        if local_path is None or local_path.strip() == "":
            return None
        return os.path.realpath(local_path)

    @staticmethod
    def __check_file_name_safe(file_name: str) -> Optional[HTTPResponse]:
        if (
            file_name == "" or
            any(ord(char) < 32 or ord(char) == 127 for char in file_name)
        ):
            return HTTPResponse(body="Invalid file path", status=400)
        return None

    def __check_path_safe(self, file_name: str) -> Optional[HTTPResponse]:
        if self.__local_path_root is None:
            return HTTPResponse(body="Invalid file path", status=400)

        guard_response = ControllerHandler.__check_file_name_safe(file_name)
        if guard_response:
            return guard_response

        candidate_path = os.path.realpath(os.path.join(self.__local_path_root, file_name))
        try:
            common_path = os.path.commonpath([self.__local_path_root, candidate_path])
        except ValueError:
            common_path = ""

        if (
            os.path.normcase(common_path) != os.path.normcase(self.__local_path_root) or
            os.path.normcase(candidate_path) == os.path.normcase(self.__local_path_root)
        ):
            return HTTPResponse(body="Invalid file path", status=400)
        return None

    @staticmethod
    def __query_param(name: str) -> str | None:
        return bottle.request.query.get(name)

    @overrides(IHandler)
    def add_routes(self, web_app: WebApp) -> None:
        web_app.add_post_handler(
            "/server/command/queue/<file_name>",
            self.__handle_action_queue,
            required_scope="write"
        )
        web_app.add_post_handler(
            "/server/command/stop/<file_name>",
            self.__handle_action_stop,
            required_scope="write"
        )
        web_app.add_post_handler(
            "/server/command/extract/<file_name>",
            self.__handle_action_extract,
            required_scope="write"
        )
        web_app.add_post_handler(
            "/server/command/validate/<file_name>",
            self.__handle_action_validate,
            required_scope="write"
        )
        web_app.add_post_handler(
            "/server/command/retry_move/<file_name>",
            self.__handle_action_retry_move,
            required_scope="write"
        )
        web_app.add_post_handler(
            "/server/command/full_scan",
            self.__handle_action_full_scan,
            required_scope="admin",
            always_auth=True,
        )
        web_app.add_delete_handler(
            "/server/command/delete_local/<file_name>",
            self.__handle_action_delete_local,
            required_scope="write"
        )
        web_app.add_delete_handler(
            "/server/command/delete_remote/<file_name>",
            self.__handle_action_delete_remote,
            required_scope="write"
        )
        web_app.add_post_handler(
            "/server/command/bulk/<action>",
            self.__handle_action_bulk,
            required_scope="write"
        )

    @staticmethod
    def __get_action(action: str) -> Controller.Command.Action | None:
        return {
            "queue": Controller.Command.Action.QUEUE,
            "stop": Controller.Command.Action.STOP,
            "extract": Controller.Command.Action.EXTRACT,
            "validate": Controller.Command.Action.VALIDATE,
            "retry_move": Controller.Command.Action.RETRY_MOVE,
            "delete_local": Controller.Command.Action.DELETE_LOCAL,
            "delete_remote": Controller.Command.Action.DELETE_REMOTE
        }.get(action)

    def __execute_action(
        self,
        action: Controller.Command.Action,
        file_name: str,
        timeout: float | None = None,
        timing_context: dict[str, object] | None = None,
        wait_measurement: dict[str, int] | None = None,
        ingress_token: str | None = None,
        retry_move_guard: str | None = None,
        delete_guard_name: str | None = None,
    ) -> tuple[WebResponseActionCallback, bool]:
        command = Controller.Command(action, file_name)
        command.delete_guard_name = delete_guard_name
        if action is Controller.Command.Action.QUEUE and timeout is not None:
            command.queue_deadline_monotonic = time.monotonic() + timeout
        if retry_move_guard is not None:
            command.retry_move_guard = retry_move_guard
        if ingress_token is not None:
            command.queue_ingress_token = ingress_token
        if timing_context is not None:
            command.diagnostic_timing = timing_context
        callback = WebResponseActionCallback()
        if ingress_token is not None:
            callback.queue_ingress_token = ingress_token
        command.add_callback(callback)
        measure_queue_wait = False
        if action is Controller.Command.Action.QUEUE and wait_measurement is not None:
            try:
                measure_queue_wait = self.__controller.queue_http_wait_trace_enabled() is True
            except BaseException:
                # Optional diagnostic gating must not alter command behavior.
                pass
        self.__controller.queue_command(command)
        wait_started_ns = None
        if measure_queue_wait:
            try:
                candidate_ns = time.monotonic_ns()
                if type(candidate_ns) is int and candidate_ns >= 0:
                    wait_started_ns = candidate_ns
            except BaseException:
                # A clock failure leaves the diagnostic duration unknown.
                pass
        if ingress_token is not None:
            try:
                self.__controller.record_queue_ingress_phase(ingress_token, "before_wait")
            except BaseException:
                pass
        completed = callback.wait(timeout=timeout)
        if ingress_token is not None:
            try:
                outcome = ("timeout" if not completed else "success" if callback.success is True else
                           "failure" if callback.success is False else "unknown")
                self.__controller.record_queue_ingress_phase(ingress_token, "wait_return", outcome=outcome)
            except BaseException:
                pass
        if measure_queue_wait and wait_started_ns is not None and wait_measurement is not None:
            try:
                wait_finished_ns = time.monotonic_ns()
                if type(wait_finished_ns) is int and wait_finished_ns >= wait_started_ns:
                    wait_measurement["duration_ms"] = min(
                        2**31 - 1, (wait_finished_ns - wait_started_ns) // 1_000_000,
                    )
            except BaseException:
                # Duration collection must never change the wait result.
                pass
        return callback, completed

    @staticmethod
    def __queue_trace_headers(callback: WebResponseActionCallback) -> dict[str, str]:
        """Return only validated opaque Queue diagnostics for an authenticated response."""
        headers: dict[str, str] = {}
        for header_name, value, prefix in (
            (
                "X-SeedSync-Queue-Trace-Flow",
                getattr(callback, "queue_trace_flow_id", None),
                "fractional-queue:",
            ),
            (
                "X-SeedSync-Completion-Correlation",
                getattr(callback, "completion_trace_correlation", None),
                "completion:",
            ),
        ):
            if type(value) is not str or not value.startswith(prefix):
                continue
            opaque_value = value[len(prefix):]
            if len(opaque_value) != 16 or any(
                    character not in "0123456789abcdef" for character in opaque_value
            ):
                continue
            headers[header_name] = value
        return headers

    def __resolve_command_identifier(
        self,
        file_name: str,
        file_id: str | None = None,
        path_pair_id: str | None = None,
        *, for_delete: bool = False,
    ) -> tuple[str | None, str | None, HTTPResponse | None]:
        guard_response = self.__check_file_name_safe(file_name)
        if guard_response:
            return None, None, guard_response

        if file_id is not None:
            if file_id == "":
                return None, None, HTTPResponse(body="Invalid file_id query parameter", status=400)
            guard_response = self.__check_file_name_safe(file_id)
            if guard_response:
                return None, None, guard_response

        if path_pair_id is not None:
            if path_pair_id == "":
                return None, None, HTTPResponse(body="Invalid path_pair_id query parameter", status=400)
            guard_response = self.__check_file_name_safe(path_pair_id)
            if guard_response:
                return None, None, guard_response

        model_file_identities = self.__controller.get_model_file_command_identities()

        if file_id is not None:
            matches = [identity for identity in model_file_identities if identity[0] == file_id]
            if len(matches) != 1:
                return None, None, HTTPResponse(body="File identity did not match exactly one file", status=400)
            guard_response = self.__check_file_name_safe(matches[0][1])
            if guard_response:
                return None, None, guard_response
            return file_id, matches[0][1], None

        if path_pair_id is not None:
            matches = [
                identity for identity in model_file_identities
                if identity[1] == file_name and identity[2] == path_pair_id
            ]
            if len(matches) != 1:
                return None, None, HTTPResponse(body="File identity did not match exactly one file", status=400)
            guard_response = self.__check_file_name_safe(matches[0][0])
            if guard_response:
                return None, None, guard_response
            guard_response = self.__check_file_name_safe(matches[0][1])
            if guard_response:
                return None, None, guard_response
            return matches[0][0], matches[0][1], None

        matches = [identity for identity in model_file_identities if identity[1] == file_name]
        if len(matches) > 1:
            return None, None, HTTPResponse(
                body="File name '{}' is ambiguous; resend with file_id".format(file_name),
                status=400
            )
        if len(matches) == 1:
            if for_delete:
                guard_response = self.__check_file_name_safe(matches[0][0])
                if guard_response:
                    return None, None, guard_response
                return matches[0][0], matches[0][1], None
            return file_name, matches[0][1], None
        return file_name, file_name, None

    def __command_timing_started(self) -> int | None:
        try:
            started_ns = time.monotonic_ns()
        except BaseException:
            return None
        try:
            return started_ns if self.__controller.command_timing_enabled() is True else None
        except BaseException:
            return None

    @staticmethod
    def __command_timing_context(started_ns: int | None) -> dict[str, object] | None:
        if started_ns is None:
            return None
        try:
            return {"handler_entry_ns": started_ns, "handler_resolved_ns": time.monotonic_ns()}
        except BaseException:
            return {"handler_entry_ns": started_ns, "handler_resolved_ns": None}

    def __begin_queue_ingress_trace(self) -> str | None:
        try:
            value = self.__controller.begin_queue_ingress_trace()
            if type(value) is str:
                return value
        except BaseException:
            pass
        return None

    def __handle_action_queue(self, file_name: str) -> HTTPResponse:
        """Request a Queue action for one file."""
        ingress_token = self.__begin_queue_ingress_trace()
        handler_entry_ns = self.__command_timing_started()

        # value is double encoded
        file_name = unquote(file_name)

        file_identifier, _, error_response = self.__resolve_command_identifier(
            file_name,
            self.__query_param("file_id"),
            self.__query_param("path_pair_id")
        )
        if error_response:
            return error_response
        assert file_identifier is not None

        callback, completed = self.__execute_queue(file_identifier, handler_entry_ns, ingress_token)
        headers = self.__queue_trace_headers(callback)
        if not completed:
            return HTTPResponse(body="Operation timed out", status=504, headers=headers)
        if callback.success:
            return HTTPResponse(body="Queued file '{}'".format(file_name), headers=headers)
        else:
            return HTTPResponse(body=callback.error, status=callback.error_code, headers=headers)

    def __execute_queue(
        self, file_identifier: str, handler_entry_ns: int | None, ingress_token: str | None,
    ) -> tuple[WebResponseActionCallback, bool]:
        wait_measurement: dict[str, int] = {}
        callback, completed = self.__execute_action(
            Controller.Command.Action.QUEUE,
            file_identifier,
            timeout=self._queue_action_timeout(),
            timing_context=self.__command_timing_context(handler_entry_ns),
            wait_measurement=wait_measurement,
            ingress_token=ingress_token,
        )
        try:
            self.__controller.record_queue_http_wait_trace(
                file_identifier, completed, callback.success,
                flow_id=callback.queue_trace_flow_id,
                duration_ms=wait_measurement.get("duration_ms"),
            )
        except BaseException:
            # A diagnostic failure cannot change the completed command's response.
            pass
        return callback, completed

    def __handle_action_stop(self, file_name: str) -> HTTPResponse:
        """
        Request a STOP action
        :param file_name:
        :return:
        """
        # value is double encoded
        file_name = unquote(file_name)

        file_identifier, _, error_response = self.__resolve_command_identifier(
            file_name,
            self.__query_param("file_id"),
            self.__query_param("path_pair_id")
        )
        if error_response:
            return error_response
        assert file_identifier is not None

        callback, completed = self.__execute_action(
            Controller.Command.Action.STOP,
            file_identifier,
            timeout=self._ACTION_TIMEOUT
        )
        if not completed:
            return HTTPResponse(body="Operation timed out", status=504)
        if callback.success:
            return HTTPResponse(body="Stopped file '{}'".format(file_name))
        else:
            return HTTPResponse(body=callback.error, status=callback.error_code)

    def __handle_action_retry_move(self, file_name: str) -> HTTPResponse:
        file_name = unquote(file_name)
        file_id = self.__query_param("file_id")
        if file_id is None:
            return HTTPResponse(body="file_id is required", status=400)
        file_identifier, _, error_response = self.__resolve_command_identifier(file_name, file_id)
        if error_response:
            return error_response
        assert file_identifier is not None
        guard = bottle.request.headers.get("X-SeedSync-Retry-Move-Guard")
        if guard is not None and re.fullmatch(r"[a-f0-9]{32}:[a-f0-9]{64}:(?:initial|[a-f0-9]{64})", guard) is None:
            return HTTPResponse(body="Invalid Retry Move guard", status=400)
        callback, completed = self.__execute_action(
            Controller.Command.Action.RETRY_MOVE,
            file_identifier,
            timeout=self._ACTION_TIMEOUT,
            retry_move_guard=guard,
        )
        if not completed:
            return HTTPResponse(body="Operation timed out", status=504)
        if callback.success:
            return HTTPResponse(body="Move retry completed")
        return HTTPResponse(body=callback.error, status=callback.error_code)

    def __handle_action_full_scan(self) -> HTTPResponse:
        result = self.__controller.request_full_scan()
        # A 202 confirms only that both existing scanners accepted the request;
        # their owners report scan completion asynchronously.
        reason = result.get("reason")
        status = 202 if result.get("accepted") is True and \
            result.get("dispatch") == "both" and reason == "enqueued" else (
            403 if reason == "debug_gate_off" else 500
        )
        return HTTPResponse(
            body=json.dumps(result, separators=(",", ":"), allow_nan=False),
            status=status,
            headers={"Content-Type": "application/json"},
        )

    def __handle_action_extract(self, file_name: str) -> HTTPResponse:
        """
        Request a EXTRACT action
        :param file_name:
        :return:
        """
        # value is double encoded
        file_name = unquote(file_name)

        file_identifier, guard_name, error_response = self.__resolve_command_identifier(
            file_name,
            self.__query_param("file_id"),
            self.__query_param("path_pair_id")
        )
        if error_response:
            return error_response
        assert file_identifier is not None

        assert guard_name is not None
        guard_response = self.__check_path_safe(guard_name)
        if guard_response:
            return guard_response

        callback, completed = self.__execute_action(
            Controller.Command.Action.EXTRACT,
            file_identifier,
            timeout=self._ACTION_TIMEOUT
        )
        if not completed:
            return HTTPResponse(body="Operation timed out", status=504)
        if callback.success:
            return HTTPResponse(body="Requested extraction for file '{}'".format(file_name))
        else:
            return HTTPResponse(body=callback.error, status=callback.error_code)

    def __handle_action_delete_local(self, file_name: str) -> HTTPResponse:
        """
        Request a DELETE LOCAL action
        :param file_name:
        :return:
        """
        handler_entry_ns = self.__command_timing_started()

        # value is double encoded
        file_name = unquote(file_name)

        file_identifier, guard_name, error_response = self.__resolve_command_identifier(
            file_name,
            self.__query_param("file_id"),
            self.__query_param("path_pair_id"),
            for_delete=True,
        )
        if error_response:
            return error_response
        assert file_identifier is not None

        assert guard_name is not None
        guard_response = self.__check_path_safe(guard_name)
        if guard_response:
            return guard_response

        timing_context = self.__command_timing_context(handler_entry_ns)

        callback, completed = self.__execute_action(
            Controller.Command.Action.DELETE_LOCAL,
            file_identifier,
            delete_guard_name=guard_name,
            timeout=self._ACTION_TIMEOUT,
            timing_context=timing_context,
        )
        if not completed:
            return HTTPResponse(body="Operation timed out", status=504)
        if callback.success:
            return HTTPResponse(body="Requested local delete for file '{}'".format(file_name))
        else:
            return HTTPResponse(body=callback.error, status=callback.error_code)

    def __handle_action_validate(self, file_name: str) -> HTTPResponse:
        """
        Request a VALIDATE action
        :param file_name:
        :return:
        """
        # value is double encoded
        file_name = unquote(file_name)

        file_identifier, _, error_response = self.__resolve_command_identifier(
            file_name,
            self.__query_param("file_id"),
            self.__query_param("path_pair_id")
        )
        if error_response:
            return error_response
        assert file_identifier is not None

        callback, completed = self.__execute_action(
            Controller.Command.Action.VALIDATE,
            file_identifier,
            timeout=self._ACTION_TIMEOUT
        )
        if not completed:
            return HTTPResponse(body="Operation timed out", status=504)
        if callback.success:
            return HTTPResponse(body="Requested validation for file '{}'".format(file_name))
        else:
            return HTTPResponse(body=callback.error, status=callback.error_code)

    def __handle_action_delete_remote(self, file_name: str) -> HTTPResponse:
        """
        Request a DELETE REMOTE action
        :param file_name:
        :return:
        """
        # value is double encoded
        file_name = unquote(file_name)

        file_identifier, guard_name, error_response = self.__resolve_command_identifier(
            file_name,
            self.__query_param("file_id"),
            self.__query_param("path_pair_id"),
            for_delete=True,
        )
        if error_response:
            return error_response
        assert file_identifier is not None

        assert guard_name is not None
        guard_response = self.__check_path_safe(guard_name)
        if guard_response:
            return guard_response

        callback, completed = self.__execute_action(
            Controller.Command.Action.DELETE_REMOTE,
            file_identifier,
            delete_guard_name=guard_name,
            timeout=self._ACTION_TIMEOUT
        )
        if not completed:
            return HTTPResponse(body="Operation timed out", status=504)
        if callback.success:
            return HTTPResponse(body="Requested remote delete for file '{}'".format(file_name))
        else:
            return HTTPResponse(body=callback.error, status=callback.error_code)

    def __handle_action_bulk(self, action: str) -> HTTPResponse:
        command_action = self.__get_action(action)
        if command_action is None:
            return HTTPResponse(body="Unsupported bulk action '{}'".format(action), status=404)
        is_queue = command_action is Controller.Command.Action.QUEUE
        is_delete = command_action in (Controller.Command.Action.DELETE_LOCAL, Controller.Command.Action.DELETE_REMOTE)
        handler_entry_ns = self.__command_timing_started() if is_queue else None

        payload_value = bottle.request.json
        payload = payload_value if _is_string_object_dict(payload_value) else {}
        file_entries = payload.get("files")
        filenames = payload.get("filenames")

        ordered_commands: list[tuple[str, str, str | None]] = []
        seen_identifiers: set[str] = set()
        if _is_object_list(file_entries) and len(file_entries) > 0:
            if len(file_entries) > self._MAX_BULK_ITEMS:
                return HTTPResponse(
                    body="Bulk command exceeds maximum of {} items".format(self._MAX_BULK_ITEMS),
                    status=413
                )
            for file_entry in file_entries:
                if not _is_string_object_dict(file_entry):
                    return HTTPResponse(body="Bulk command files must be objects", status=400)
                file_name = file_entry.get("name")
                file_id = file_entry.get("file_id")
                path_pair_id = file_entry.get("path_pair_id")
                if not isinstance(file_name, str) or file_name == "":
                    return HTTPResponse(body="Bulk command file names must be non-empty strings", status=400)
                if file_id is not None and (not isinstance(file_id, str) or file_id == ""):
                    return HTTPResponse(body="Bulk command file_id values must be non-empty strings", status=400)
                if path_pair_id is not None and (not isinstance(path_pair_id, str) or path_pair_id == ""):
                    return HTTPResponse(body="Bulk command path_pair_id values must be non-empty strings", status=400)

                identifier, guard_name, error_response = self.__resolve_command_identifier(
                    file_name,
                    file_id,
                    path_pair_id,
                    for_delete=is_delete,
                )
                if error_response:
                    return error_response
                assert identifier is not None
                if identifier not in seen_identifiers:
                    ordered_commands.append((file_name, identifier, guard_name))
                    seen_identifiers.add(identifier)
        elif _is_object_list(filenames) and len(filenames) > 0:
            if len(filenames) > self._MAX_BULK_ITEMS:
                return HTTPResponse(
                    body="Bulk command exceeds maximum of {} items".format(self._MAX_BULK_ITEMS),
                    status=413
                )
            for file_name in filenames:
                if not isinstance(file_name, str) or file_name == "":
                    return HTTPResponse(body="Bulk command filenames must be non-empty strings", status=400)
                identifier, guard_name, error_response = self.__resolve_command_identifier(file_name, for_delete=is_delete)
                if error_response:
                    return error_response
                assert identifier is not None
                if identifier not in seen_identifiers:
                    ordered_commands.append((file_name, identifier, guard_name))
                    seen_identifiers.add(identifier)
        else:
            return HTTPResponse(
                body="Bulk command requires a non-empty 'files' or 'filenames' list",
                status=400
            )

        if not self.__bulk_request_limiter.acquire(blocking=False):
            return HTTPResponse(body="Bulk request already in progress", status=429)

        try:
            failures: list[str] = []
            success_count = 0
            for display_name, identifier, guard_name in ordered_commands:
                if command_action in self._GUARDED_ACTIONS:
                    if guard_name is None:
                        failures.append("'{}': Invalid file path".format(display_name))
                        continue
                    guard_response = self.__check_path_safe(guard_name)
                    if guard_response:
                        failures.append("'{}': Invalid file path".format(display_name))
                        continue

                if is_queue:
                    # A bulk request has one callback and ingress trace per resolved item.
                    callback, completed = self.__execute_queue(
                        identifier, handler_entry_ns, self.__begin_queue_ingress_trace(),
                    )
                else:
                    callback, completed = self.__execute_action(
                        command_action, identifier, timeout=self._ACTION_TIMEOUT,
                        delete_guard_name=guard_name if is_delete else None,
                    )
                if not completed:
                    failures.append("'{}': Operation timed out".format(display_name))
                elif callback.success:
                    success_count += 1
                else:
                    failures.append("'{}': {}".format(display_name, callback.error))

            body = "Bulk {} completed: {} succeeded, {} failed".format(
                action.replace("_", " "),
                success_count,
                len(failures)
            )
            if failures:
                body += ". " + "; ".join(failures)
                return HTTPResponse(body=body, status=400)
            return HTTPResponse(body=body)
        finally:
            self.__bulk_request_limiter.release()
