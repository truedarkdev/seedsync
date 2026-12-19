# Copyright 2017, Inderpreet Singh, All rights reserved.

from enum import Enum
import json
import time
from typing import Callable, List, Mapping, Optional

from .serialize import Serialize
from model import ModelFile
from model.file_record import capture_model_file_record, render_model_file_record


class SerializeModel(Serialize):
    """
    This class defines the serialization interface between the python backend
    and the EventSource client frontend for the model stream.
    """

    class UpdateEvent:
        class Change(Enum):
            ADDED = 0
            REMOVED = 1
            UPDATED = 2

        def __init__(
            self,
            change: Change,
            old_file: Optional[ModelFile],
            new_file: Optional[ModelFile],
            trace_metadata: Optional[dict[str, object]] = None,
        ) -> None:
            self.change = change
            self.old_file = old_file
            self.new_file = new_file
            self.trace_metadata = trace_metadata
            self.enqueue_timestamp_ms: Optional[int] = None
            self.queue_size_before_enqueue: Optional[int] = None
            self.queue_dropped_count_before_enqueue: Optional[int] = None
            self.__enqueue_monotonic_ns: Optional[int] = None

        def mark_enqueued(
            self,
            timestamp_ms: int,
            queue_size: Optional[int],
            dropped_count: Optional[int],
        ) -> None:
            self.enqueue_timestamp_ms = timestamp_ms
            self.queue_size_before_enqueue = queue_size
            self.queue_dropped_count_before_enqueue = dropped_count
            self.__enqueue_monotonic_ns = time.monotonic_ns()

        def mark_stream_emitted(
            self,
            sequence: int,
            queue_size: Optional[int] = None,
            dropped_count: Optional[int] = None,
        ) -> None:
            if self.trace_metadata is None:
                return
            emitted_at_ms = int(time.time_ns() / 1_000_000)
            emitted_monotonic_ns = time.monotonic_ns()
            metadata = dict(self.trace_metadata)
            metadata["enqueue_timestamp_ms"] = self.enqueue_timestamp_ms
            metadata["stream_emit_sequence"] = sequence
            metadata["stream_emit_timestamp_ms"] = emitted_at_ms
            metadata["queue_wait_ms"] = (
                max(0, emitted_monotonic_ns - self.__enqueue_monotonic_ns) // 1_000_000
                if self.__enqueue_monotonic_ns is not None else None
            )
            metadata["queue_size_before_enqueue"] = self.queue_size_before_enqueue
            metadata["queue_dropped_count_before_enqueue"] = self.queue_dropped_count_before_enqueue
            metadata["queue_size"] = queue_size
            metadata["queue_dropped_count"] = dropped_count
            self.trace_metadata = metadata

    # Event keys
    __EVENT_INIT = "model-init"
    __EVENT_UPDATE = {
        UpdateEvent.Change.ADDED: "model-added",
        UpdateEvent.Change.REMOVED: "model-removed",
        UpdateEvent.Change.UPDATED: "model-updated"
    }
    __KEY_UPDATE_OLD_FILE = "old_file"
    __KEY_UPDATE_NEW_FILE = "new_file"
    __KEY_UPDATE_TRACE = "trace"

    @staticmethod
    def __model_file_to_json_dict(
        model_file: ModelFile,
        progress_presentation_provider: Optional[
            Callable[[ModelFile], Mapping[str, object]]
        ] = None,
    ) -> dict[str, object]:
        json_dict = capture_model_file_record(model_file)
        startup_queued = False
        if progress_presentation_provider is not None:
            try:
                presentation = progress_presentation_provider(model_file)
            except Exception:
                # Presentation diagnostics must never interrupt model delivery.
                presentation = None
            if isinstance(presentation, Mapping):
                startup_queued = (model_file.is_dir and model_file.state == ModelFile.State.DEFAULT
                                  and presentation.get("state") == "queued")
                for key in ("download_progress", "transferred_size", "downloading_speed", "eta"):
                    if key in presentation:
                        json_dict[key] = presentation[key]
        json_dict["children"] = [
            SerializeModel.__model_file_to_json_dict(child, progress_presentation_provider)
            for child in model_file.get_children()
        ]
        return render_model_file_record(json_dict, startup_queued=startup_queued)

    def model(self, model_files: List[ModelFile]) -> str:
        """
        Serialize the model
        :return:
        """
        model_json_list = [SerializeModel.__model_file_to_json_dict(f) for f in model_files]
        model_json = json.dumps(model_json_list)
        return self._sse_pack(event=SerializeModel.__EVENT_INIT,
                              data=model_json)

    def update_event(
        self,
        event: UpdateEvent,
        progress_presentation_provider: Optional[
            Callable[[ModelFile], Mapping[str, object]]
        ] = None,
    ) -> str:
        model_file_json_dict = {
            SerializeModel.__KEY_UPDATE_OLD_FILE:
                SerializeModel.__model_file_to_json_dict(event.old_file) if event.old_file else None,
            SerializeModel.__KEY_UPDATE_NEW_FILE:
                SerializeModel.__model_file_to_json_dict(
                    event.new_file, progress_presentation_provider
                ) if event.new_file else None
        }
        if event.trace_metadata is not None:
            model_file_json_dict[SerializeModel.__KEY_UPDATE_TRACE] = event.trace_metadata
        model_file_json = json.dumps(model_file_json_dict)
        return self._sse_pack(event=SerializeModel.__EVENT_UPDATE[event.change],
                              data=model_file_json)
