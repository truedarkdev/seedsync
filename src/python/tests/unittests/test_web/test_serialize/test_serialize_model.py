# Copyright 2017, Inderpreet Singh, All rights reserved.

import unittest
import json
from datetime import datetime, timezone
from unittest.mock import patch

from .test_serialize import parse_stream
from web.serialize import SerializeModel
from model import ModelFile


class TestSerializeModel(unittest.TestCase):
    def test_nested_update_projects_once_after_committed_counter_overrides(self):
        parent = ModelFile("folder", True)
        child = ModelFile("item", False)
        parent.add_child(child)
        for file in (parent, child):
            file.state = ModelFile.State.DOWNLOADING
            file.remote_size = 100
            file.download_progress = file.transferred_size = 1

        def committed(file):
            count = 60 if file.is_dir else 40
            return dict(download_progress=count, transferred_size=count, downloading_speed=count + 1, eta=count + 2)

        event = SerializeModel.UpdateEvent(SerializeModel.UpdateEvent.Change.UPDATED, parent, parent)
        from model.download_view import project_download
        with patch("model.file_record.project_download", wraps=project_download) as project:
            data = json.loads(parse_stream(SerializeModel().update_event(event, committed))["data"])
        self.assertEqual(4, project.call_count)
        self.assertEqual(1, data["old_file"]["view"]["transferred"])
        record = data["new_file"]
        for row, count in ((record, 60), (record["children"][0], 40)):
            self.assertEqual((count, count, count + 1, count + 2),
                             (row["transferred_size"], row["download_progress"], row["downloading_speed"], row["eta"]))
            self.assertEqual((count, count), (row["view"]["transferred"], row["view"]["percent"]))

    def test_move_failed_state(self):
        file = ModelFile("movie.mkv", False)
        file.state = ModelFile.State.MOVE_FAILED

        data = json.loads(parse_stream(SerializeModel().model([file]))["data"])

        self.assertEqual("move_failed", data[0]["state"])

    def test_display_union_fields_serialize_without_changing_raw_fields(self):
        file = ModelFile("sample", True)
        file.remote_size = 40
        file.transferred_size = 10
        file.display_size_total = 100
        file.display_transferred_size = 70
        data = json.loads(parse_stream(SerializeModel().model([file]))["data"])[0]
        self.assertEqual((40, 10), (data["remote_size"], data["transferred_size"]))
        self.assertEqual((100, 70), (data["display_size_total"], data["display_transferred_size"]))
        self.assertFalse(data["explicitly_stopped"])
        self.assertFalse(data["complete_local_coverage"])

    def test_explicitly_stopped_serializes_as_presentation_authority(self):
        file = ModelFile("sample", False)
        file.explicitly_stopped = True
        file.complete_local_coverage = True

        data = json.loads(parse_stream(SerializeModel().model([file]))["data"])[0]

        self.assertTrue(data["explicitly_stopped"])
        self.assertTrue(data["complete_local_coverage"])

    def test_final_move_succeeded_is_additive_metadata(self):
        file = ModelFile("movie.mkv", False)
        file.state = ModelFile.State.DOWNLOADED
        file.final_move_succeeded = True

        data = json.loads(parse_stream(SerializeModel().model([file]))["data"])

        self.assertEqual("downloaded", data[0]["state"])
        self.assertIs(True, data[0]["final_move_succeeded"])

    def test_final_move_pending_is_serialized_without_changing_download_state(self):
        file = ModelFile("movie.mkv", False)
        file.state = ModelFile.State.DOWNLOADED
        file.complete_local_coverage = True
        file.final_move_pending = True

        data = json.loads(parse_stream(SerializeModel().model([file]))["data"])[0]

        self.assertEqual("downloaded", data["state"])
        self.assertIs(True, data["final_move_pending"])
        self.assertIs(False, data["final_move_succeeded"])

    def test_downloaded_timestamp_serializes_as_epoch_string_or_null(self):
        first = ModelFile("first.mkv", False)
        second = ModelFile("second.mkv", False)
        second.downloaded_timestamp = datetime(2018, 11, 9, 21, 40, 18, tzinfo=timezone.utc)

        data = json.loads(parse_stream(SerializeModel().model([first, second]))["data"])

        self.assertIsNone(data[0]["downloaded_timestamp"])
        self.assertEqual("1541799618.0", data[1]["downloaded_timestamp"])
    def test_event_names(self):
        serialize = SerializeModel()
        out = parse_stream(serialize.model([]))
        self.assertEqual("model-init", out["event"])
        out = parse_stream(
            serialize.update_event(SerializeModel.UpdateEvent(
                SerializeModel.UpdateEvent.Change.ADDED, None, None
            ))
        )
        self.assertEqual("model-added", out["event"])
        out = parse_stream(
            serialize.update_event(SerializeModel.UpdateEvent(
                SerializeModel.UpdateEvent.Change.UPDATED, None, None
            ))
        )
        self.assertEqual("model-updated", out["event"])
        out = parse_stream(
            serialize.update_event(SerializeModel.UpdateEvent(
                SerializeModel.UpdateEvent.Change.REMOVED, None, None
            ))
        )
        self.assertEqual("model-removed", out["event"])

    def test_model_is_a_list(self):
        serialize = SerializeModel()
        files = []
        out = parse_stream(serialize.model(files))
        data = json.loads(out["data"])
        self.assertEqual(list, type(data))

        files = [ModelFile("a", True), ModelFile("b", False)]
        out = parse_stream(serialize.model(files))
        data = json.loads(out["data"])
        self.assertEqual(list, type(data))
        self.assertEqual(2, len(data))

    def test_update_event_is_a_dict(self):
        serialize = SerializeModel()
        out = parse_stream(
            serialize.update_event(SerializeModel.UpdateEvent(
                SerializeModel.UpdateEvent.Change.UPDATED, None, None
            ))
        )
        data = json.loads(out["data"])
        self.assertEqual(dict, type(data))
        self.assertEqual(None, data["old_file"])
        self.assertEqual(None, data["new_file"])
        self.assertNotIn("trace", data)

    def test_target_trace_metadata_is_optional_and_stream_fields_are_correlated(self):
        event = SerializeModel.UpdateEvent(
            SerializeModel.UpdateEvent.Change.UPDATED,
            ModelFile("a", False),
            ModelFile("a", False),
            trace_metadata={"cycle": 4, "corr_id": "stop-resume:a:4", "file_id": "a"},
        )
        event.enqueue_timestamp_ms = 100
        event.queue_size_before_enqueue = 2
        event.queue_dropped_count_before_enqueue = 1
        event.mark_stream_emitted(9, queue_size=3, dropped_count=1)

        data = json.loads(parse_stream(SerializeModel().update_event(event))["data"])

        self.assertEqual(4, data["trace"]["cycle"])
        self.assertEqual("stop-resume:a:4", data["trace"]["corr_id"])
        self.assertEqual(9, data["trace"]["stream_emit_sequence"])
        self.assertEqual(3, data["trace"]["queue_size"])
        self.assertEqual(1, data["trace"]["queue_dropped_count"])
        self.assertEqual(2, data["trace"]["queue_size_before_enqueue"])

    def test_trace_queue_wait_uses_nonnegative_monotonic_duration(self):
        event = SerializeModel.UpdateEvent(
            SerializeModel.UpdateEvent.Change.UPDATED,
            ModelFile("a", False),
            ModelFile("a", False),
            trace_metadata={"cycle": 4},
        )
        event.mark_enqueued(200, queue_size=0, dropped_count=0)
        with patch("web.serialize.serialize_model.time.time_ns", return_value=100_000_000):
            event.mark_stream_emitted(1, queue_size=0, dropped_count=0)

        data = json.loads(parse_stream(SerializeModel().update_event(event))["data"])

        self.assertGreaterEqual(data["trace"]["queue_wait_ms"], 0)
        self.assertNotIn("monotonic", json.dumps(data["trace"]))

    def test_update_event_files(self):
        serialize = SerializeModel()
        a1 = ModelFile("a", False)
        a1.local_size = 100
        a2 = ModelFile("a", False)
        a2.local_size = 200

        out = parse_stream(
            serialize.update_event(SerializeModel.UpdateEvent(
                SerializeModel.UpdateEvent.Change.UPDATED, a1, a2
            ))
        )
        data = json.loads(out["data"])
        self.assertEqual("a", data["old_file"]["name"])
        self.assertEqual(100, data["old_file"]["local_size"])
        self.assertEqual("a", data["new_file"]["name"])
        self.assertEqual(200, data["new_file"]["local_size"])

        out = parse_stream(
            serialize.update_event(SerializeModel.UpdateEvent(
                SerializeModel.UpdateEvent.Change.ADDED, None, a1
            ))
        )
        data = json.loads(out["data"])
        self.assertEqual(None, data["old_file"])
        self.assertEqual("a", data["new_file"]["name"])
        self.assertEqual(100, data["new_file"]["local_size"])

        out = parse_stream(
            serialize.update_event(SerializeModel.UpdateEvent(
                SerializeModel.UpdateEvent.Change.ADDED, a2, None
            ))
        )
        data = json.loads(out["data"])
        self.assertEqual("a", data["old_file"]["name"])
        self.assertEqual(200, data["old_file"]["local_size"])
        self.assertEqual(None, data["new_file"])

    def test_presence_signals_are_identical_in_init_and_update_payloads(self):
        serialize = SerializeModel()
        file = ModelFile("zero.bin", False)
        file.remote_present = True
        file.local_present = True
        file.remote_has_transferable_content = True

        init_data = json.loads(parse_stream(serialize.model([file]))["data"])[0]
        update_data = json.loads(parse_stream(serialize.update_event(
            SerializeModel.UpdateEvent(
                SerializeModel.UpdateEvent.Change.UPDATED,
                file,
                file,
            )
        ))["data"])

        expected = {
            "remote_present": True,
            "local_present": True,
            "remote_has_transferable_content": True,
        }
        self.assertEqual(expected, {key: init_data[key] for key in expected})
        self.assertEqual(expected, {
            key: update_data["old_file"][key]
            for key in expected
        })
        self.assertEqual(expected, {
            key: update_data["new_file"][key]
            for key in expected
        })

    def test_file_name(self):
        serialize = SerializeModel()
        files = [ModelFile("a", True), ModelFile("b", False)]
        out = parse_stream(serialize.model(files))
        data = json.loads(out["data"])
        self.assertEqual(2, len(data))
        self.assertEqual("a", data[0]["name"])
        self.assertEqual("b", data[1]["name"])

    def test_file_is_dir(self):
        serialize = SerializeModel()
        files = [ModelFile("a", True), ModelFile("b", False)]
        out = parse_stream(serialize.model(files))
        data = json.loads(out["data"])
        self.assertEqual(2, len(data))
        self.assertEqual(True, data[0]["is_dir"])
        self.assertEqual(False, data[1]["is_dir"])

    def test_file_state(self):
        serialize = SerializeModel()
        a = ModelFile("a", True)
        a.state = ModelFile.State.DEFAULT
        b = ModelFile("b", False)
        b.state = ModelFile.State.DOWNLOADING
        c = ModelFile("c", True)
        c.state = ModelFile.State.QUEUED
        d = ModelFile("d", True)
        d.state = ModelFile.State.DOWNLOADED
        e = ModelFile("e", False)
        e.state = ModelFile.State.DELETED
        f = ModelFile("f", False)
        f.state = ModelFile.State.EXTRACTING
        g = ModelFile("g", False)
        g.state = ModelFile.State.EXTRACTED
        h = ModelFile("h", False)
        h.state = ModelFile.State.VALIDATING
        i = ModelFile("i", False)
        i.state = ModelFile.State.VALIDATED
        j = ModelFile("j", False)
        j.state = ModelFile.State.CORRUPT
        files = [a, b, c, d, e, f, g, h, i, j]
        out = parse_stream(serialize.model(files))
        data = json.loads(out["data"])
        self.assertEqual(10, len(data))
        self.assertEqual("default", data[0]["state"])
        self.assertEqual("downloading", data[1]["state"])
        self.assertEqual("queued", data[2]["state"])
        self.assertEqual("downloaded", data[3]["state"])
        self.assertEqual("deleted", data[4]["state"])
        self.assertEqual("extracting", data[5]["state"])
        self.assertEqual("extracted", data[6]["state"])
        self.assertEqual("validating", data[7]["state"])
        self.assertEqual("validated", data[8]["state"])
        self.assertEqual("corrupt", data[9]["state"])

    def test_validation_fields(self):
        serialize = SerializeModel()
        file = ModelFile("a", False)
        file.validation_progress = 42
        file.validation_error = "Checksum mismatch"
        file.corrupt_chunks = [1, 3]

        out = parse_stream(serialize.model([file]))
        data = json.loads(out["data"])

        self.assertEqual(42, data[0]["validation_progress"])
        self.assertEqual("Checksum mismatch", data[0]["validation_error"])
        self.assertEqual([1, 3], data[0]["corrupt_chunks"])

    def test_remote_size(self):
        serialize = SerializeModel()
        a = ModelFile("a", True)
        a.remote_size = None
        b = ModelFile("b", False)
        b.remote_size = 0
        c = ModelFile("c", True)
        c.remote_size = 100
        files = [a, b, c]
        out = parse_stream(serialize.model(files))
        data = json.loads(out["data"])
        self.assertEqual(3, len(data))
        self.assertEqual(None, data[0]["remote_size"])
        self.assertEqual(0, data[1]["remote_size"])
        self.assertEqual(100, data[2]["remote_size"])

    def test_local_size(self):
        serialize = SerializeModel()
        a = ModelFile("a", True)
        a.local_size = None
        b = ModelFile("b", False)
        b.local_size = 0
        c = ModelFile("c", True)
        c.local_size = 100
        files = [a, b, c]
        out = parse_stream(serialize.model(files))
        data = json.loads(out["data"])
        self.assertEqual(3, len(data))
        self.assertEqual(None, data[0]["local_size"])
        self.assertEqual(0, data[1]["local_size"])
        self.assertEqual(100, data[2]["local_size"])

    def test_transferred_size(self):
        serialize = SerializeModel()
        a = ModelFile("a", True)
        a.transferred_size = None
        b = ModelFile("b", False)
        b.transferred_size = 0
        c = ModelFile("c", True)
        c.transferred_size = 100
        files = [a, b, c]
        out = parse_stream(serialize.model(files))
        data = json.loads(out["data"])
        self.assertEqual(3, len(data))
        self.assertEqual(None, data[0]["transferred_size"])
        self.assertEqual(0, data[1]["transferred_size"])
        self.assertEqual(100, data[2]["transferred_size"])

    def test_download_progress(self):
        serialize = SerializeModel()
        a = ModelFile("a", True)
        a.download_progress = None
        b = ModelFile("b", False)
        b.download_progress = 0
        c = ModelFile("c", True)
        c.download_progress = 100
        files = [a, b, c]
        out = parse_stream(serialize.model(files))
        data = json.loads(out["data"])
        self.assertEqual(3, len(data))
        self.assertEqual(None, data[0]["download_progress"])
        self.assertEqual(0, data[1]["download_progress"])
        self.assertEqual(100, data[2]["download_progress"])

    def test_downloading_speed(self):
        serialize = SerializeModel()
        a = ModelFile("a", True)
        a.downloading_speed = None
        b = ModelFile("b", False)
        b.downloading_speed = 0
        c = ModelFile("c", True)
        c.downloading_speed = 100
        files = [a, b, c]
        out = parse_stream(serialize.model(files))
        data = json.loads(out["data"])
        self.assertEqual(3, len(data))
        self.assertEqual(None, data[0]["downloading_speed"])
        self.assertEqual(0, data[1]["downloading_speed"])
        self.assertEqual(100, data[2]["downloading_speed"])

    def test_eta(self):
        serialize = SerializeModel()
        a = ModelFile("a", True)
        a.eta = None
        b = ModelFile("b", False)
        b.eta = 0
        c = ModelFile("c", True)
        c.eta = 100
        files = [a, b, c]
        out = parse_stream(serialize.model(files))
        data = json.loads(out["data"])
        self.assertEqual(3, len(data))
        self.assertEqual(None, data[0]["eta"])
        self.assertEqual(0, data[1]["eta"])
        self.assertEqual(100, data[2]["eta"])

    def test_file_is_extractable(self):
        serialize = SerializeModel()
        a = ModelFile("a", True)
        a.is_extractable = False
        b = ModelFile("b", False)
        b.is_extractable = True
        files = [a, b]
        out = parse_stream(serialize.model(files))
        data = json.loads(out["data"])
        self.assertEqual(2, len(data))
        self.assertEqual(False, data[0]["is_extractable"])
        self.assertEqual(True, data[1]["is_extractable"])

    def test_file_is_stoppable(self):
        serialize = SerializeModel()
        a = ModelFile("a", True)
        a.is_stoppable = False
        b = ModelFile("b", False)
        b.is_stoppable = True
        files = [a, b]
        out = parse_stream(serialize.model(files))
        data = json.loads(out["data"])
        self.assertEqual(2, len(data))
        self.assertEqual(False, data[0]["is_stoppable"])
        self.assertEqual(True, data[1]["is_stoppable"])

    def test_local_created_timestamp(self):
        serialize = SerializeModel()
        a = ModelFile("a", True)
        b = ModelFile("b", False)
        b.local_created_timestamp = datetime(2018, 11, 9, 21, 40, 18, tzinfo=timezone.utc)
        files = [a, b]
        out = parse_stream(serialize.model(files))
        data = json.loads(out["data"])
        self.assertEqual(2, len(data))
        self.assertEqual(None, data[0]["local_created_timestamp"])
        self.assertEqual(str(1541799618.0), data[1]["local_created_timestamp"])

    def test_local_modified_timestamp(self):
        serialize = SerializeModel()
        a = ModelFile("a", True)
        b = ModelFile("b", False)
        b.local_modified_timestamp = datetime(2018, 11, 9, 21, 40, 18, tzinfo=timezone.utc)
        files = [a, b]
        out = parse_stream(serialize.model(files))
        data = json.loads(out["data"])
        self.assertEqual(2, len(data))
        self.assertEqual(None, data[0]["local_modified_timestamp"])
        self.assertEqual(str(1541799618.0), data[1]["local_modified_timestamp"])

    def test_remote_created_timestamp(self):
        serialize = SerializeModel()
        a = ModelFile("a", True)
        b = ModelFile("b", False)
        b.remote_created_timestamp = datetime(2018, 11, 9, 21, 40, 18, tzinfo=timezone.utc)
        files = [a, b]
        out = parse_stream(serialize.model(files))
        data = json.loads(out["data"])
        self.assertEqual(2, len(data))
        self.assertEqual(None, data[0]["remote_created_timestamp"])
        self.assertEqual(str(1541799618.0), data[1]["remote_created_timestamp"])

    def test_remote_modified_timestamp(self):
        serialize = SerializeModel()
        a = ModelFile("a", True)
        b = ModelFile("b", False)
        b.remote_modified_timestamp = datetime(2018, 11, 9, 21, 40, 18, tzinfo=timezone.utc)
        files = [a, b]
        out = parse_stream(serialize.model(files))
        data = json.loads(out["data"])
        self.assertEqual(2, len(data))
        self.assertEqual(None, data[0]["remote_modified_timestamp"])
        self.assertEqual(str(1541799618.0), data[1]["remote_modified_timestamp"])

    def test_children(self):
        serialize = SerializeModel()
        a = ModelFile("a", True)
        b = ModelFile("b", True)
        b.add_child(ModelFile("ba", False))
        b.add_child(ModelFile("bb", True))
        c = ModelFile("c", True)
        ca = ModelFile("ca", True)
        ca.add_child(ModelFile("caa", False))
        ca.add_child(ModelFile("cab", False))
        c.add_child(ca)
        cb = ModelFile("cb", False)
        c.add_child(cb)
        c.eta = 100
        files = [a, b, c]
        out = parse_stream(serialize.model(files))
        data = json.loads(out["data"])
        self.assertEqual(3, len(data))
        self.assertEqual(list, type(data[0]["children"]))
        self.assertEqual(0, len(data[0]["children"]))
        self.assertEqual(list, type(data[1]["children"]))
        self.assertEqual(2, len(data[1]["children"]))
        self.assertEqual("ba", data[1]["children"][0]["name"])
        self.assertEqual(0, len(data[1]["children"][0]["children"]))
        self.assertEqual("bb", data[1]["children"][1]["name"])
        self.assertEqual(0, len(data[1]["children"][1]["children"]))
        self.assertEqual(list, type(data[2]["children"]))
        self.assertEqual(2, len(data[2]["children"]))
        self.assertEqual("ca", data[2]["children"][0]["name"])
        self.assertEqual(2, len(data[2]["children"][0]["children"]))
        self.assertEqual("caa", data[2]["children"][0]["children"][0]["name"])
        self.assertEqual(0, len(data[2]["children"][0]["children"][0]["children"]))
        self.assertEqual("cab", data[2]["children"][0]["children"][1]["name"])
        self.assertEqual(0, len(data[2]["children"][0]["children"][1]["children"]))
        self.assertEqual("cb", data[2]["children"][1]["name"])
        self.assertEqual(0, len(data[2]["children"][1]["children"]))

    def test_full_path(self):
        serialize = SerializeModel()
        a = ModelFile("a", True)
        b = ModelFile("b", True)
        b.add_child(ModelFile("ba", False))
        b.add_child(ModelFile("bb", True))
        c = ModelFile("c", True)
        ca = ModelFile("ca", True)
        ca.add_child(ModelFile("caa", False))
        ca.add_child(ModelFile("cab", False))
        c.add_child(ca)
        cb = ModelFile("cb", False)
        c.add_child(cb)
        c.eta = 100
        files = [a, b, c]
        out = parse_stream(serialize.model(files))
        data = json.loads(out["data"])
        self.assertEqual(3, len(data))
        self.assertEqual("a", data[0]["full_path"])
        self.assertEqual("b", data[1]["full_path"])
        self.assertEqual("b/ba", data[1]["children"][0]["full_path"])
        self.assertEqual("b/bb", data[1]["children"][1]["full_path"])
        self.assertEqual("c", data[2]["full_path"])
        self.assertEqual("c/ca", data[2]["children"][0]["full_path"])
        self.assertEqual("c/ca/caa", data[2]["children"][0]["children"][0]["full_path"])
        self.assertEqual("c/ca/cab", data[2]["children"][0]["children"][1]["full_path"])
        self.assertEqual("c/cb", data[2]["children"][1]["full_path"])
