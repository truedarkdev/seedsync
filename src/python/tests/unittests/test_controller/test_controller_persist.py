# Copyright 2017, Inderpreet Singh, All rights reserved.

import threading
import unittest
import json
import tempfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import MagicMock, patch

from common import PersistError
from controller import ControllerPersist
from controller.controller_persist import FolderIntentWrite
from controller.persist_keys import (
    KEY_SEP, canonical_scoped_parts, has_persist_marker, marker_paths_for_pair, persist_key, strip_persist_key,
)
from model import ModelFile


class TestControllerPersist(unittest.TestCase):
    def test_ordered_folder_stop_replaces_exact_intent_and_preserves_peer(self):
        persist = ControllerPersist()
        folder_id, child_id, peer_id = '["a","folder"]', '["a","folder/part"]', '["b","folder"]'
        original, peer = ((value * 64, "f" * 64) for value in ("a", "b"))
        persist.folder_resume_intents[folder_id] = original
        held, release = threading.Event(), threading.Event()
        prepare = persist._prepare_file

        @contextmanager
        def held_prepare(path, serialize):
            with prepare(path, serialize) as pending:
                if threading.current_thread().name.startswith("stop") and not held.is_set():
                    held.set()
                    self.assertTrue(release.wait(5))
                yield pending

        with tempfile.TemporaryDirectory() as directory, ThreadPoolExecutor(max_workers=1, thread_name_prefix="stop") as pool:
            path = str(Path(directory, "state.json"))
            with patch.object(persist, "_prepare_file", held_prepare):
                stop_edit = FolderIntentWrite(folder_id, None, (child_id, True))
                stopping = pool.submit(persist.write_folder_intent, path, stop_edit)
                try:
                    self.assertTrue(held.wait(2))
                    peer_receipt = persist.write_folder_intent(path, FolderIntentWrite(peer_id, peer))
                    other = ControllerPersist.from_file(path)
                    self.assertEqual({folder_id: original, peer_id: peer}, other.folder_resume_intents)
                    self.assertFalse(other.stopped_file_names)
                finally:
                    release.set()
                stop_receipt = stopping.result(timeout=3)
            persist.to_file(path)
            saved = ControllerPersist.from_file(path)
            self.assertEqual({peer_id: peer}, saved.folder_resume_intents)
            self.assertEqual({child_id}, saved.stopped_file_names)
            persist.join_folder_intent(stop_receipt)
            persist.join_folder_intent(peer_receipt)
            restored = persist.write_folder_intent(path, FolderIntentWrite(folder_id, original, (child_id, False)))
            persist.to_file(path)
            saved = ControllerPersist.from_file(path)
            self.assertEqual({folder_id: original, peer_id: peer}, saved.folder_resume_intents)
            self.assertFalse(saved.stopped_file_names)
            persist.join_folder_intent(restored)
            self.assertEqual(saved.folder_resume_intents, persist.folder_resume_intents)
            self.assertEqual(saved.stopped_file_names, persist.stopped_file_names)

    def test_prepared_folder_write_rebases_and_carries_only_committed_peers(self):
        persist = ControllerPersist()
        first = FolderIntentWrite('["a","folder"]', ("a" * 64, "b" * 64))
        peer = FolderIntentWrite('["b","folder"]', ("c" * 64, "d" * 64))
        held, release = threading.Event(), threading.Event()
        prepare = persist._prepare_file

        @contextmanager
        def held_prepare(path, serialize):
            with prepare(path, serialize) as pending:
                if threading.current_thread().name.startswith("first") and not held.is_set():
                    held.set()
                    self.assertTrue(release.wait(5))
                yield pending

        with tempfile.TemporaryDirectory() as directory, ThreadPoolExecutor(max_workers=1, thread_name_prefix="first") as pool:
            file_path = str(Path(directory, "state.json"))
            with patch.object(persist, "_prepare_file", held_prepare):
                request = pool.submit(persist.write_folder_intent, file_path, first)
                try:
                    self.assertTrue(held.wait(2))
                    peer = persist.write_folder_intent(file_path, peer)
                    with persist.state_transaction():
                        persist.stopped_file_names.add("another-path")
                    persist.to_file(file_path)
                    before = ControllerPersist.from_file(file_path)
                    self.assertEqual({peer.file_id: peer.identity}, before.folder_resume_intents)
                    self.assertEqual({}, persist.folder_resume_intents)
                finally:
                    release.set()
                first = request.result(timeout=3)
            after = ControllerPersist.from_file(file_path)
            self.assertEqual({first.file_id: first.identity, peer.file_id: peer.identity}, after.folder_resume_intents)
            self.assertEqual({"another-path"}, after.stopped_file_names)
            with persist.state_transaction():
                persist.join_folder_intent(first)
                persist.join_folder_intent(peer)
                persist.folder_resume_intents.pop(first.file_id)
            persist.to_file(file_path)
            self.assertEqual({peer.file_id: peer.identity}, ControllerPersist.from_file(file_path).folder_resume_intents)

    def test_failed_folder_write_cannot_be_reported_by_unrelated_save(self):
        persist = ControllerPersist()
        failed = FolderIntentWrite('["a","folder"]', ("a" * 64, "b" * 64))
        with tempfile.TemporaryDirectory() as directory:
            file_path = str(Path(directory, "state.json"))
            persist.to_file(file_path)
            with patch.object(persist, "_prepare_file", side_effect=OSError("failed write")):
                with self.assertRaisesRegex(OSError, "failed write"):
                    persist.write_folder_intent(file_path, failed)
            persist.to_file(file_path)
            self.assertFalse(ControllerPersist.from_file(file_path).folder_resume_intents)

    def test_guarded_retirement_cannot_replace_a_newer_ordered_snapshot(self):
        persist = ControllerPersist()
        folder_id, peer_id = '["a","folder"]', '["b","folder"]'
        original, peer = ((value * 64, "f" * 64) for value in ("a", "b"))
        persist.folder_resume_intents[folder_id] = original
        edit = FolderIntentWrite(folder_id, None)
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory, "state.json"))
            persist.to_file(path)

            def peer_wins(replace_current):
                persist.write_folder_intent(path, FolderIntentWrite(peer_id, peer))
                return replace_current()

            self.assertFalse(persist.try_folder_intent_write(path, edit, peer_wins))
            self.assertEqual({folder_id: original, peer_id: peer}, ControllerPersist.from_file(path).folder_resume_intents)
            self.assertFalse(edit.settled.is_set())
            self.assertEqual({folder_id: original}, persist.folder_resume_intents)

            def permit(replace_current):
                with persist.state_transaction():
                    self.assertTrue(replace_current())
                    persist.join_folder_intent(edit)
                    return True

            self.assertTrue(persist.try_folder_intent_write(path, edit, permit))
            persist.to_file(path)
            self.assertEqual({peer_id: peer}, ControllerPersist.from_file(path).folder_resume_intents)
            self.assertTrue(edit.settled.is_set())

    def test_discarding_unjoined_folder_write_preserves_previous_and_peer_intents(self):
        persist = ControllerPersist()
        file_id, peer_id = '["a","folder"]', '["b","folder"]'
        previous, superseded, peer = ((value * 64, "f" * 64) for value in ("a", "b", "c"))
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory, "state.json"))
            persist.folder_resume_intents[file_id] = previous
            stale = persist.write_folder_intent(path, FolderIntentWrite(file_id, superseded))
            current = persist.write_folder_intent(path, FolderIntentWrite(peer_id, peer))
            self.assertEqual({file_id: superseded, peer_id: peer}, ControllerPersist.from_file(path).folder_resume_intents)
            persist.discard_folder_intent(stale)
            persist.to_file(path)
            expected = {file_id: previous, peer_id: peer}
            self.assertEqual(expected, ControllerPersist.from_file(path).folder_resume_intents)
            persist.join_folder_intent(current)
            self.assertEqual(expected, persist.folder_resume_intents)

    def test_state_transactions_remain_reentrant_when_lock_logging_fails(self):
        persist = ControllerPersist()
        logger = MagicMock()
        logger.info.side_effect = logger.error.side_effect = RuntimeError("diagnostic delivery failed")
        observer = persist.state_lock_for_monitor(logger)

        def try_serializing():
            with persist.try_state_transaction() as acquired:
                return persist.to_str() if acquired else None

        with ThreadPoolExecutor(max_workers=1) as pool, patch("controller.observed_lock.HOLD_LIMIT_NS", 0):
            with persist.state_transaction() as transaction:
                self.assertIsNone(transaction)
                with persist.try_state_transaction() as nested:
                    self.assertTrue(nested)
                    persist.stopped_file_names.add("selected")
                self.assertIsNone(pool.submit(try_serializing).result(timeout=2))
                observer.check_hold()
                logger.info.assert_called_once()
                logger.error.assert_called_once()
            restored = ControllerPersist.from_str(pool.submit(try_serializing).result(timeout=2))
            self.assertEqual({"selected"}, restored.stopped_file_names)

    def test_slow_save_cannot_block_or_overwrite_a_newer_durable_transaction(self):
        persist = ControllerPersist()
        target = '["pair-a","folder"]'
        received, release = threading.Event(), threading.Event()
        prepare = persist._prepare_file

        @contextmanager
        def held_prepare(path, serialize):
            if threading.current_thread().name.startswith("periodic"):
                # Capture before pausing and let the real writer create and
                # close the older temp file only after the nested save wins.
                older = serialize()
                received.set()
                if not release.wait(5):
                    raise TimeoutError("periodic writer was not released")
                with prepare(path, lambda: older) as pending:
                    yield pending
            else:
                with prepare(path, serialize) as pending:
                    yield pending

        def stop_in_transaction(path):
            with persist.state_transaction():
                persist.folder_resume_intents.pop(target)
                persist.stopped_file_names.add(target)
                persist.to_file(path)

        with tempfile.TemporaryDirectory() as directory:
            file_path = Path(directory) / "controller.persist"
            persist.folder_resume_intents[target] = ("a" * 64, "b" * 64)
            persist.to_file(str(file_path))
            with patch.object(persist, "_prepare_file", held_prepare), \
                    ThreadPoolExecutor(1, thread_name_prefix="periodic") as periodic, \
                    ThreadPoolExecutor(1, thread_name_prefix="controller") as controller:
                older_save = periodic.submit(persist.to_file, str(file_path))
                try:
                    self.assertTrue(received.wait(3))
                    controller.submit(stop_in_transaction, str(file_path)).result(timeout=3)
                    before_release = ControllerPersist.from_file(str(file_path))
                    self.assertEqual({target}, before_release.stopped_file_names)
                    self.assertFalse(before_release.folder_resume_intents)
                finally:
                    release.set()
                older_save.result(timeout=3)
            reopened = ControllerPersist.from_file(str(file_path))
            self.assertEqual({target}, reopened.stopped_file_names)
            self.assertFalse(reopened.folder_resume_intents)
            self.assertEqual([], list(file_path.parent.glob(".tmp_persist_*")))
            backups = list((file_path.parent / "backups").iterdir())
            self.assertEqual(1, len(backups))
            self.assertIn(target, ControllerPersist.from_file(str(backups[0])).folder_resume_intents)

    def test_replace_failure_preserves_previous_file_and_allows_retry(self):
        persist = ControllerPersist()
        with tempfile.TemporaryDirectory() as directory:
            file_path = Path(directory) / "controller.persist"
            persist.to_file(str(file_path))
            persist.stopped_file_names.add("newer")
            with patch("controller.controller_persist.os.replace", side_effect=OSError("unavailable")):
                with self.assertRaisesRegex(OSError, "unavailable"):
                    persist.to_file(str(file_path))
            self.assertEqual(set(), ControllerPersist.from_file(str(file_path)).stopped_file_names)
            self.assertEqual([], list(file_path.parent.glob(".tmp_persist_*")))
            persist.to_file(str(file_path))
            self.assertEqual({"newer"}, ControllerPersist.from_file(str(file_path)).stopped_file_names)

    def test_display_progress_floors_round_trip_and_reject_terminal_floor(self):
        file_id = '["pair-a","sample.bin"]'
        persist = ControllerPersist()
        persist.display_progress_floors[file_id] = (90, 90, 100, 1, 100)
        reloaded = ControllerPersist.from_str(persist.to_str())
        self.assertEqual({file_id: (90, 90, 100, 1, 100)}, reloaded.display_progress_floors)
        persist.display_progress_floors = {file_id: (199, 99, 200, 1, 200)}
        self.assertEqual(
            {file_id: (199, 99, 200, 1, 200)},
            ControllerPersist.from_str(persist.to_str()).display_progress_floors,
        )
        with self.assertRaises(PersistError):
            ControllerPersist.from_str(json.dumps({
                "downloaded": [], "extracted": [],
                "display_progress_floors": {file_id: {
                    "bytes": 100, "percent": 99, "size": 100, "mtime": 1, "subset": 100,
                }},
            }))
        with self.assertRaises(PersistError):
            ControllerPersist.from_str(json.dumps({
                "downloaded": [], "extracted": [],
                "display_progress_floors": {file_id: {
                    "bytes": 90, "percent": 12, "size": 100, "mtime": 1, "subset": 101,
                }},
            }))

    def test_downloaded_timestamps_are_optional_and_drop_invalid_values(self):
        legacy = ControllerPersist.from_str('{"downloaded": [], "extracted": []}')
        self.assertEqual({}, legacy.downloaded_timestamps)

        first = ' ["pair-a","same.mkv"] '
        second = '["pair-b","same.mkv"]'
        third = '["pair-c","same.mkv"]'
        persist = ControllerPersist.from_str(json.dumps({
            "downloaded": [first.strip(), second, third],
            "extracted": [],
            "downloaded_timestamps": {
                first.strip(): 10,
                second: 20.5,
                third: 30,
                "huge": 1e20,
                "negative": -1,
                "infinite": float("inf"),
                "boolean": True,
                "text": "40",
            },
        }))

        self.assertEqual({
            first.strip(): 10.0,
            second: 20.5,
            third: 30.0,
            "huge": 1e20,
        }, persist.downloaded_timestamps)
        restored = ControllerPersist.from_str(persist.to_str())
        self.assertEqual(persist.downloaded_timestamps, restored.downloaded_timestamps)

    def test_move_failure_counts_round_trip_and_missing_key_is_backward_compatible(self):
        file_id = '["movies","movie.mkv"]'
        persist = ControllerPersist()
        persist.move_failure_counts[file_id] = 4

        restored = ControllerPersist.from_str(persist.to_str())
        legacy = ControllerPersist.from_str('{"downloaded": [], "extracted": []}')

        self.assertEqual({file_id: 4}, restored.move_failure_counts)
        self.assertEqual({}, legacy.move_failure_counts)

    def test_final_move_succeeded_round_trip_and_missing_key_is_backward_compatible(self):
        file_id = '["movies","movie.mkv"]'
        persist = ControllerPersist()
        persist.final_move_succeeded_file_names.add(file_id)

        restored = ControllerPersist.from_str(persist.to_str())
        legacy = ControllerPersist.from_str('{"downloaded": [], "extracted": []}')

        self.assertEqual({file_id}, restored.final_move_succeeded_file_names)
        self.assertEqual(set(), legacy.final_move_succeeded_file_names)

    def test_resume_sources_round_trip_is_canonical_and_legacy_load_is_empty(self):
        first = '["pair-a","sample.bin"]'
        second = '["pair-b","sample.bin"]'
        default = "default-sample.bin"
        persist = ControllerPersist()
        persist.resume_source_identities = {
            first: (100, 1700000000), second: (100, 1700000001), default: (100, 1700000002),
        }

        restored = ControllerPersist.from_str(persist.to_str())
        legacy = ControllerPersist.from_str('{"downloaded": [], "extracted": []}')

        self.assertEqual(persist.resume_source_identities, restored.resume_source_identities)
        self.assertEqual({}, legacy.resume_source_identities)

    def test_resume_sources_reject_noncanonical_or_invalid_identity(self):
        for source in (
            '{"resume_sources": {"pair-a\u001flegacy-name": {"size": 1, "mtime": 2}}, "downloaded": [], "extracted": []}',
            '{"resume_sources": {"[\\"pair-a\\",\\"sample.bin\\"]": {"size": -1, "mtime": 2}}, "downloaded": [], "extracted": []}',
            '{"resume_sources": {"[\\"pair-a\\",\\"sample.bin\\"]": {"size": 1, "mtime": true}}, "downloaded": [], "extracted": []}',
        ):
            with self.subTest(source=source), self.assertRaises(PersistError):
                ControllerPersist.from_str(source)

    def test_folder_restart_intents_round_trip_independently_of_file_resume_sources(self):
        canonical = '["pair-a","folder"]'
        identity = ("a" * 64, "b" * 64)
        restored = ControllerPersist.from_str(json.dumps({
            "downloaded": [], "extracted": [],
            "resume_sources": {'["pair-a","file.bin"]': {"size": 1, "mtime": 2}},
            "folder_resume_intents": {
                canonical: {"source": identity[0], "scope": identity[1]},
                '["pair-a", "noncanonical"]': {"source": identity[0], "scope": identity[1]},
                '["pair-b","invalid"]': {"source": identity[0], "scope": "invalid"},
            },
        }))

        self.assertEqual({canonical: identity}, restored.folder_resume_intents)
        reloaded = ControllerPersist.from_str(restored.to_str())
        self.assertEqual(restored.folder_resume_intents, reloaded.folder_resume_intents)
        self.assertEqual({'["pair-a","file.bin"]': (1, 2)}, reloaded.resume_source_identities)
        self.assertEqual({}, ControllerPersist.from_str('{"downloaded": [], "extracted": []}').folder_resume_intents)

    def test_move_failure_counts_drops_invalid_entries(self):
        restored = ControllerPersist.from_str(
            '{"downloaded": [], "extracted": [], "move_failure_counts": '
            '{"valid": 3, "negative": -1, "too_large": 5, "boolean": true, "text": "4"}}'
        )

        self.assertEqual({"valid": 3}, restored.move_failure_counts)
    def test_from_str(self):
        content = """
        {
            "downloaded": ["one", "two", "th ree", "fo.ur"],
            "extracted": ["fi\\"ve", "si@x", "se\\\\ven", "ei-ght"]
        }
        """
        persist = ControllerPersist.from_str(content)
        golden_downloaded = {"one", "two", "th ree", "fo.ur"}
        golden_extracted = {"fi\"ve", "si@x", "se\\ven", "ei-ght"}
        self.assertEqual(golden_downloaded, persist.downloaded_file_names)
        self.assertEqual(golden_extracted, persist.extracted_file_names)
        self.assertEqual(set(), persist.stopped_file_names)

    def test_to_str(self):
        persist = ControllerPersist()
        persist.downloaded_file_names.add("one")
        persist.downloaded_file_names.add("two")
        persist.downloaded_file_names.add("th ree")
        persist.downloaded_file_names.add("fo.ur")
        persist.extracted_file_names.add("fi\"ve")
        persist.extracted_file_names.add("si@x")
        persist.extracted_file_names.add("se\\ven")
        persist.extracted_file_names.add("ei-ght")
        persist.stopped_file_names.add("stopped-one")
        dct = json.loads(persist.to_str())
        self.assertTrue("downloaded" in dct)
        self.assertEqual({"one", "two", "th ree", "fo.ur"}, set(dct["downloaded"]))
        self.assertTrue("extracted" in dct)
        self.assertEqual({"fi\"ve", "si@x", "se\\ven", "ei-ght"}, set(dct["extracted"]))
        self.assertTrue("stopped" in dct)
        self.assertEqual({"stopped-one"}, set(dct["stopped"]))

    def test_to_and_from_str(self):
        persist = ControllerPersist()
        persist.downloaded_file_names.add("one")
        persist.downloaded_file_names.add("two")
        persist.downloaded_file_names.add("th ree")
        persist.downloaded_file_names.add("fo.ur")
        persist.extracted_file_names.add("fi\"ve")
        persist.extracted_file_names.add("si@x")
        persist.extracted_file_names.add("se\\ven")
        persist.extracted_file_names.add("ei-ght")
        persist.stopped_file_names.add("stopped-one")

        persist_actual = ControllerPersist.from_str(persist.to_str())
        self.assertEqual(
            persist.downloaded_file_names,
            persist_actual.downloaded_file_names
        )
        self.assertEqual(
            persist.extracted_file_names,
            persist_actual.extracted_file_names
        )
        self.assertEqual(
            persist.stopped_file_names,
            persist_actual.stopped_file_names
        )

    def test_to_str_is_stable_while_sets_change(self):
        persist = ControllerPersist()
        persist.downloaded_file_names.update({"one", "two"})
        persist.extracted_file_names.update({"three", "four"})
        persist.stopped_file_names.update({"five"})

        stop = threading.Event()

        def mutate_sets():
            names = ("alpha", "beta", "gamma")
            i = 0
            while not stop.is_set():
                name = names[i % len(names)]
                with persist.state_transaction():
                    persist.downloaded_file_names.add(name)
                    persist.extracted_file_names.add(name)
                    persist.stopped_file_names.add(name)
                    persist.downloaded_file_names.discard(name)
                    persist.extracted_file_names.discard(name)
                    persist.stopped_file_names.discard(name)
                i += 1

        thread = threading.Thread(target=mutate_sets)
        thread.start()
        try:
            for _ in range(250):
                round_tripped = ControllerPersist.from_str(persist.to_str())
                self.assertIsInstance(round_tripped, ControllerPersist)
        finally:
            stop.set()
            thread.join()

    def test_to_str_blocks_mutation_during_collection_snapshot(self):
        iterating = threading.Event()
        continue_iteration = threading.Event()
        mutation_started = threading.Event()
        mutation_finished = threading.Event()

        class PausingSet(set):
            def __iter__(self):
                iterator = super().__iter__()
                yield next(iterator)
                iterating.set()
                if not continue_iteration.wait(2):
                    raise AssertionError("mutation did not run")
                yield from iterator

        persist = ControllerPersist()
        persist.downloaded_file_names = PausingSet({"one", "two"})
        serialization_result = {}

        def serialize():
            serialization_result["content"] = persist.to_str()

        def mutate():
            mutation_started.set()
            with persist.state_transaction():
                persist.downloaded_file_names.add("three")
            mutation_finished.set()

        serialization_thread = threading.Thread(target=serialize)
        serialization_thread.start()
        self.assertTrue(iterating.wait(2))

        mutation_thread = threading.Thread(target=mutate)
        mutation_thread.start()
        self.assertTrue(mutation_started.wait(2))
        self.assertFalse(mutation_finished.wait(0.05))
        continue_iteration.set()

        serialization_thread.join(2)
        mutation_thread.join(2)
        self.assertFalse(serialization_thread.is_alive())
        self.assertFalse(mutation_thread.is_alive())
        self.assertEqual(
            {"one", "two"},
            set(json.loads(serialization_result["content"])["downloaded"]),
        )
        self.assertIn("three", persist.downloaded_file_names)

    def test_to_str_observes_complete_multi_field_mutation(self):
        mutation_halfway = threading.Event()
        continue_mutation = threading.Event()
        serialization_started = threading.Event()
        serialization_finished = threading.Event()
        serialization_result = {}
        persist = ControllerPersist()

        def mutate():
            with persist.state_transaction():
                persist.downloaded_file_names.add("transaction")
                mutation_halfway.set()
                self.assertTrue(continue_mutation.wait(2))
                persist.extracted_file_names.add("transaction")

        def serialize():
            serialization_started.set()
            serialization_result["content"] = persist.to_str()
            serialization_finished.set()

        mutation_thread = threading.Thread(target=mutate)
        mutation_thread.start()
        self.assertTrue(mutation_halfway.wait(2))

        serialization_thread = threading.Thread(target=serialize)
        serialization_thread.start()
        self.assertTrue(serialization_started.wait(2))
        self.assertFalse(serialization_finished.wait(0.05))
        continue_mutation.set()

        mutation_thread.join(2)
        serialization_thread.join(2)
        self.assertFalse(mutation_thread.is_alive())
        self.assertFalse(serialization_thread.is_alive())
        dct = json.loads(serialization_result["content"])
        self.assertIn("transaction", dct["downloaded"])
        self.assertIn("transaction", dct["extracted"])

    def test_canonical_scoped_marker_round_trips_only_exact_encoding(self):
        pair, path = "pair-a", 'folder/aquarium-"雪".mkv'
        canonical = ModelFile.build_file_id(path, pair)
        self.assertEqual((pair, path), canonical_scoped_parts(canonical))
        malformed = (
            json.dumps([pair, path]), json.dumps([pair, path], ensure_ascii=False, separators=(",", ":")),
            persist_key(pair, path), path, "[", '[null,"file"]', '["pair-a",2]', "[" * 10000,
        )
        for marker in malformed:
            with self.subTest(marker=marker[:60]):
                self.assertIsNone(canonical_scoped_parts(marker))
        self.assertEqual({path}, marker_paths_for_pair(
            [canonical, ModelFile.build_file_id(path, "pair-b"), *malformed], pair,
        ))

    def test_exact_persist_marker_lookup_does_not_iterate_the_marker_set(self):
        class NonIterableMarkers(set):
            def __iter__(self):
                raise AssertionError("an exact marker lookup must not scan the set")

        name = "directory/file.bin"
        marker = ModelFile.build_file_id(name, "pair-a")
        markers = NonIterableMarkers({marker})
        self.assertTrue(has_persist_marker(markers, name, "pair-a"))
        self.assertFalse(has_persist_marker(markers, name, "pair-b"))
        self.assertFalse(has_persist_marker(markers, name, None))
        self.assertTrue(has_persist_marker(NonIterableMarkers({name}), name, None))

    def test_persist_key_helpers(self):
        self.assertEqual("plain-name", persist_key(None, "plain-name"))
        self.assertEqual("pair-id{}plain-name".format(KEY_SEP), persist_key("pair-id", "plain-name"))
        self.assertEqual(
            "plain-name",
            strip_persist_key("pair-id{}plain-name".format(KEY_SEP), "pair-id")
        )
        self.assertEqual(
            "plain-name",
            strip_persist_key("pair-id:plain-name", "pair-id")
        )

    def test_canonical_migration_is_two_phase_idempotent_and_covers_all_collections(self):
        legacy_key = "12345678-1234-1234-1234-123456789abc:archive.zip"
        default_pair_id = "default-pair"
        expected_scoped = '["12345678-1234-1234-1234-123456789abc","archive.zip"]'
        expected_default = '["default-pair","plain-name"]'
        persist = ControllerPersist.from_str(json.dumps({
            "downloaded": [legacy_key, "plain-name"],
            "extracted": [legacy_key, "plain-name"],
            "stopped": [legacy_key, "plain-name"],
            "move_failure_counts": {legacy_key: 2, expected_scoped: 4, "plain-name": 1},
            "final_move_succeeded": [legacy_key, "plain-name"],
        }))

        self.assertTrue(persist.canonicalize_file_identities(default_pair_id))
        phase_one = json.loads(persist.to_str())
        self.assertEqual(1, phase_one["marker_identity_migration"])
        self.assertIn(legacy_key, persist.downloaded_file_names)
        self.assertIn(expected_scoped, persist.downloaded_file_names)
        self.assertIn(expected_default, persist.downloaded_file_names)
        self.assertEqual(4, persist.move_failure_counts[expected_scoped])

        restarted = ControllerPersist.from_str(json.dumps(phase_one))
        self.assertTrue(restarted.canonicalize_file_identities(default_pair_id))
        phase_two = json.loads(restarted.to_str())
        self.assertEqual(2, phase_two["marker_identity_migration"])
        for collection in ("downloaded", "extracted", "stopped", "final_move_succeeded"):
            self.assertEqual({expected_scoped, expected_default}, set(phase_two[collection]))
        self.assertEqual({expected_scoped: 4, expected_default: 1}, phase_two["move_failure_counts"])
        self.assertFalse(restarted.canonicalize_file_identities(default_pair_id))

    def test_canonical_migration_drops_ambiguous_bare_history_and_preserves_unknown_scopes(self):
        unknown_pair_id = "unknown-pair"
        scoped_key = "{}{}movie.mkv".format(unknown_pair_id, KEY_SEP)
        persist = ControllerPersist.from_str(json.dumps({
            "downloaded": ["bare.mkv", scoped_key],
            "extracted": ["bare.mkv", scoped_key],
            "stopped": ["bare.mkv", scoped_key],
            "move_failure_counts": {"bare.mkv": 3, scoped_key: 2},
            "final_move_succeeded": ["bare.mkv", scoped_key],
        }))

        self.assertTrue(persist.canonicalize_file_identities())
        self.assertTrue(persist.canonicalize_file_identities())
        expected = '["unknown-pair","movie.mkv"]'
        self.assertEqual({expected}, persist.downloaded_file_names)
        self.assertEqual({expected}, persist.extracted_file_names)
        self.assertEqual({expected}, persist.stopped_file_names)
        self.assertEqual({expected: 2}, persist.move_failure_counts)
        self.assertEqual({expected}, persist.final_move_succeeded_file_names)

    def test_canonical_migration_reloads_three_same_basename_pairs_for_all_collections(self):
        movies_id = "movies"
        tv_id = "tv"
        anime_id = "12345678-1234-1234-1234-123456789abc"
        name = "same.mkv"
        canonical_movies = '["movies","same.mkv"]'
        canonical_tv = '["tv","same.mkv"]'
        canonical_anime = '["12345678-1234-1234-1234-123456789abc","same.mkv"]'
        tv_legacy = "{}{}{}".format(tv_id, KEY_SEP, name)
        anime_legacy = "{}:{}".format(anime_id, name)
        payload = {
            "downloaded": [canonical_movies, tv_legacy, anime_legacy],
            "extracted": [anime_legacy, canonical_movies, tv_legacy],
            "stopped": [tv_legacy, anime_legacy, canonical_movies],
            "move_failure_counts": {canonical_tv: 1, tv_legacy: 4, anime_legacy: 2, canonical_movies: 3},
            "final_move_succeeded": [canonical_movies, tv_legacy, anime_legacy],
        }
        expected_ids = {canonical_movies, canonical_tv, canonical_anime}
        persist = ControllerPersist.from_str(json.dumps(payload))

        self.assertTrue(persist.canonicalize_file_identities())
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "controller.persist"
            persist.to_file(str(path))
            # Re-reading phase one simulates an interrupted startup after the
            # canonical additions, before legacy cleanup.
            reloaded = ControllerPersist.from_file(str(path))
            self.assertTrue(reloaded.canonicalize_file_identities())
            reloaded.to_file(str(path))
            final = ControllerPersist.from_file(str(path))

        self.assertEqual(expected_ids, final.downloaded_file_names)
        self.assertEqual(expected_ids, final.extracted_file_names)
        self.assertEqual(expected_ids, final.stopped_file_names)
        self.assertEqual(expected_ids, final.final_move_succeeded_file_names)
        self.assertEqual({canonical_movies: 3, canonical_tv: 4, canonical_anime: 2}, final.move_failure_counts)

    def test_from_str_preserves_legacy_inputs_until_startup_migration(self):
        legacy_key = "12345678-1234-1234-1234-123456789abc:archive.zip"
        persist = ControllerPersist.from_str(json.dumps({
            "downloaded": [legacy_key, "plain-name"],
            "extracted": [legacy_key],
            "stopped": [legacy_key],
        }))
        self.assertIn(legacy_key, persist.downloaded_file_names)
        self.assertIn("plain-name", persist.downloaded_file_names)

    def test_from_str_rejects_non_integer_marker_migration_phase(self):
        for phase in (True, 1.0, "1"):
            with self.subTest(phase=phase):
                with self.assertRaises(PersistError):
                    ControllerPersist.from_str(json.dumps({
                        "downloaded": [], "extracted": [], "marker_identity_migration": phase,
                    }))

    def test_persist_read_error(self):
        # bad pattern
        content = """
        {
            "downloaded": [bad string],
            "extracted": []
        }
        """
        with self.assertRaises(PersistError):
            ControllerPersist.from_str(content)
        content = """
        {
            "downloaded": [],
            "extracted": [bad string]
        }
        """
        with self.assertRaises(PersistError):
            ControllerPersist.from_str(content)

        # empty json
        content = ""
        with self.assertRaises(PersistError):
            ControllerPersist.from_str(content)

        # missing keys
        content = """
        {
            "downloaded": []
        }
        """
        with self.assertRaises(PersistError):
            ControllerPersist.from_str(content)
        content = """
        {
            "extracted": []
        }
        """
        with self.assertRaises(PersistError):
            ControllerPersist.from_str(content)

        # malformed
        content = "{"
        with self.assertRaises(PersistError):
            ControllerPersist.from_str(content)

    def test_from_str_rejects_malformed_shapes(self):
        with self.assertRaises(PersistError):
            ControllerPersist.from_str("""
            {
                "downloaded": null,
                "extracted": []
            }
            """)

        with self.assertRaises(PersistError):
            ControllerPersist.from_str("[]")

    def test_from_str_rejects_malformed_persisted_name_collections_without_partial_result(self):
        for field_name in ("downloaded", "extracted", "stopped"):
            for malformed_value in ({"not": "an array"}, ["valid-name", 42]):
                with self.subTest(field=field_name, value=malformed_value):
                    payload = {
                        "downloaded": ["downloaded-valid"],
                        "extracted": ["extracted-valid"],
                        "stopped": ["stopped-valid"],
                    }
                    payload[field_name] = malformed_value

                    with self.assertRaises(PersistError):
                        ControllerPersist.from_str(json.dumps(payload))
