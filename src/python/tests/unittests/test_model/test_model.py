# Copyright 2017, Inderpreet Singh, All rights reserved.

import logging
import sys
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, call, patch

from common import BreadcrumbTraceCollector, overrides
from model import ActiveProgressOverlay, Model, ModelFile, IModelListener, ModelError
from controller.active_progress_publication import replacement_status_evidence, status_rows_by_file_id
from controller.transfer_progress_publication import accepted_structural_mirror_identity
from lftp import LftpJobStatus


def test_scoped_updates_only_freeze_trees_for_file_listeners():
    from web.handler.model_api import ScopedModelListener, SummaryModelListener

    model = Model()
    scope = ScopedModelListener("pair")
    summary = SummaryModelListener()
    legacy = MagicMock(spec=IModelListener)

    def root(size):
        folder = ModelFile("folder", True)
        folder.path_pair_id = "pair"
        child = ModelFile("payload", False)
        child.local_size = size
        folder.add_child(child)
        return folder

    with patch.object(model, "_Model__full_effective_file", wraps=model._Model__full_effective_file) as freeze:
        model.add_file(root(1))
        model.update_file(root(2))
        freeze.assert_not_called()
        model.add_listener(scope)
        model.add_listener(summary)
        model.update_file(root(3))
        assert scope.wake_event.is_set() and summary.wake_event.is_set()
        freeze.assert_not_called()
        model.add_listener(legacy)
        current = root(4)
        model.set_version_publication_callback(lambda *_: setattr(current.get_children()[0], "local_size", 88))
        model.update_file(current)
        assert current.get_children()[0].local_size == 88
        model.set_version_publication_callback(None)
        assert freeze.call_count == 2
        old, new = legacy.file_updated.call_args.args
        current.get_children()[0].local_size = 99
        assert [f.get_children()[0].local_size for f in (old, new)] == [3, 4]
        model.remove_listener(legacy)
        model.remove_file(current.file_id)
        model.add_file(root(5))
        assert freeze.call_count == 2


def test_authoritative_replacement_uses_indexed_roots_for_new_and_existing_overlays():
    class ObservedRoots(dict):
        scans = 0

        def __iter__(self):
            self.scans += 1
            return super().__iter__()

        def items(self):
            self.scans += 1
            return super().items()

        def keys(self):
            self.scans += 1
            return super().keys()

    def downloading(pair, local_bytes):
        root = ModelFile("same-name", True)
        root.path_pair_id = pair
        root.state = ModelFile.State.DOWNLOADING
        root.is_stoppable = True
        root.local_size = local_bytes
        root.remote_size = 100
        root.transferred_size = 10
        root.download_progress = 10
        return root

    model = Model()
    target = downloading("pair-a", 5)
    peer = downloading("pair-b", 6)
    model.add_file(target)
    model.add_file(peer)
    model.add_file(ModelFile("unrelated", False))
    roots = ObservedRoots(model._Model__files_by_id)
    model._Model__files_by_id = roots
    identities = {target.file_id: (7, "mirror"), peer.file_id: (8, "mirror")}
    statuses = {
        file_id: SimpleNamespace(
            id=job, type=LftpJobStatus.Type.MIRROR, state=LftpJobStatus.State.RUNNING,
            total_transfer_state=LftpJobStatus.TransferState(20, 100, 20, 4, 5),
        )
        for file_id, (job, _) in identities.items()
    }
    overlay = ActiveProgressOverlay(20, 20, 4, 5)
    assert model.publish_active_lftp_root_counters(
        {peer.file_id: overlay}, {peer.file_id: identities[peer.file_id]}, lambda _: True, lambda _: 1,
    )[1] == "accepted"

    def replace_and_publish():
        # A newly published overlay still needs the old base identity to
        # distinguish a replaced empty root from continuation of a peer.
        model.update_file(downloading("pair-a", 0))
        assert model.publish_active_lftp_root_counters(
            {target.file_id: overlay, peer.file_id: overlay}, identities, lambda _: True, lambda _: 1,
        )[1] == "accepted"

    model.apply_authoritative_root_replacement(replace_and_publish, statuses, lambda _: 1)

    assert model.active_progress_overlay(target.file_id) is None
    assert model.published_file(target.file_id).transferred_size == 10
    assert model.active_progress_overlay(peer.file_id) == overlay
    assert model.published_file(peer.file_id).transferred_size == 20
    assert roots.scans == 0


def test_saved_folder_queue_projects_only_the_exact_pending_publication():
    pending = ModelFile("work", True)
    pending.path_pair_id = "pair-a"
    pending.local_present = True
    pending.local_size = 13
    pending.remote_size = 100
    pending.transferred_size = 13
    pending.download_progress = 13
    peer = ModelFile("work", True)
    peer.path_pair_id = "pair-b"
    peer.local_present = True
    model = Model([pending.file_id])
    listener = MagicMock()
    model.add_listener(listener)
    model.add_file(pending)
    model.add_file(peer)

    pending_view = model.published_file(pending.file_id)
    assert pending_view.state is ModelFile.State.QUEUED
    assert pending_view.transferred_size is None
    assert pending_view.download_progress is None
    assert pending_view.local_size == 13
    assert listener.file_added.call_args_list[0].args[0].state is ModelFile.State.QUEUED
    assert model.get_file(pending.file_id).state is ModelFile.State.DEFAULT
    assert model.published_file(peer.file_id).state is ModelFile.State.DEFAULT
    prior_version = model.scope_version(pending.path_pair_id)
    model.retire_startup_folder_queue(pending.file_id)

    assert model.published_file(pending.file_id).state is ModelFile.State.DEFAULT
    assert model.published_file(pending.file_id).transferred_size == 13
    assert pending_view.state is ModelFile.State.QUEUED
    assert model.scope_version(pending.path_pair_id) == prior_version + 1
    assert model.scope_version(peer.path_pair_id) == 1
    assert listener.file_updated.call_args.args[1].state is ModelFile.State.DEFAULT


def test_saved_folder_projection_ends_on_stop_or_real_transfer_after_queue():
    for stopped in (False, True):
        root = ModelFile("folder", True)
        root.path_pair_id = "pair"
        key = root.file_id
        model = Model([key])
        model.add_file(root)

        provisional = root.detached_snapshot()
        provisional.state = ModelFile.State.QUEUED
        model.update_file(provisional)
        assert model.has_startup_folder_queue(key)
        partial = root.detached_snapshot()
        partial.local_present = True
        partial.local_size = 24
        partial.remote_size = 100
        partial.transferred_size = 0
        model.update_file(partial)
        assert model.published_file(key).state == ModelFile.State.QUEUED
        assert model.published_file(key).transferred_size is None

        current = partial.detached_snapshot()
        if stopped:
            current.explicitly_stopped = True
        else:
            current.state = ModelFile.State.DOWNLOADING
        model.update_file(current)
        assert not model.has_startup_folder_queue(key)
        assert model.published_file(key).state == current.state
        model.update_file(partial)
        assert model.published_file(key).state == ModelFile.State.DEFAULT


def test_native_folder_state_replaces_saved_queue_without_reviving_it():
    pending = ModelFile("work", True)
    model = Model([pending.file_id])
    model.add_file(pending)

    active = pending.detached_snapshot()
    active.state = ModelFile.State.DOWNLOADING
    model.update_file(active)
    assert model.published_file(pending.file_id).state is ModelFile.State.DOWNLOADING
    assert not model.has_startup_folder_queue(pending.file_id)

    model.update_file(pending)
    assert model.published_file(pending.file_id).state is ModelFile.State.DEFAULT


def test_scoped_root_page_totals_follow_model_root_lifecycle():
    model = Model()
    scoped = ModelFile("named", False)
    scoped.path_pair_id = "pair-a"
    model.add_file(scoped)

    def totals(owner):
        return tuple(owner.scoped_root_page(scope, 1, None)[0] for scope in (None, "pair-a"))

    assert totals(model) == (0, 1)
    legacy = ModelFile("legacy", False)
    model.add_file(legacy)
    assert totals(model) == (1, 1)
    model.remove_file(legacy.file_id)
    assert totals(model) == (0, 1)

    # A legacy filename can occupy the same indexed key as a scoped root.
    legacy_alias = ModelFile(scoped.file_id, False)
    model.update_file(legacy_alias)
    assert totals(model) == (1, 0)
    model.update_file(scoped)
    assert totals(model) == (0, 1)

    replacement = Model.compose_candidate(model, {scoped.file_id}, (legacy_alias,), 1)
    assert totals(model) == (0, 1)
    assert totals(replacement) == (1, 0)
    total, rows, successor = replacement.scoped_root_page(None, 1, None)
    assert (total, rows, successor) == (1, [(legacy_alias.file_id, legacy_alias)], False)


class TestStructuralMirrorPublication(unittest.TestCase):
    def fixture(self):
        file = ModelFile("root", True)
        file.state = ModelFile.State.DOWNLOADING
        file.is_stoppable = True
        file.local_size = 500
        file.remote_size = 1024
        file.display_size_total = 1124
        file.display_transferred_size = 500
        file.transferred_size = 400
        file.download_progress = 39
        status = LftpJobStatus(51, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "root", "")
        status.total_transfer_state = LftpJobStatus.TransferState(400, 1024, 39, 8, 80)
        return file, status

    def test_binding_precedes_notification_and_preserves_union(self):
        file, status = self.fixture()
        model = Model()
        identity = accepted_structural_mirror_identity(file, status, publication_current=True)
        observed = []
        with patch.object(model, "_Model__notify_versioned_change", side_effect=lambda *args:
                          observed.append(model.published_file_with_job_identity(file.file_id))):
            model.add_file(file, structural_job_identity=identity)
        self.assertEqual((51, "mirror"), observed[0][1])
        self.assertEqual(1124, observed[0][0].display_size_total)
        self.assertEqual(500, observed[0][0].display_transferred_size)
        self.assertFalse(model.active_progress_overlays_snapshot())

    def test_structural_binding_survives_controller_durable_envelope(self):
        import json
        import os
        import tempfile
        from common.breadcrumb_trace import opaque_trace_correlation
        from controller import Controller, ControllerPersist
        from tests.unittests.test_controller.test_controller import TestController
        file, status = self.fixture()
        with tempfile.TemporaryDirectory() as spool_path:
            trace = BreadcrumbTraceCollector(
                lambda: True, durable_enabled=True, durable_path=spool_path,
                policy={"default": "off", "rules": {"completion.gate": "info"}},
            )
            context = TestController()._make_startup_context(local_path="/local")
            context.breadcrumb_trace = trace
            with patch("controller.controller.create_transfer_backend", return_value=MagicMock()):
                controller = Controller(context, ControllerPersist())
            model = controller._Controller__model
            identity = accepted_structural_mirror_identity(file, status, publication_current=True)
            model.add_file(file, structural_job_identity=identity)
            self.assertTrue(trace.flush_durable(2.0))
            trace.close()
            with open(os.path.join(spool_path, "breadcrumbs.jsonl"), encoding="utf-8") as handle:
                rows = [json.loads(line) for line in handle if line.strip()]
        event = next(row for row in rows if row.get("message") == "model_completion_provenance")
        self.assertEqual("identity_bound", event["details"]["reason"])
        self.assertEqual("completion.gate", event["category"])
        self.assertEqual("completion_gate", event["stage"])
        self.assertEqual("completion:" + opaque_trace_correlation(file.file_id), event["corr_id"])
        self.assertEqual(opaque_trace_correlation("51:mirror"), event["details"]["job_correlation"])
        self.assertNotIn(file.file_id, list(event.values()) + list(event["details"].values()))
        self.assertEqual((51, "mirror"), model.published_file_job_identity(file.file_id))

    def test_published_state_rollback_persists_bounded_snapshot_witness(self):
        import json
        import os
        import tempfile
        from common.breadcrumb_trace import opaque_trace_correlation
        from controller import Controller, ControllerPersist
        from tests.unittests.test_controller.test_controller import TestController

        with tempfile.TemporaryDirectory() as spool_path:
            trace = BreadcrumbTraceCollector(
                lambda: True, durable_enabled=True, durable_path=spool_path,
                policy={"default": "off", "rules": {"completion.gate": "info"}},
            )
            context = TestController()._make_startup_context(local_path="/local")
            context.breadcrumb_trace = trace
            with patch("controller.controller.create_transfer_backend", return_value=MagicMock()):
                controller = Controller(context, ControllerPersist())
            model = controller._Controller__model

            root = ModelFile("witness-root", True)
            root.state = ModelFile.State.DOWNLOADING
            root.local_size = 40
            root.download_progress = 4
            root.display_transferred_size = 40
            root.display_size_total = 100
            model.add_file(root)
            old_published = model.published_file(root.file_id)
            self.assertEqual(ModelFile.State.DOWNLOADING, old_published.state)

            model.get_file(root.file_id).state = ModelFile.State.DEFAULT
            raw_default = ModelFile("witness-root", True)
            raw_default.state = ModelFile.State.DEFAULT
            raw_default.local_size = 45
            raw_default.download_progress = 5
            raw_default.display_transferred_size = 45
            raw_default.display_size_total = 100
            model.update_file(raw_default)
            self.assertEqual(ModelFile.State.DEFAULT, raw_default.state)
            self.assertEqual(ModelFile.State.DEFAULT, model.published_file(root.file_id).state)
            model.update_file(raw_default)

            cleared_root = ModelFile("cleared-root", True)
            cleared_root.state = ModelFile.State.DOWNLOADING
            cleared_root.is_stoppable = True
            model.add_file(cleared_root)
            model.publish_active_lftp_root_counters(
                {cleared_root.file_id: ActiveProgressOverlay(20, 20, None, None)},
                {cleared_root.file_id: (51, "mirror")}, lambda _file_id: True,
            )
            model.get_file(cleared_root.file_id).state = ModelFile.State.DEFAULT
            self.assertEqual(ModelFile.State.DOWNLOADING, model.published_file(cleared_root.file_id).state)
            self.assertTrue(model.clear_active_progress_overlay_if_job_identity_matches(
                cleared_root.file_id, (51, "mirror"),
            ))
            self.assertEqual(ModelFile.State.DEFAULT, model.published_file(cleared_root.file_id).state)

            complete = ModelFile("complete-root", True)
            complete.state = ModelFile.State.DOWNLOADING
            model.add_file(complete)
            downloaded = ModelFile("complete-root", True)
            downloaded.state = ModelFile.State.DOWNLOADED
            model.update_file(downloaded)

            stopped = ModelFile("stopped-root", True)
            stopped.state = ModelFile.State.DOWNLOADING
            model.add_file(stopped)
            stop_transition = ModelFile("stopped-root", True)
            stop_transition.state = ModelFile.State.DEFAULT
            stop_transition.explicitly_stopped = True
            model.update_file(stop_transition)

            flushed = trace.flush_durable(2.0)
            close_summary = trace.close()
            with open(os.path.join(spool_path, "breadcrumbs.jsonl"), encoding="utf-8") as handle:
                rows = [json.loads(line) for line in handle if line.strip()]
            retained_path = os.environ.get("SEEDSYNC_MODEL_COMPLETION_FINALIZED_ROWS_PATH")
            if retained_path:
                with open(retained_path, "w", encoding="utf-8") as handle:
                    for row in rows:
                        handle.write(json.dumps(row, separators=(",", ":")) + "\n")
            self.assertTrue(flushed, close_summary)

        events = [row for row in rows if row.get("details", {}).get("reason") == "published_state_rollback"]
        self.assertEqual(3, len(events), rows)
        event = next(row for row in events if row["details"]["publication_snapshot"]["caller"] ==
                     "update_file_candidate" and row["details"]["root_correlation"] ==
                     opaque_trace_correlation(root.file_id))
        self.assertEqual("completion.gate", event["category"])
        self.assertEqual("completion_gate", event["stage"])
        snapshot = event["details"]["publication_snapshot"]
        self.assertEqual({
            "schema", "caller", "basis", "raw_state", "before_state", "after_state",
            "before_download_progress", "after_download_progress",
            "before_display_transferred_size", "after_display_transferred_size",
            "before_display_size_total", "after_display_size_total", "before_local_size",
            "after_local_size", "before_coverage", "after_coverage", "explicit_stop",
            "overlay_present",
        }, set(snapshot))
        self.assertEqual("model_published_snapshot_transition.v1", snapshot["schema"])
        self.assertEqual("base", snapshot["basis"])
        self.assertEqual("default", snapshot["raw_state"])
        self.assertEqual("downloading", snapshot["before_state"])
        self.assertEqual("default", snapshot["after_state"])
        self.assertEqual(40, snapshot["before_local_size"])
        self.assertEqual(45, snapshot["after_local_size"])
        self.assertFalse(snapshot["overlay_present"])
        cleared_event = next(row for row in events if row["details"]["root_correlation"] ==
                             opaque_trace_correlation(cleared_root.file_id))
        self.assertEqual("clear_active_progress_overlay_if_job_identity_matches",
                         cleared_event["details"]["publication_snapshot"]["caller"])
        self.assertEqual("base", cleared_event["details"]["publication_snapshot"]["basis"])
        self.assertFalse(cleared_event["details"]["publication_snapshot"]["overlay_present"])
        stopped_event = next(row for row in events if row["details"]["root_correlation"] ==
                             opaque_trace_correlation(ModelFile.build_file_id("stopped-root", None)))
        self.assertTrue(stopped_event["details"]["publication_snapshot"]["explicit_stop"])
        self.assertNotIn("witness-root", json.dumps(event, sort_keys=True))

    def test_published_state_rollback_diagnostics_fail_closed_without_changing_publication(self):
        def raising_gate(_level):
            raise RuntimeError("disabled diagnostic gate")

        for gate, recorder in (
                (lambda _level: False, MagicMock()),
                (raising_gate, MagicMock()),
                (lambda _level: True,
                 lambda *_args: (_ for _ in ()).throw(RuntimeError("diagnostic sink failure")))):
            with self.subTest(gate=gate):
                model = Model()
                model.set_completion_provenance_diagnostics(gate, recorder)
                active = ModelFile("failure-isolation", False)
                active.state = ModelFile.State.DOWNLOADING
                model.add_file(active)
                default = ModelFile("failure-isolation", False)
                default.state = ModelFile.State.DEFAULT
                model.update_file(default)
                self.assertEqual(ModelFile.State.DEFAULT,
                                 model.published_file(ModelFile.build_file_id("failure-isolation", None)).state)

    def test_update_file_route_context_is_limited_to_target_during_bulk_overlay_clear(self):
        model = Model()
        events = []
        model.set_completion_provenance_diagnostics(lambda _level: True, lambda *args: events.append(args))
        roots = []
        for name in ("target-root", "unrelated-root"):
            root = ModelFile(name, True)
            root.state = ModelFile.State.DOWNLOADING
            root.is_stoppable = True
            root.local_size = 20
            model.add_file(root)
            roots.append(root)
        accepted_ids, admission_reason = model.publish_active_lftp_root_counters(
            {root.file_id: ActiveProgressOverlay(20, 20, None, None) for root in roots},
            {root.file_id: (51, "mirror") for root in roots},
            lambda _file_id: True,
        )
        self.assertEqual({root.file_id for root in roots}, accepted_ids)
        self.assertEqual("accepted", admission_reason)
        for root in roots:
            self.assertEqual(ModelFile.State.DOWNLOADING, model.published_file(root.file_id).state)
        for root in roots:
            model.get_file(root.file_id).state = ModelFile.State.DEFAULT
        context = {
            "schema": "model_route_floor_context.v1",
            "route": "full_diff",
            "pending": True,
            "floor_present": True,
            "floor_identity_match": True,
            "publication_present": True,
            "publication_identity_match": True,
            "floor_disposition": "applied",
        }
        replacement = ModelFile("target-root", True)
        replacement.state = ModelFile.State.DEFAULT
        model.update_file(replacement, publication_context=context)

        rollbacks = [event for event in events if event[1] == "published_state_rollback"]
        target = next(event for event in rollbacks if event[0] == roots[0].file_id)
        unrelated = next(event for event in rollbacks if event[0] == roots[1].file_id)
        self.assertEqual(6, len(target))
        self.assertEqual(context, target[5]["publication_context"])
        self.assertNotIn("publication_context", unrelated[5])
        self.assertEqual(ModelFile.State.DEFAULT, model.published_file(roots[0].file_id).state)
        self.assertEqual(ModelFile.State.DEFAULT, model.published_file(roots[1].file_id).state)

    def test_published_state_rollback_witness_is_limited_to_root_publications(self):
        model = Model()
        events = []
        model.set_completion_provenance_diagnostics(lambda _level: True, lambda *args: events.append(args))
        parent = ModelFile("parent", True)
        child = ModelFile("child", False)
        child.state = ModelFile.State.DOWNLOADING
        parent.add_child(child)
        model.add_file(child)
        replacement_parent = ModelFile("parent", True)
        default = ModelFile("child", False)
        replacement_parent.add_child(default)
        default.state = ModelFile.State.DEFAULT
        model.update_file(default)
        self.assertEqual(ModelFile.State.DEFAULT, model.published_file(default.file_id).state)
        self.assertNotIn("published_state_rollback", [event[1] for event in events])

    def test_fresh_unique_and_lifecycle_opposites_decline_binding(self):
        for healthy, fresh, source, duplicate in ((False, True, "fresh_healthy", False),
                                                 (True, False, "cached", False),
                                                 (True, True, "fresh_healthy", True)):
            file, status = self.fixture()
            accepted = replacement_status_evidence(
                status_rows_by_file_id([status, status] if duplicate else [status]), [status],
                fresh_healthy=healthy and fresh and source == "fresh_healthy",
            )
            self.assertIsNone(accepted_structural_mirror_identity(
                file, accepted.get(file.file_id), publication_current=True))
        for mutation in ("epoch", "stop", "queued", "reset", "name", "type", "missing_size"):
            with self.subTest(mutation=mutation):
                file, status = self.fixture()
                if mutation == "stop": file.explicitly_stopped = True
                if mutation == "reset":
                    status.total_transfer_state = LftpJobStatus.TransferState(0, 1024, 0, 8, 80)
                if mutation == "missing_size":
                    status.total_transfer_state = SimpleNamespace(percent_local=39)
                if mutation in ("name", "type", "queued"):
                    status = LftpJobStatus(
                        51, LftpJobStatus.Type.PGET if mutation == "type" else LftpJobStatus.Type.MIRROR,
                        LftpJobStatus.State.QUEUED if mutation == "queued" else LftpJobStatus.State.RUNNING,
                        "other" if mutation == "name" else "root", "",
                    )
                    if mutation != "queued":
                        status.total_transfer_state = LftpJobStatus.TransferState(400, 1024, 39, 8, 80)
                self.assertIsNone(accepted_structural_mirror_identity(
                    file, status, publication_current=mutation != "epoch"))

    def test_changed_unbound_publication_and_new_owner_replace_identity(self):
        file, status = self.fixture()
        model = Model()
        events = []
        model.set_completion_provenance_diagnostics(lambda level: True,
                                                   lambda *args: events.append(args))
        model.add_file(file, structural_job_identity=(51, "mirror"))
        changed, _ = self.fixture()
        changed.transferred_size = 500
        model.update_file(changed, structural_job_identity=(52, "mirror"))
        self.assertEqual((52, "mirror"), model.published_file_with_job_identity(file.file_id)[1])
        changed, _ = self.fixture()
        changed.explicitly_stopped = True
        model.update_file(changed)
        self.assertIsNone(model.published_file_with_job_identity(file.file_id)[1])
        self.assertIn("identity_bound", [event[1] for event in events])
        self.assertIn("changed_unbound_publication", [event[1] for event in events])


class DummyModelListener(IModelListener):
    @overrides(IModelListener)
    def file_added(self, file: ModelFile):
        pass

    @overrides(IModelListener)
    def file_removed(self, file: ModelFile):
        pass

    @overrides(IModelListener)
    def file_updated(self, old_file: ModelFile, new_file: ModelFile):
        pass


class TestLftpModel(unittest.TestCase):
    def test_authoritative_replacement_retains_only_same_live_provenance(self):
        file = ModelFile("active", False)
        file.state = ModelFile.State.DOWNLOADING
        file.is_stoppable = True
        self.model.add_file(file)
        identity = (7, "pget")
        self.model.publish_active_lftp_root_counters(
            {file.file_id: ActiveProgressOverlay(93, 29900000, None, None)},
            {file.file_id: identity}, lambda _: True, lambda _: 3,
        )
        stale = ModelFile("active", False)
        stale.state = ModelFile.State.DOWNLOADING
        stale.is_stoppable = True
        stale.download_progress = 48
        stale.transferred_size = 15600000
        running = SimpleNamespace(
            id=7, type=SimpleNamespace(value="pget"),
            state=SimpleNamespace(name="RUNNING"),
            total_transfer_state=SimpleNamespace(size_local=15600000, percent_local=48),
        )
        self.model.apply_authoritative_root_replacement(
            lambda: self.model.update_file(stale), {file.file_id: running}, lambda _: 3,
        )
        published = self.model.published_file(file.file_id)
        self.assertEqual((93, 29900000), (published.download_progress, published.transferred_size))

        queued = SimpleNamespace(
            id=7, type=SimpleNamespace(value="pget"),
            state=SimpleNamespace(name="QUEUED"),
            total_transfer_state=SimpleNamespace(size_local=0, percent_local=0),
        )
        self.model.apply_authoritative_root_replacement(
            lambda: self.model.update_file(stale), {file.file_id: queued}, lambda _: 3,
        )
        published = self.model.published_file(file.file_id)
        self.assertEqual((48, 15600000), (published.download_progress, published.transferred_size))

    def test_authoritative_replacement_retires_projection_for_terminal_candidate(self):
        file = ModelFile("active", False)
        file.state = ModelFile.State.DOWNLOADING
        file.is_stoppable = True
        self.model.add_file(file)
        self.model.publish_active_lftp_root_counters(
            {file.file_id: ActiveProgressOverlay(93, 93, None, None)},
            {file.file_id: (7, "pget")}, lambda _: True, lambda _: 3,
        )
        terminal = ModelFile("active", False)
        terminal.state = ModelFile.State.DOWNLOADED
        terminal.download_progress = 100
        terminal.transferred_size = 100
        running = SimpleNamespace(
            id=7, type=SimpleNamespace(value="pget"),
            state=SimpleNamespace(name="RUNNING"),
            total_transfer_state=SimpleNamespace(size_local=93, percent_local=93),
        )
        self.model.apply_authoritative_root_replacement(
            lambda: self.model.update_file(terminal), {file.file_id: running}, lambda _: 3,
        )
        self.assertIsNone(self.model.active_progress_overlay(file.file_id))
        published = self.model.published_file(file.file_id)
        self.assertEqual((100, 100), (published.download_progress, published.transferred_size))

    def test_authoritative_replacement_carries_exact_pending_mirror_counters(self):
        for case in ("pending", "new_epoch", "different_job", "stopped", "replaced"):
            with self.subTest(case=case):
                model = Model()
                root = ModelFile("complete-stage", True)
                root.path_pair_id = "retiring-pair"
                root.state = ModelFile.State.DOWNLOADING
                root.is_stoppable = True
                root.remote_size = 100
                root.transferred_size = root.download_progress = 28
                model.add_file(root)
                identity = (7, "mirror")
                peer = ModelFile("still-active", True)
                peer.path_pair_id = "peer-pair"
                peer.state = ModelFile.State.DOWNLOADING
                peer.is_stoppable = True
                peer.remote_size = 100
                peer.transferred_size = peer.download_progress = 43
                model.add_file(peer)
                model.publish_active_lftp_root_counters(
                    {root.file_id: ActiveProgressOverlay(100, 100, 12, 4),
                     peer.file_id: ActiveProgressOverlay(47, 47, 12, 4)},
                    {root.file_id: identity, peer.file_id: (8, "mirror")}, lambda _: True, lambda _: 3,
                )
                peer_status = SimpleNamespace(
                    id=8, type=SimpleNamespace(value="mirror"), state=SimpleNamespace(name="RUNNING"),
                    total_transfer_state=SimpleNamespace(size_local=47, percent_local=47),
                )
                epoch = 4 if case == "new_epoch" else 3
                receipt = (6, "mirror") if case == "different_job" else identity

                def replace_root_or_peer():
                    if case == "replaced":
                        replacement = ModelFile(root.name, True)
                        replacement.path_pair_id = root.path_pair_id
                        replacement.remote_size = 100
                        replacement.transferred_size = replacement.download_progress = 4
                        model.update_file(replacement)
                    else:
                        if case == "stopped":
                            root.explicitly_stopped = True
                        model.update_file(peer)

                model.apply_authoritative_root_replacement(
                    replace_root_or_peer, {peer.file_id: peer_status},
                    lambda file_id: epoch if file_id == root.file_id else 3,
                    pending_completion_matches=lambda file_id, job: file_id == root.file_id and job == receipt,
                )

                self.assertIsNone(model.active_progress_overlay(root.file_id))
                published = model.published_file(root.file_id)
                expected = {"pending": 100, "replaced": 4}.get(case, 28)
                self.assertEqual((expected, expected), (published.download_progress, published.transferred_size))
                self.assertEqual((None, None), (published.downloading_speed, published.eta))
                self.assertEqual(47, model.published_file(peer.file_id).transferred_size)

    def test_authoritative_replacement_retires_projection_for_invalid_active_candidate(self):
        for label, mutate in (
                ("not-stoppable", lambda candidate: setattr(candidate, "is_stoppable", False)),
                ("zero-counters", lambda candidate: (
                    setattr(candidate, "local_size", 0),
                    setattr(candidate, "transferred_size", 0),
                    setattr(candidate, "download_progress", 0),
                )),
                ("display-union", lambda candidate: setattr(candidate, "display_transferred_size", 1)),
                ("complete", lambda candidate: setattr(candidate, "complete_local_coverage", True)),
        ):
            with self.subTest(label=label):
                model = Model()
                active = ModelFile("active", False)
                active.remote_size = 100
                active.local_size = 40
                active.transferred_size = 40
                active.download_progress = 40
                active.state = ModelFile.State.DOWNLOADING
                active.is_stoppable = True
                model.add_file(active)
                model.publish_active_lftp_root_counters(
                    {active.file_id: ActiveProgressOverlay(60, 60, None, None)},
                    {active.file_id: (7, "pget")}, lambda _: True,
                )
                candidate = ModelFile("active", False)
                candidate.remote_size = 100
                candidate.local_size = 40
                candidate.transferred_size = 40
                candidate.download_progress = 40
                candidate.state = ModelFile.State.DOWNLOADING
                candidate.is_stoppable = True
                mutate(candidate)
                running = SimpleNamespace(
                    id=7, type=SimpleNamespace(value="pget"),
                    state=SimpleNamespace(name="RUNNING"),
                    total_transfer_state=SimpleNamespace(size_local=40, percent_local=40),
                )

                model.apply_authoritative_root_replacement(
                    lambda: model.update_file(candidate),
                    {active.file_id: running}, lambda _: 0,
                )

                self.assertIsNone(model.active_progress_overlay(active.file_id))

    def test_authoritative_replacement_preserves_untouched_overlay_without_base_counters(self):
        for label, set_counters in (
                ("unset", False), ("zero", True),
        ):
            with self.subTest(label=label):
                model = Model()
                active = ModelFile("active", False)
                active.state = ModelFile.State.DOWNLOADING
                active.is_stoppable = True
                if set_counters:
                    active.local_size = 0
                    active.transferred_size = 0
                    active.download_progress = 0
                model.add_file(active)
                unrelated = ModelFile("unrelated", False)
                model.add_file(unrelated)
                overlay = ActiveProgressOverlay(60, 60, None, None)
                identity = (7, "pget")
                model.publish_active_lftp_root_counters(
                    {active.file_id: overlay},
                    {active.file_id: identity}, lambda _: True,
                )
                replacement = ModelFile("unrelated", False)
                running = SimpleNamespace(
                    id=7, type=SimpleNamespace(value="pget"),
                    state=SimpleNamespace(name="RUNNING"),
                    total_transfer_state=SimpleNamespace(size_local=60, percent_local=60),
                )

                model.apply_authoritative_root_replacement(
                    lambda: model.update_file(replacement),
                    {active.file_id: running}, lambda _: 0,
                )

                self.assertEqual(overlay, model.active_progress_overlay(active.file_id))

    def test_authoritative_replacement_publishes_physical_base_fallback_once(self):
        active = ModelFile("active", False)
        active.local_size = 64
        active.transferred_size = 32
        active.state = ModelFile.State.DOWNLOADING
        active.is_stoppable = True
        self.model.add_file(active)
        identity = (7, "pget")
        self.model.publish_active_lftp_root_counters(
            {active.file_id: ActiveProgressOverlay(60, 48, 12, 6)},
            {active.file_id: identity}, lambda _: True,
        )
        listener = MagicMock()
        self.model.add_listener(listener)

        candidate = ModelFile("active", False)
        candidate.local_size = 64
        candidate.transferred_size = None
        candidate.state = ModelFile.State.DOWNLOADING
        candidate.is_stoppable = True

        self.model.apply_authoritative_root_replacement(
            lambda: self.model.update_file(candidate), {}, lambda _: 0,
        )

        self.assertEqual(32, self.model.get_file(active.file_id).transferred_size)
        published = self.model.published_file(active.file_id)
        self.assertIsNotNone(published)
        self.assertEqual(32, published.transferred_size)
        self.assertEqual(1, listener.file_updated.call_count)
        _old_published, new_published = listener.file_updated.call_args.args
        self.assertEqual(32, new_published.transferred_size)
        self.assertEqual(1, listener.model_version_changed.call_count)
        self.assertEqual(1, listener.model_version_published.call_count)

    def test_nested_authoritative_replacement_restores_scope_after_mutation_and_failure(self):
        def root(pair, transferred):
            file = ModelFile("same-name", False)
            file.path_pair_id = pair
            file.local_size = 100
            file.transferred_size = transferred
            file.state = ModelFile.State.DOWNLOADING
            file.is_stoppable = True
            return file

        model = self.model
        outer, inner = root("pair-a", 32), root("pair-b", 64)
        model.add_file(outer)
        model.add_file(inner)
        overlay = ActiveProgressOverlay(70, 70, 12, 6)
        overlays = {file.file_id: overlay for file in (outer, inner)}
        jobs = {outer.file_id: (7, "pget"), inner.file_id: (8, "pget")}
        model.publish_active_lftp_root_counters(overlays, jobs, lambda _: True)
        inner_status = LftpJobStatus(8, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, inner.name, "")
        inner_status.path_pair_id = inner.path_pair_id
        inner_status.total_transfer_state = LftpJobStatus.TransferState(70, 100, 70, 12, 6)

        rendered = Model()
        addition = ModelFile("addition", True)
        addition.path_pair_id = outer.path_pair_id
        addition.local_present = True
        rendered.add_file(addition)
        rendered.set_tree_file_count(1)
        selected = frozenset({addition.file_id})
        prepared = model.prepare_owner_additions(rendered, selected, 0)
        self.assertIsNotNone(prepared)

        states = []
        listener = MagicMock()
        listener.model_version_published.side_effect = lambda _s, _v, pair, file_id: states.append(
            (pair, model.published_file(file_id).transferred_size),
        )
        model.add_listener(listener)

        def fail_inner():
            self.assertIsNone(model.prepare_owner_additions(rendered, selected, 0))
            model.update_file(root(inner.path_pair_id, None))
            raise RuntimeError("inner listener failed")

        def fail_outer():
            with self.assertRaisesRegex(RuntimeError, "inner listener failed"):
                model.apply_authoritative_root_replacement(fail_inner, {}, lambda _: 0)
            self.assertIsNone(model.prepare_owner_additions(rendered, selected, 0))
            self.assertEqual(70, model.published_file(outer.file_id).transferred_size)
            model.update_file(root(outer.path_pair_id, None))
            raise RuntimeError("outer listener failed")

        with self.assertRaisesRegex(RuntimeError, "outer listener failed"):
            model.apply_authoritative_root_replacement(fail_outer, {inner.file_id: inner_status}, lambda _: 0)

        self.assertEqual([("pair-b", 64), ("pair-a", 32)], states)
        self.assertFalse(model.owner_additions_current(prepared))
        self.assertIsNotNone(model.prepare_owner_additions(rendered, selected, 0))
        self.assertIsNone(model.active_progress_overlay(outer.file_id))
        self.assertIsNone(model.active_progress_overlay(inner.file_id))
        model.update_file(root(outer.path_pair_id, None))
        self.assertEqual(("pair-a", None), states[-1])

    def test_published_move_pending_survives_until_the_replacement_clears_it(self):
        root = ModelFile("folder", True)
        root.path_pair_id = "selected"
        peer = ModelFile(root.name, True)
        peer.path_pair_id = "peer"
        self.model.add_file(root)
        self.model.add_file(peer)
        listener = MagicMock(spec=IModelListener)
        self.model.add_listener(listener)

        moving = root.detached_snapshot()
        moving.state = ModelFile.State.DOWNLOADED
        moving.complete_local_coverage = True
        moving.final_move_pending = True
        self.model.update_file(moving)

        published = self.model.published_file(root.file_id)
        self.assertTrue(published.final_move_pending)
        self.assertTrue(published.complete_local_coverage)
        self.assertFalse(published.final_move_succeeded)
        self.assertTrue(listener.file_updated.call_args.args[1].final_move_pending)
        self.assertFalse(self.model.published_file(peer.file_id).final_move_pending)

        complete = moving.detached_snapshot()
        complete.final_move_pending = False
        complete.final_move_succeeded = True
        self.model.update_file(complete)

        self.assertTrue(published.final_move_pending)
        self.assertFalse(self.model.published_file(root.file_id).final_move_pending)
        self.assertTrue(self.model.published_file(root.file_id).final_move_succeeded)
        self.assertFalse(listener.file_updated.call_args.args[1].final_move_pending)

    def test_published_file_and_job_identity_are_read_as_one_snapshot(self):
        file = ModelFile("active", False)
        file.state = ModelFile.State.DOWNLOADING
        file.is_stoppable = True
        self.model.add_file(file)
        identity = (7, "pget")
        self.model.publish_active_lftp_root_counters(
            {file.file_id: ActiveProgressOverlay(100, 1000, None, None)},
            {file.file_id: identity}, lambda _: True,
        )

        published, published_identity = self.model.published_file_with_job_identity(file.file_id)

        self.assertIs(published, self.model.published_file(file.file_id))
        self.assertEqual(identity, published_identity)
        self.assertFalse(
            self.model.clear_published_file_job_identity_if_matches(file.file_id, (6, "pget")),
        )
        self.assertEqual(identity, self.model.published_file_job_identity(file.file_id))
        self.assertTrue(
            self.model.clear_published_file_job_identity_if_matches(file.file_id, identity),
        )
        self.assertIsNotNone(self.model.published_file(file.file_id))
        self.assertIsNone(self.model.published_file_job_identity(file.file_id))

    def test_published_root_snapshot_keeps_effective_overlay_across_replacement(self):
        file = ModelFile("active", False)
        file.state = ModelFile.State.DOWNLOADING
        file.is_stoppable = True
        self.model.add_file(file)
        self.assertEqual(
            ({file.file_id}, "accepted"),
            self.model.publish_active_lftp_root_counters(
                {file.file_id: ActiveProgressOverlay(53, 530, 12, 3)},
                {file.file_id: (1, "get")}, lambda _: True,
            ),
        )
        replacement = ModelFile("active", False)
        replacement.state = ModelFile.State.DOWNLOADING
        replacement.is_stoppable = True
        replacement.download_progress = 1
        replacement.transferred_size = 10
        self.model.apply_with_active_progress_retained(
            lambda: self.model.update_file(replacement)
        )

        published = self.model.published_file(file.file_id)

        self.assertIsNotNone(published)
        assert published is not None
        self.assertEqual(53, published.download_progress)
        self.assertEqual(530, published.transferred_size)
        self.assertEqual(12, published.downloading_speed)
        self.assertEqual(3, published.eta)
        self.assertIsNot(published, replacement)

    def test_retired_equal_root_refreshes_base_without_unrelated_notification(self):
        active = ModelFile("active", False)
        active.state = ModelFile.State.DOWNLOADING
        active.is_stoppable = True
        active.download_progress = 10
        active.transferred_size = 10
        other = ModelFile("other", False)
        other.state = ModelFile.State.DOWNLOADING
        other.is_stoppable = True
        other.download_progress = 25
        other.transferred_size = 25
        self.model.add_file(active)
        self.model.add_file(other)
        overlays = {
            active.file_id: ActiveProgressOverlay(60, 60, 12, 6),
            other.file_id: ActiveProgressOverlay(25, 25, 7, 9),
        }
        identities = {
            active.file_id: (7, "pget"),
            other.file_id: (8, "pget"),
        }
        self.assertEqual(
            ({active.file_id, other.file_id}, "accepted"),
            self.model.publish_active_lftp_root_counters(
                overlays, identities, lambda _: True,
            ),
        )
        listener = MagicMock()
        self.model.add_listener(listener)

        # The equal root models the active-delta replacement that carries a
        # changed job identity or explicit zero but no topology difference.
        self.model.apply_with_active_progress_retained(
            lambda: None, retire_file_ids={active.file_id},
        )

        published = self.model.published_file(active.file_id)
        self.assertIsNotNone(published)
        assert published is not None
        self.assertEqual((10, 10), (published.transferred_size, published.download_progress))
        self.assertIsNone(self.model.active_progress_overlay(active.file_id))
        self.assertEqual(overlays[other.file_id], self.model.active_progress_overlay(other.file_id))
        self.assertEqual(
            (25, 25),
            (
                self.model.published_file(other.file_id).transferred_size,
                self.model.published_file(other.file_id).download_progress,
            ),
        )
        self.assertEqual(1, listener.model_version_changed.call_count)
        self.assertEqual(active.file_id, listener.model_version_changed.call_args.args[2])
        self.assertEqual(1, listener.model_version_published.call_count)
        self.assertEqual(active.file_id, listener.model_version_published.call_args.args[3])
        listener.file_updated.assert_not_called()

    def test_lftp_root_counter_publish_rejects_stale_lifecycle_and_clears_projection(self):
        file = ModelFile("active", False)
        file.state = ModelFile.State.DOWNLOADING
        file.is_stoppable = True
        self.model.add_file(file)
        overlay = ActiveProgressOverlay(25, 25, 10, 8)
        changed, outcome = self.model.publish_active_lftp_root_counters(
            {file.file_id: overlay}, {file.file_id: (1, "get")}, lambda _: True,
        )
        self.assertEqual(({file.file_id}, "accepted"), (changed, outcome))
        changed, outcome = self.model.publish_active_lftp_root_counters(
            {file.file_id: overlay}, {file.file_id: (1, "get")}, lambda _: False,
        )
        self.assertEqual((set(), "lifecycle_epoch"), (changed, outcome))
        self.assertIsNone(self.model.active_progress_overlay(file.file_id))

    def test_lftp_root_counter_publish_floors_stale_positive_same_job_counters(self):
        file = ModelFile("active", False)
        file.state = ModelFile.State.DOWNLOADING
        file.is_stoppable = True
        self.model.add_file(file)
        identity = {file.file_id: (7, "pget")}

        first = ActiveProgressOverlay(51, 17153537, 120, 6)
        stale = ActiveProgressOverlay(49, 16467263, 80, 9)
        latest = ActiveProgressOverlay(54, 18127086, 140, 3)
        self.assertEqual(
            ({file.file_id}, "accepted"),
            self.model.publish_active_lftp_root_counters(
                {file.file_id: first}, identity, lambda _: True,
            ),
        )
        self.assertEqual(first, self.model.active_progress_overlay(file.file_id))

        self.assertEqual(
            ({file.file_id}, "accepted"),
            self.model.publish_active_lftp_root_counters(
                {file.file_id: stale}, identity, lambda _: True,
            ),
        )
        self.assertEqual(
            ActiveProgressOverlay(51, 17153537, 80, 9),
            self.model.active_progress_overlay(file.file_id),
        )

        bytes_advance = ActiveProgressOverlay(49, 17500000, 95, 7)
        self.assertEqual(
            ({file.file_id}, "accepted"),
            self.model.publish_active_lftp_root_counters(
                {file.file_id: bytes_advance}, identity, lambda _: True,
            ),
        )
        self.assertEqual(
            ActiveProgressOverlay(51, 17500000, 95, 7),
            self.model.active_progress_overlay(file.file_id),
        )

        self.assertEqual(
            ({file.file_id}, "accepted"),
            self.model.publish_active_lftp_root_counters(
                {file.file_id: latest}, identity, lambda _: True,
            ),
        )
        self.assertEqual(latest, self.model.active_progress_overlay(file.file_id))

        reset = ActiveProgressOverlay(0, 0, 0, 0)
        self.assertEqual(
            ({file.file_id}, "accepted"),
            self.model.publish_active_lftp_root_counters(
                {file.file_id: reset}, identity, lambda _: True,
            ),
        )
        self.assertEqual(reset, self.model.active_progress_overlay(file.file_id))

    def test_lftp_root_counter_publish_preserves_lifecycle_state_and_rejects_display_union(self):
        file = ModelFile("active", False)
        file.state = ModelFile.State.DOWNLOADING
        file.is_stoppable = True
        self.model.add_file(file)
        changed, outcome = self.model.publish_active_lftp_root_counters(
            {file.file_id: ActiveProgressOverlay(25, 25, 10, 8)},
            {file.file_id: (1, "get")}, lambda _: True,
        )
        self.assertEqual(({file.file_id}, "accepted"), (changed, outcome))
        self.assertEqual(ModelFile.State.DOWNLOADING, self.model.get_file(file.file_id).state)
        file.display_size_total = 100
        changed, outcome = self.model.publish_active_lftp_root_counters(
            {file.file_id: ActiveProgressOverlay(26, 26, 10, 8)},
            {file.file_id: (1, "get")}, lambda _: True,
        )
        self.assertEqual((set(), "root_authority"), (changed, outcome))
        self.assertIsNone(self.model.active_progress_overlay(file.file_id))

    def test_lftp_root_counter_publish_rejects_late_old_job_after_new_job(self):
        file = ModelFile("active", False)
        file.state = ModelFile.State.DOWNLOADING
        file.is_stoppable = True
        self.model.add_file(file)
        first = ActiveProgressOverlay(25, 25, 10, 8)
        second = ActiveProgressOverlay(50, 50, 11, 7)
        self.assertEqual(( {file.file_id}, "accepted"), self.model.publish_active_lftp_root_counters(
            {file.file_id: first}, {file.file_id: (1, "get")}, lambda _: True,
        ))
        self.model.clear_active_progress_overlays()
        self.assertEqual(({file.file_id}, "accepted"), self.model.publish_active_lftp_root_counters(
            {file.file_id: second}, {file.file_id: (2, "get")}, lambda _: True,
        ))
        self.assertEqual((set(), "job_identity"), self.model.publish_active_lftp_root_counters(
            {file.file_id: first}, {file.file_id: (1, "get")}, lambda _: True,
        ))
        self.assertEqual(second, self.model.active_progress_overlay(file.file_id))

    def test_selected_overlay_clear_and_restore_preserve_only_protected_root(self):
        first = ModelFile("first", False)
        second = ModelFile("second", False)
        for file in (first, second):
            file.state = ModelFile.State.DOWNLOADING
            file.is_stoppable = True
            self.model.add_file(file)
        overlays = {
            first.file_id: ActiveProgressOverlay(50, 50, 10, 8),
            second.file_id: ActiveProgressOverlay(60, 60, 11, 7),
        }
        identities = {
            first.file_id: (2, "get"),
            second.file_id: (2, "get"),
        }
        self.assertEqual(
            ({first.file_id, second.file_id}, "accepted"),
            self.model.publish_active_lftp_root_counters(
                overlays, identities, lambda _: True,
            ),
        )
        self.assertEqual(
            {second.file_id},
            self.model.clear_active_progress_overlays_except({first.file_id}),
        )
        self.assertEqual(overlays[first.file_id], self.model.active_progress_overlay(first.file_id))
        self.assertIsNone(self.model.active_progress_overlay(second.file_id))

        self.model.update_file(self.model.get_file(second.file_id))
        self.assertIsNone(self.model.active_progress_overlay(first.file_id))
        self.assertEqual(
            {first.file_id},
            self.model.restore_active_progress_overlays(
                {first.file_id: overlays[first.file_id]},
                {first.file_id: identities[first.file_id]},
            ),
        )
        self.assertEqual(overlays[first.file_id], self.model.active_progress_overlay(first.file_id))

    def test_version_callbacks_keep_captured_versions_across_reentrant_listener_mutation(self):
        first = ModelFile("first", False)
        second = ModelFile("second", False)
        observed = []

        class ReentrantListener(DummyModelListener):
            def model_version_changed(self, version, path_pair_id, file_id):
                if file_id == first.file_id:
                    self_model.add_file(second)

            def model_version_published(self, scope_version, global_version, path_pair_id, file_id):
                observed.append((file_id, global_version))

        self_model = self.model
        self.model.add_listener(ReentrantListener())
        self.model.add_file(first)

        self.assertIn((first.file_id, 1), observed)
        self.assertIn((second.file_id, 2), observed)

    def test_publication_mapping_survives_later_caller_exception(self):
        trace = BreadcrumbTraceCollector(
            lambda: True, policy={"default": "off", "rules": {"model.progress": "debug"}},
        )
        self.model.set_version_publication_callback(
            lambda global_version, scope_version: trace.record_progress_lineage(
                "lftp-poll:0123456789abcdef", "model_mutation",
                {"outcome": "mutated", "model_version": global_version,
                 "scope_version": scope_version},
            )
        )
        try:
            self.model.add_file(ModelFile("published", False))
            self.model.add_file(ModelFile("published-second", False))
            raise RuntimeError("later updater work failed")
        except RuntimeError:
            pass
        self.assertTrue(trace.record_progress_lineage_for_model_version(
            1, "scoped_stream_emit", {"scope_version": 1},
        ))
        self.assertTrue(trace.record_progress_lineage_for_model_version(
            2, "scoped_stream_emit", {"scope_version": 2},
        ))

    def setUp(self):
        logger = logging.getLogger(TestLftpModel.__name__)
        handler = logging.StreamHandler(sys.stdout)
        logger.addHandler(handler)
        self.addCleanup(logger.removeHandler, handler)
        logger.setLevel(logging.DEBUG)
        formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(name)s - %(message)s")
        handler.setFormatter(formatter)
        self.model = Model()
        self.model.set_base_logger(logger)

    def test_completion_provenance_diagnostics_follow_model_mutations_and_isolate_failures(self):
        events = []
        model = Model()
        model.set_completion_provenance_diagnostics(
            lambda _level: True,
            lambda file_id, reason, previous, current, level:
                events.append((file_id, reason, previous, current, level)),
        )
        file_id = ModelFile.build_file_id("completion.bin", None)
        identity_a = (7, "pget")
        active = ModelFile("completion.bin", False)
        active.state = ModelFile.State.DOWNLOADING
        active.is_stoppable = True
        model.add_file(active)
        model.publish_active_lftp_root_counters(
            {file_id: ActiveProgressOverlay(100, 1000, None, None)},
            {file_id: identity_a}, lambda _file_id: True,
        )
        local_only = ModelFile("completion.bin", False)
        local_only.local_present = True
        local_only.remote_has_transferable_content = False
        local_only.local_size = 1000
        local_only.transferred_size = 1000
        local_only.download_progress = 100
        model.apply_with_active_progress_retained(
            lambda: model.update_file(local_only), retire_file_ids={file_id},
        )
        model.update_file(local_only)
        changed = ModelFile("completion.bin", False)
        changed.local_present = True
        changed.remote_has_transferable_content = False
        changed.local_size = 1001
        changed.transferred_size = 1000
        changed.download_progress = 100
        model.update_file(changed)

        identity_a_events = [event for event in events if event[0] == file_id]
        reasons = [event[1] for event in identity_a_events]
        self.assertIn("identity_bound", reasons)
        self.assertIn("retiring_identity_published", reasons)
        self.assertIn("equal_publication_preserved", reasons)
        self.assertIn("changed_unbound_publication", reasons)
        self.assertIsNone(model.published_file_job_identity(file_id))

        active_again = ModelFile("completion.bin", False)
        active_again.state = ModelFile.State.DOWNLOADING
        active_again.is_stoppable = True
        active_again.local_present = True
        active_again.remote_has_transferable_content = True
        active_again.download_progress = 100
        active_again.transferred_size = 1000
        model.update_file(active_again)
        identity_b = (8, "pget")
        model.publish_active_lftp_root_counters(
            {file_id: ActiveProgressOverlay(100, 1000, None, None)},
            {file_id: identity_b}, lambda _file_id: True,
        )
        self.assertTrue(model.clear_published_file_job_identity_if_matches(file_id, identity_b))
        self.assertIsNone(model.published_file_job_identity(file_id))
        replaced = Model()
        replaced.set_completion_provenance_diagnostics(
            lambda _level: True,
            lambda *args: events.append(args),
        )
        replacement_root = ModelFile("completion.bin", False)
        replacement_root.state = ModelFile.State.DOWNLOADING
        replacement_root.is_stoppable = True
        replacement_root.download_progress = 100
        replacement_root.transferred_size = 1000
        replaced.add_file(replacement_root)
        replaced.publish_active_lftp_root_counters(
            {file_id: ActiveProgressOverlay(100, 1000, None, None)},
            {file_id: (9, "pget")}, lambda _file_id: True,
        )
        self.assertTrue(replaced.clear_published_file_job_identity_if_replaced(file_id, (10, "pget")))
        self.assertIsNone(replaced.published_file_job_identity(file_id))
        removed = Model()
        removed.set_completion_provenance_diagnostics(lambda _level: True, lambda *args: events.append(args))
        removed_root = ModelFile("completion.bin", False)
        removed_root.state = ModelFile.State.DOWNLOADING
        removed_root.is_stoppable = True
        removed_root.download_progress = 100
        removed_root.transferred_size = 1000
        removed.add_file(removed_root)
        removed.publish_active_lftp_root_counters(
            {file_id: ActiveProgressOverlay(100, 1000, None, None)},
            {file_id: (11, "pget")}, lambda _file_id: True,
        )
        removed.remove_file(file_id)
        self.assertIn("identity_consumed", [event[1] for event in events])
        self.assertIn("identity_replaced", [event[1] for event in events])
        self.assertIn("published_root_removed", [event[1] for event in events])
        replacement_event = next(event for event in events if event[1] == "identity_replaced")
        self.assertIsNone(replacement_event[3])
        self.assertEqual((None, None), removed.published_file_with_job_identity(file_id))

        failing = Model()
        failing.set_completion_provenance_diagnostics(
            lambda _level: True,
            lambda *_args: (_ for _ in ()).throw(RuntimeError("diagnostic sink failure")),
        )
        failing.add_file(active)
        failing.publish_active_lftp_root_counters(
            {file_id: ActiveProgressOverlay(100, 1000, None, None)},
            {file_id: identity_a}, lambda _file_id: True,
        )
        self.assertEqual(identity_a, failing.published_file_job_identity(file_id))

    def test_add_file(self):
        file = ModelFile("test", False)
        self.model.add_file(file)
        recv_file = self.model.get_file("test")
        self.assertEqual("test", recv_file.name)

    def test_add_file_without_listeners_skips_recursive_legacy_copy_but_publishes_version(self):
        file = ModelFile("no-listener", False)
        version_callback = MagicMock()
        versioned_dispatch = MagicMock(wraps=self.model._Model__notify_versioned_change)
        self.model.set_version_publication_callback(version_callback)
        with patch.object(
                self.model, "_Model__full_effective_file",
                side_effect=AssertionError("empty legacy listener snapshot must skip deepcopy")):
            with patch.object(self.model, "_Model__notify_versioned_change", versioned_dispatch):
                self.model.add_file(file)

        self.assertIs(file, self.model.get_file(file.file_id))
        published = self.model.published_file(file.file_id)
        self.assertIsNot(file, published)
        self.assertEqual(1, self.model.version)
        self.assertEqual(1, self.model.scope_version(None))
        version_callback.assert_called_once_with(1, 1)
        versioned_dispatch.assert_called_once_with(file, 1, 1)

    def test_add_file_listener_keeps_detached_recursive_legacy_payload(self):
        root = ModelFile("recursive", True)
        root.local_size = 12
        root.display_size_total = 12
        root.display_transferred_size = 7
        root.download_progress = 58
        child = ModelFile("leaf", False)
        child.local_size = 12
        root.add_child(child)
        listener = MagicMock()
        self.model.add_listener(listener)
        with patch.object(self.model, "_Model__full_effective_file", wraps=self.model._Model__full_effective_file) as freeze:
            self.model.add_file(root)

        freeze.assert_called_once_with(root)
        payload = listener.file_added.call_args.args[0]
        self.assertIsNot(root, payload)
        self.assertIsNot(child, payload.get_children()[0])
        self.assertEqual(7, payload.display_transferred_size)
        self.assertEqual(58, payload.download_progress)
        # add_file clears active overlays before publication, so this callback
        # preserves the explicit effective fields supplied on the new root.
        root.local_size = 99
        child.local_size = 99
        self.assertEqual(12, payload.local_size)
        self.assertEqual(12, payload.get_children()[0].local_size)
        payload.get_children()[0].local_size = 77
        self.assertEqual(99, self.model.get_file(root.file_id).get_children()[0].local_size)

    def test_get_unknown_file(self):
        with self.assertRaises(ModelError):
            self.model.get_file("test")

    def test_remove_file(self):
        file = ModelFile("test", False)
        self.model.add_file(file)
        self.model.remove_file("test")
        with self.assertRaises(ModelError):
            self.model.get_file("test")

    def test_remove_unknown_file(self):
        with self.assertRaises(ModelError):
            self.model.remove_file("test")

    def test_update_file(self):
        file = ModelFile("test", False)
        file.local_size = 100
        self.model.add_file(file)
        recv_file = self.model.get_file("test")
        self.assertEqual(100, recv_file.local_size)
        recv_file.local_size = 200
        self.model.update_file(recv_file)
        recv_file = self.model.get_file("test")
        self.assertEqual(200, recv_file.local_size)

    def test_update_unknown_file(self):
        file = ModelFile("test", False)
        with self.assertRaises(ModelError):
            self.model.update_file(file)

    def test_get_file_names(self):
        self.assertEqual(set(), self.model.get_file_names())
        self.model.add_file(ModelFile("a", False))
        self.assertEqual({"a"}, self.model.get_file_names())
        self.model.add_file(ModelFile("b", False))
        self.assertEqual({"a", "b"}, self.model.get_file_names())
        self.model.add_file(ModelFile("c", False))
        self.assertEqual({"a", "b", "c"}, self.model.get_file_names())
        self.model.remove_file("b")
        self.assertEqual({"a", "c"}, self.model.get_file_names())
        self.model.add_file(ModelFile("d", False))
        self.assertEqual({"a", "c", "d"}, self.model.get_file_names())

    def test_get_file_ids(self):
        self.assertEqual(set(), self.model.get_file_ids())
        file_a = ModelFile("a", False)
        self.model.add_file(file_a)
        self.assertEqual({file_a.file_id}, self.model.get_file_ids())

    def test_compose_candidate_reuses_roots_without_notifying_live_listeners(self):
        retained = ModelFile("retained", False)
        retained.path_pair_id = "pair-b"
        replaced = ModelFile("replaced", False)
        replaced.path_pair_id = "pair-a"
        self.model.add_file(retained)
        self.model.add_file(replaced)
        listener = MagicMock(spec=DummyModelListener)
        self.model.add_listener(listener)
        replacement = ModelFile("replacement", False)
        replacement.path_pair_id = "pair-a"

        candidate = Model.compose_candidate(
            self.model, {replaced.file_id}, (replacement,), 2,
        )

        self.assertEqual({retained.file_id, replacement.file_id}, candidate.get_file_ids())
        self.assertIs(retained, candidate.get_file(retained.file_id))
        self.assertEqual(2, candidate.tree_file_count)
        self.assertEqual(0, candidate.listener_count)
        listener.file_added.assert_not_called()
        listener.file_removed.assert_not_called()
        listener.file_updated.assert_not_called()

    def test_duplicate_names_can_coexist_by_file_id(self):
        file_a_movies = ModelFile("a", False)
        file_a_movies.path_pair_id = "movies"
        file_a_tv = ModelFile("a", False)
        file_a_tv.path_pair_id = "tv"
        self.model.add_file(file_a_movies)
        self.model.add_file(file_a_tv)

        self.assertEqual({"a"}, self.model.get_file_names())
        self.assertEqual(
            {file_a_movies.file_id, file_a_tv.file_id},
            self.model.get_file_ids()
        )
        self.assertEqual(file_a_movies, self.model.get_file(file_a_movies.file_id))
        self.assertEqual(file_a_tv, self.model.get_file(file_a_tv.file_id))
        with self.assertRaises(ModelError):
            self.model.get_file("a")

    def test_debug_logs_use_short_path_pair_identity(self):
        self.model.logger = MagicMock()

        file = ModelFile("test", False)
        file.path_pair_id = "ab12cd34ef56"

        self.model.add_file(file)
        self.model.update_file(file)
        self.model.remove_file(file.file_id)

        self.assertEqual(
            [
                call("LftpModel: Adding file 'test [ab12cd34]'"),
                call("LftpModel: Updating file 'test [ab12cd34]'"),
                call("LftpModel: Removing file 'test [ab12cd34]'"),
            ],
            self.model.logger.debug.call_args_list
        )

    def test_add_listener(self):
        listener = DummyModelListener()
        self.model.add_listener(listener)

    def test_remove_listener(self):
        listener = DummyModelListener()
        listener.file_added = MagicMock()

        self.model.add_listener(listener)
        file = ModelFile("test", False)
        self.model.add_file(file)
        listener.file_added.assert_called_once_with(file)

        self.model.remove_listener(listener)
        self.model.add_file(ModelFile("test2", False))
        listener.file_added.assert_called_once_with(file)

    def test_listener_file_added(self):
        listener = DummyModelListener()
        self.model.add_listener(listener)

        listener.file_added = MagicMock()

        file = ModelFile("test", False)
        self.model.add_file(file)
        # noinspection PyUnresolvedReferences
        listener.file_added.assert_called_once_with(file)

    def test_listener_file_removed(self):
        listener = DummyModelListener()
        self.model.add_listener(listener)

        listener.file_removed = MagicMock()

        file = ModelFile("test", False)
        self.model.add_file(file)
        self.model.remove_file("test")
        # noinspection PyUnresolvedReferences
        listener.file_removed.assert_called_once_with(file)

    def test_listener_file_updated(self):
        listener = DummyModelListener()
        self.model.add_listener(listener)

        listener.file_updated = MagicMock()

        old_file = ModelFile("test", False)
        old_file.local_size = 100
        self.model.add_file(old_file)
        new_file = ModelFile("test", False)
        new_file.local_size = 200
        self.model.update_file(new_file)
        # noinspection PyUnresolvedReferences
        listener.file_updated.assert_called_once_with(old_file, new_file)
