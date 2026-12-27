import hashlib
import json
import os
import secrets
import tempfile
import threading
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

from common import AppError, Config, PersistError
from web.auth_store import (
    ApiKeyStore,
    begin_completed_migration_claim_journal,
    completed_migration_claimed_browser_handover_version,
    recover_completed_migration_claim_journal,
    validate_completed_migration_claimed_auth_state,
)


def _read_history_entries(file_path):
    history_path = os.path.splitext(file_path)[0] + ".history.jsonl"
    with open(history_path, "r", encoding="utf-8") as handle:
        return [
            json.loads(line)
            for line in handle
            if line.strip()
        ]


class TestApiKeyStore(unittest.TestCase):
    def _create_completed_migration_claim(self, temp_dir):
        binding = {
            "migration_id": "original-v0.8.6-to-current-v1",
            "backup": "migration-backups/recovery-lineage",
            "receipt_sha256": "a" * 64,
            "backup_manifest_sha256": "b" * 64,
        }
        store_path = os.path.join(temp_dir, "api-keys.json")
        store = ApiKeyStore(file_path=store_path)
        store.bind_completed_migration_claim_transition(binding)
        version = store.effective_browser_handover_version(Config())
        self.assertTrue(store.begin_completed_migration_claim_transaction())
        created = store.create_initial_admin_api_key_if_available(version, "migration-admin")
        self.assertIsNotNone(created)
        assert created is not None
        store.create_remembered_browser_session_for_api_key(created["record"].id)
        store.complete_completed_migration_claim_transition(created["record"].id, version)
        store.finish_completed_migration_claim_transaction()
        return binding, store_path, version

    def test_unchanged_store_saves_coalesce_history_snapshots(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            store_path = os.path.join(temp_dir, "api-keys.json")
            store = ApiKeyStore(file_path=store_path)

            store.save()
            store.save()
            store.ensure_bootstrap_proof()
            store.save()
            store.save()
            store.clear_bootstrap_proof(reason="expired")
            store.save()
            store.save()

            saved = [
                entry["details"]["bootstrap_proof_present"]
                for entry in _read_history_entries(store_path)
                if entry["event"] == "store_saved"
            ]
            self.assertEqual([False, True, False], saved)

    def test_long_migration_id_uses_bounded_claim_version_across_restart(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            binding = {
                "migration_id": "m" + "a" * 159,
                "backup": "migration-backups/long-migration-boundary",
                "receipt_sha256": "a" * 64,
                "backup_manifest_sha256": "b" * 64,
            }
            store_path = os.path.join(temp_dir, "api-keys.json")
            store = ApiKeyStore(file_path=store_path)
            store.bind_completed_migration_claim_transition(binding)
            version = store.effective_browser_handover_version(Config())
            self.assertLessEqual(len(version), 160)
            self.assertTrue(store.begin_completed_migration_claim_transaction())
            created = store.create_initial_admin_api_key_if_available(version, "migration-admin")
            self.assertIsNotNone(created)
            assert created is not None
            store.create_remembered_browser_session_for_api_key(created["record"].id)
            store.complete_completed_migration_claim_transition(created["record"].id, version)
            store.finish_completed_migration_claim_transaction()
            secondary = store.create_api_key("temporary", ["read"])
            store.create_remembered_browser_session_for_api_key(secondary["record"].id)
            store.revoke_api_key(secondary["record"].id)
            validate_completed_migration_claimed_auth_state(temp_dir, binding)
            restarted = ApiKeyStore.from_file(store_path)
            restarted.bind_completed_migration_claimed_handover_version(
                completed_migration_claimed_browser_handover_version(temp_dir)
            )
            self.assertFalse(restarted.get_browser_handover_state(Config())["open"])

    def test_completed_migration_recovery_lineage_accepts_retired_recovery_credentials(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            binding, store_path, marker_version = self._create_completed_migration_claim(temp_dir)
            recovery_version = "recovery-v1"
            config = Config()
            config.general.browser_handover_recovery_version = recovery_version
            restarted = ApiKeyStore.from_file(store_path)
            restarted.bind_completed_migration_claimed_handover_version(marker_version)
            self.assertTrue(restarted.activate_browser_handover(config)["open"])
            recovery = restarted.create_initial_admin_api_key_if_available(recovery_version, "recovery-admin")
            self.assertIsNotNone(recovery)
            assert recovery is not None
            restarted.create_remembered_browser_session_for_api_key(recovery["record"].id)

            baseline = open(store_path, "rb").read()
            for disposition in ("revoked", "removed"):
                with self.subTest(disposition=disposition):
                    with open(store_path, "wb") as handle:
                        handle.write(baseline)
                    payload = json.loads(open(store_path, encoding="utf-8").read())
                    payload["browser_handover_claimed_version"] = recovery_version
                    payload["ui_session_verifiers"] = [
                        session for session in payload["ui_session_verifiers"]
                        if session.get("api_key_id") != recovery["record"].id
                    ]
                    if disposition == "revoked":
                        for record in payload["api_keys"]:
                            if record.get("id") == recovery["record"].id:
                                record["revoked_at"] = "2026-09-05T00:00:00+00:00"
                    else:
                        payload["api_keys"] = [
                            record for record in payload["api_keys"] if record.get("id") != recovery["record"].id
                        ]
                    with open(store_path, "w", encoding="utf-8") as handle:
                        json.dump(payload, handle)
                    if os.name == "posix":
                        os.chmod(store_path, 0o600)
                    validate_completed_migration_claimed_auth_state(temp_dir, binding)

    def test_completed_migration_recovery_claim_preserves_marker_version_and_survives_restart(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            binding, store_path, marker_version = self._create_completed_migration_claim(temp_dir)
            recovery_version = "recovery-v1"
            config = Config()
            config.general.browser_handover_recovery_version = recovery_version
            restarted = ApiKeyStore.from_file(store_path)
            restarted.bind_completed_migration_claimed_handover_version(marker_version)
            self.assertTrue(restarted.activate_browser_handover(config)["open"])
            recovery = restarted.create_initial_admin_api_key_if_available(recovery_version, "recovery-admin")
            self.assertIsNotNone(recovery)
            assert recovery is not None
            restarted.create_remembered_browser_session_for_api_key(recovery["record"].id)

            raw_store = json.loads(open(store_path, encoding="utf-8").read())
            self.assertEqual(marker_version, raw_store["browser_handover_claimed_version"])
            validate_completed_migration_claimed_auth_state(temp_dir, binding)

            raw_store["browser_handover_claimed_version"] = recovery_version
            with open(store_path, "w", encoding="utf-8") as handle:
                json.dump(raw_store, handle)
            if os.name == "posix":
                os.chmod(store_path, 0o600)
            validate_completed_migration_claimed_auth_state(temp_dir, binding)

    def test_completed_migration_recovery_lineage_rejects_tampering(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            binding, store_path, marker_version = self._create_completed_migration_claim(temp_dir)
            recovery_version = "recovery-v1"
            config = Config()
            config.general.browser_handover_recovery_version = recovery_version
            restarted = ApiKeyStore.from_file(store_path)
            restarted.bind_completed_migration_claimed_handover_version(marker_version)
            self.assertTrue(restarted.activate_browser_handover(config)["open"])
            recovery = restarted.create_initial_admin_api_key_if_available(recovery_version, "recovery-admin")
            self.assertIsNotNone(recovery)
            assert recovery is not None
            restarted.create_remembered_browser_session_for_api_key(recovery["record"].id)

            raw_store = json.loads(open(store_path, encoding="utf-8").read())
            raw_store["browser_handover_claimed_version"] = recovery_version
            with open(store_path, "w", encoding="utf-8") as handle:
                json.dump(raw_store, handle)
            if os.name == "posix":
                os.chmod(store_path, 0o600)
            validate_completed_migration_claimed_auth_state(temp_dir, binding)

            deadline_path = os.path.join(temp_dir, "browser-handover-deadline.json")
            marker_path = os.path.join(temp_dir, "migration-claimed-auth.json")
            history_path = os.path.splitext(store_path)[0] + ".history.jsonl"
            baseline = {
                path: open(path, "rb").read()
                for path in (store_path, deadline_path, marker_path, history_path)
            }

            def restore_baseline():
                for path, content in baseline.items():
                    with open(path, "wb") as handle:
                        handle.write(content)
                if os.name == "posix":
                    for path in (store_path, deadline_path, marker_path):
                        os.chmod(path, 0o600)

            tamper_cases = []
            tamper_cases.append(lambda: self._tamper_recovery_version(store_path))
            tamper_cases.append(lambda: self._tamper_recovery_deadline(deadline_path))
            tamper_cases.append(lambda: self._tamper_recovery_history(history_path, recovery_version))
            tamper_cases.append(lambda: self._tamper_initial_admin(store_path))
            tamper_cases.append(lambda: self._tamper_remaining_session_binding(store_path))
            tamper_cases.append(lambda: self._tamper_migration_marker(marker_path))
            for tamper in tamper_cases:
                restore_baseline()
                tamper()
                with self.assertRaises(ValueError):
                    validate_completed_migration_claimed_auth_state(temp_dir, binding)

    def test_completed_migration_recovery_accepts_latest_proven_version(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            binding, store_path, marker_version = self._create_completed_migration_claim(temp_dir)
            restarted = ApiKeyStore.from_file(store_path)
            restarted.bind_completed_migration_claimed_handover_version(marker_version)
            for version in ("recovery-v1", "recovery-v2"):
                config = Config()
                config.general.browser_handover_recovery_version = version
                self.assertTrue(restarted.activate_browser_handover(config)["open"])
                created = restarted.create_initial_admin_api_key_if_available(version, version)
                self.assertIsNotNone(created)
                assert created is not None
                restarted.create_remembered_browser_session_for_api_key(created["record"].id)

            payload = json.loads(open(store_path, encoding="utf-8").read())
            self.assertEqual(marker_version, payload["browser_handover_claimed_version"])
            payload["browser_handover_claimed_version"] = "recovery-v2"
            with open(store_path, "w", encoding="utf-8") as handle:
                json.dump(payload, handle)
            if os.name == "posix":
                os.chmod(store_path, 0o600)
            validate_completed_migration_claimed_auth_state(temp_dir, binding)

    def test_ordinary_recovery_claim_still_updates_ordinary_claimed_version(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            store_path = os.path.join(temp_dir, "api-keys.json")
            store = ApiKeyStore(file_path=store_path)
            self.assertIsNotNone(store.create_initial_admin_api_key_if_available("initial", "admin"))
            config = Config()
            config.general.browser_handover_recovery_version = "ordinary-recovery"
            self.assertTrue(store.activate_browser_handover(config)["open"])
            self.assertIsNotNone(
                store.create_initial_admin_api_key_if_available("ordinary-recovery", "recovery-admin")
            )
            payload = json.loads(open(store_path, encoding="utf-8").read())
            self.assertEqual("ordinary-recovery", payload["browser_handover_claimed_version"])

    @staticmethod
    def _tamper_recovery_version(path):
        payload = json.loads(open(path, encoding="utf-8").read())
        payload["browser_handover_claimed_version"] = "unproven-recovery"
        with open(path, "w", encoding="utf-8") as handle:
            json.dump(payload, handle)

    @staticmethod
    def _tamper_recovery_deadline(path):
        payload = json.loads(open(path, encoding="utf-8").read())
        payload["seen_recovery_versions"] = []
        with open(path, "w", encoding="utf-8") as handle:
            json.dump(payload, handle)

    @staticmethod
    def _tamper_recovery_history(path, recovery_version):
        entries = _read_history_entries(path.replace(".history.jsonl", ".json"))
        for entry in entries:
            details = entry.get("details", {})
            if details.get("browser_handover_version") == recovery_version:
                details["browser_handover_version"] = "tampered"
        with open(path, "w", encoding="utf-8") as handle:
            for entry in entries:
                handle.write(json.dumps(entry))
                handle.write("\n")

    @staticmethod
    def _tamper_initial_admin(path):
        payload = json.loads(open(path, encoding="utf-8").read())
        payload["api_keys"] = []
        payload["ui_session_verifiers"] = []
        with open(path, "w", encoding="utf-8") as handle:
            json.dump(payload, handle)

    @staticmethod
    def _tamper_remaining_session_binding(path):
        payload = json.loads(open(path, encoding="utf-8").read())
        payload["ui_session_verifiers"][0]["api_key_secret_hash"] = "not-an-active-key-hash"
        with open(path, "w", encoding="utf-8") as handle:
            json.dump(payload, handle)

    @staticmethod
    def _tamper_migration_marker(path):
        payload = json.loads(open(path, encoding="utf-8").read())
        payload["receipt_sha256"] = "0" * 64
        with open(path, "w", encoding="utf-8") as handle:
            json.dump(payload, handle)

    def test_blank_config_does_not_reopen_claimed_browser_handover(self):
        config = Config()
        ordinary = ApiKeyStore()
        self.assertIsNotNone(ordinary.create_initial_admin_api_key_if_available("r1", "admin"))
        ordinary_state = ordinary.get_browser_handover_state(config)
        self.assertEqual("", ordinary_state["configured_version"])
        self.assertFalse(ordinary_state["open"])

        claimed_migration = ApiKeyStore()
        self.assertIsNotNone(claimed_migration.create_initial_admin_api_key_if_available("migration-claim-v1", "admin"))
        claimed_migration.bind_completed_migration_claimed_handover_version("migration-claim-v1")
        migration_state = claimed_migration.get_browser_handover_state(config)
        self.assertEqual("migration-claim-v1", migration_state["configured_version"])
        self.assertFalse(migration_state["open"])

    def test_completed_migration_claim_journal_reads_valid_over_64k_payload(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            store_path = os.path.join(temp_dir, "api-keys.json")
            history_path = os.path.join(temp_dir, "api-keys.history.jsonl")
            store_payload = b'{"version":3,"api_keys":[],"ui_sessions":[],"browser_handover_claimed_version":""}'
            history_payload = b"x" * (1024 * 1024)
            with open(store_path, "wb") as handle:
                handle.write(store_payload)
            with open(history_path, "wb") as handle:
                handle.write(history_payload)
            if os.name == "posix":
                os.chmod(store_path, 0o600)

            begin_completed_migration_claim_journal(temp_dir)
            journal_path = os.path.join(temp_dir, ".migration-claim-auth.journal.json")
            self.assertGreater(os.path.getsize(journal_path), 64 * 1024)
            with open(history_path, "wb") as handle:
                handle.write(b"interrupted claim residue")

            self.assertTrue(recover_completed_migration_claim_journal(temp_dir))
            with open(store_path, "rb") as handle:
                self.assertEqual(store_payload, handle.read())
            with open(history_path, "rb") as handle:
                self.assertEqual(history_payload, handle.read())
            self.assertFalse(os.path.exists(journal_path))

    def test_create_update_revoke_and_rotate_persist_without_raw_secret(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            store_path = os.path.join(temp_dir, "api-keys.json")
            store = ApiKeyStore(file_path=store_path)

            created = store.create_api_key("admin", ["admin", "read"])
            secret = created["secret"]
            record = created["record"]

            self.assertTrue(os.path.isfile(store_path))
            with open(store_path, "r", encoding="utf-8") as handle:
                persisted = handle.read()
            self.assertNotIn(secret, persisted)

            self.assertIsNotNone(store.find_api_key_by_secret(secret))
            self.assertEqual(record.id, store.find_api_key_by_secret(secret).id)

            updated = store.update_api_key(record.id, name="admin-updated", scopes=["admin"])
            self.assertEqual("admin-updated", updated.name)
            self.assertEqual(["admin"], updated.scopes)

            rotated = store.rotate_api_key(record.id)
            new_secret = rotated["secret"]
            self.assertIsNone(store.find_api_key_by_secret(secret))
            self.assertIsNotNone(store.find_api_key_by_secret(new_secret))

            revoked = store.revoke_api_key(record.id)
            self.assertIsNotNone(revoked.revoked_at)
            with self.assertRaises(ValueError):
                store.revoke_api_key(record.id)
            with self.assertRaises(ValueError):
                store.rotate_api_key(record.id)
            with self.assertRaises(ValueError):
                store.update_api_key(record.id, name="revoked-admin")

            self.assertEqual(0, len(store.list_api_keys()))
            self.assertEqual(1, len(store.list_api_keys(include_revoked=True)))
            self.assertFalse(store.list_api_keys(include_revoked=True)[0]["active"])

            deleted = store.delete_api_key(record.id)
            self.assertEqual(record.id, deleted.id)

            reloaded = ApiKeyStore.from_file(store_path)
            self.assertEqual(0, len(reloaded.list_api_keys()))
            self.assertEqual(0, len(reloaded.list_api_keys(include_revoked=True)))

            history_entries = _read_history_entries(store_path)
            events = [entry["event"] for entry in history_entries]
            self.assertIn("store_loaded", events)
            self.assertIn("api_key_created", events)
            self.assertIn("api_key_updated", events)
            self.assertIn("api_key_rotated", events)
            self.assertIn("api_key_revoked", events)
            self.assertIn("api_key_deleted", events)

    def test_delete_api_key_rejects_active_keys(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            store = ApiKeyStore(file_path=os.path.join(temp_dir, "api-keys.json"))

            created = store.create_api_key("reader", ["read"])
            with self.assertRaises(ValueError):
                store.delete_api_key(created["record"].id)

            store.revoke_api_key(created["record"].id)
            deleted = store.delete_api_key(created["record"].id)
            self.assertEqual(created["record"].id, deleted.id)
            self.assertIsNone(store.get_api_key(created["record"].id))

    def test_obsolete_token_marker_is_ignored_on_load(self):
        store = ApiKeyStore.from_str("""
        {
          "obsolete_token_marker": "false",
          "api_keys": []
        }
        """)

        self.assertEqual(0, len(store.list_api_keys()))
        self.assertEqual(0, store.active_admin_key_count)

    def test_malformed_persisted_record_scalar_types_are_rejected(self):
        api_key_record = {
            "id": "key-id",
            "name": "admin",
            "scopes": ["admin"],
            "secret_hash": "hash",
            "created_at": "2026-01-01T00:00:00+00:00",
            "updated_at": "2026-01-01T00:00:00+00:00",
            "revoked_at": None,
        }
        ui_session_record = {
            "secret": "session",
            "scopes": ["read"],
            "created_at": "2026-01-01T00:00:00+00:00",
            "expires_at": "2026-01-01T01:00:00+00:00",
            "bootstrap": False,
            "remembered": False,
            "api_key_id": None,
            "api_key_secret_hash": None,
        }
        malformed_fields = [
            ("api_key", field_name, 7)
            for field_name in ("id", "name", "secret_hash", "created_at", "updated_at", "revoked_at")
        ] + [
            ("ui_session", field_name, 7)
            for field_name in (
                "secret", "created_at", "expires_at", "api_key_id", "api_key_secret_hash"
            )
        ] + [
            ("ui_session", field_name, "yes")
            for field_name in ("bootstrap", "remembered")
        ]

        for record_type, field_name, invalid_value in malformed_fields:
            payload = {"version": 3, "api_keys": [], "ui_sessions": []}
            if record_type == "api_key":
                record = dict(api_key_record)
                payload["api_keys"] = [record]
            else:
                record = dict(ui_session_record)
                payload["ui_sessions"] = [record]
            record[field_name] = invalid_value

            with self.subTest(record_type=record_type, field_name=field_name):
                with self.assertRaises(PersistError):
                    ApiKeyStore.from_str(json.dumps(payload))

    def test_bootstrap_proof_is_created_published_consumed_and_not_replayed(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            proof_path = os.path.join(temp_dir, "bootstrap", "browser-bootstrap.json")
            store = ApiKeyStore(file_path=os.path.join(temp_dir, "api-keys.json"))
            store.bind_bootstrap_proof_path(proof_path)

            proof = store.ensure_bootstrap_proof()

            self.assertIsNotNone(proof)
            self.assertTrue(os.path.isfile(proof_path))
            self.assertTrue(store.peek_bootstrap_proof(proof.secret))

            with open(proof_path, "r", encoding="utf-8") as handle:
                artifact = json.load(handle)
            self.assertEqual(proof.secret, artifact["proof"])

            self.assertTrue(store.consume_bootstrap_proof(proof.secret))
            self.assertFalse(store.peek_bootstrap_proof(proof.secret))
            self.assertFalse(store.consume_bootstrap_proof(proof.secret))
            self.assertFalse(os.path.exists(proof_path))

    def test_bootstrap_exchange_is_created_consumed_and_cleared_by_admin_creation(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            store = ApiKeyStore(file_path=os.path.join(temp_dir, "api-keys.json"))

            exchange = store.ensure_bootstrap_exchange()

            self.assertIsNotNone(exchange)
            self.assertTrue(store.peek_bootstrap_exchange(exchange.secret))
            self.assertTrue(store.consume_bootstrap_exchange(exchange.secret))
            self.assertFalse(store.peek_bootstrap_exchange(exchange.secret))

            recreated = store.ensure_bootstrap_exchange()
            self.assertIsNotNone(recreated)
            self.assertNotEqual(exchange.secret, recreated.secret)

            store.create_api_key("admin", ["admin"])

            self.assertIsNone(store.ensure_bootstrap_exchange())
            self.assertFalse(store.peek_bootstrap_exchange(recreated.secret))

    def test_admin_key_creation_clears_bootstrap_proof(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            proof_path = os.path.join(temp_dir, "bootstrap", "browser-bootstrap.json")
            store = ApiKeyStore(file_path=os.path.join(temp_dir, "api-keys.json"))
            store.bind_bootstrap_proof_path(proof_path)

            proof = store.ensure_bootstrap_proof()
            self.assertIsNotNone(proof)
            self.assertTrue(os.path.isfile(proof_path))

            store.create_api_key("admin", ["admin"])

            self.assertFalse(store.peek_bootstrap_proof(proof.secret))
            self.assertFalse(os.path.exists(proof_path))

    def test_only_verifiers_survive_save_backup_restore_and_rotation(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir) / "api-keys.json"
            store = ApiKeyStore(file_path=str(path))
            key = store.create_api_key("admin", ["admin"])["record"]
            issued = store.create_remembered_browser_session_for_api_key(key.id)
            ordinary = store.create_browser_session_for_api_key(key.id)
            bootstrap = store.create_ui_session(["bootstrap"], bootstrap=True)
            store.save()
            payload = json.loads(path.read_bytes())
            self.assertEqual([], payload["ui_sessions"])
            expected = {hashlib.sha256(s.secret.encode()).hexdigest() for s in (issued, ordinary, bootstrap)}
            self.assertEqual(expected, {s["secret_sha256"] for s in payload["ui_session_verifiers"]})
            for file in path.parent.rglob("*"):
                if file.is_file():
                    for session in (issued, ordinary, bootstrap):
                        self.assertNotIn(session.secret.encode(), file.read_bytes())
            backup = sorted((path.parent / "backups").glob("api-keys-*.json"))[-1]
            self.assertEqual(path.read_bytes(), backup.read_bytes())
            path.write_bytes(backup.read_bytes())
            restored = ApiKeyStore.from_file(str(path))
            self.assertEqual(key.id, restored.resolve_ui_session_api_key(
                restored.find_ui_session_by_secret(issued.secret)).id)
            for verifier in expected:
                self.assertIsNone(restored.find_ui_session_by_secret(verifier))
            restored.invalidate_ui_session(bootstrap.secret)
            restored.rotate_api_key(key.id)
            restarted = ApiKeyStore.from_file(str(path))
            for session in (issued, ordinary, bootstrap):
                self.assertIsNone(restarted.find_ui_session_by_secret(session.secret))
            replacement = restarted.create_remembered_browser_session_for_api_key(key.id)
            restarted.revoke_api_key(key.id)
            self.assertIsNone(ApiKeyStore.from_file(str(path)).find_ui_session_by_secret(replacement.secret))

    def test_upgrade_migrates_claim_and_rolling_backup_before_first_save(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            binding, name, version = self._create_completed_migration_claim(temp_dir)
            path = Path(name)
            payload = json.loads(path.read_bytes())
            rows = payload.pop("ui_session_verifiers")
            secret = secrets.token_urlsafe(32)
            del rows[0]["secret_sha256"]
            rows[0]["secret"] = secret
            payload["ui_sessions"] = rows
            path.write_text(json.dumps(payload), encoding="utf-8")
            backup = path.parent / "backups" / "api-keys-2026-01-02T03-04-05-000006.json"
            backup.parent.mkdir(exist_ok=True)
            backup.write_bytes(path.read_bytes())
            archive = path.parent / "migration-backups" / backup.name
            archive.parent.mkdir()
            archive.write_bytes(b"immutable")
            validate_completed_migration_claimed_auth_state(temp_dir, binding)
            original = path.read_bytes()
            for failing_path in (backup, path):
                with self.subTest(failing_path=failing_path.name):
                    replace = os.replace

                    def fail_selected_file(source, destination):
                        if destination == failing_path:
                            raise OSError("conversion unavailable")
                        replace(source, destination)

                    with patch("web.auth_store.os.replace", side_effect=fail_selected_file):
                        with self.assertRaises(AppError) as error:
                            ApiKeyStore.from_file(name)
                    self.assertNotIsInstance(error.exception, PersistError)
                    self.assertEqual(original, path.read_bytes())
                    self.assertEqual(failing_path == backup, backup.read_bytes() == original)
                    self.assertFalse(list(path.parent.rglob("*.tmp-*")))
                    validate_completed_migration_claimed_auth_state(temp_dir, binding)
            self.assertEqual("session_migration_failed", _read_history_entries(name)[-1]["reason"])
            upgraded = ApiKeyStore.from_file(name)
            self.assertEqual("session_verifiers_migrated", _read_history_entries(name)[-1]["reason"])
            self.assertEqual(b"immutable", archive.read_bytes())
            self.assertEqual(path.read_bytes(), backup.read_bytes())
            self.assertNotIn(secret, path.read_text())
            self.assertIsNotNone(upgraded.find_ui_session_by_secret(secret))
            self.assertEqual(version, completed_migration_claimed_browser_handover_version(temp_dir))
            upgraded.save()
            with patch("web.auth_store.os.replace", side_effect=AssertionError("unexpected rewrite")):
                self.assertIsNotNone(ApiKeyStore.from_file(name).find_ui_session_by_secret(secret))
            self.assertEqual("loaded_existing_store", _read_history_entries(name)[-1]["reason"])
            validate_completed_migration_claimed_auth_state(temp_dir, binding)
            for file in path.parent.rglob("*"):
                if file.is_file():
                    self.assertNotIn(secret.encode(), file.read_bytes())

    def test_claimed_store_near_size_limit_stays_readable_after_upgrade(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            binding, name, _ = self._create_completed_migration_claim(temp_dir)
            path = Path(name)
            payload = json.loads(path.read_bytes())
            rows = payload.pop("ui_session_verifiers")
            secret = secrets.token_urlsafe(32)
            del rows[0]["secret_sha256"]
            rows[0]["secret"] = secret
            payload["ui_sessions"] = rows
            payload["api_keys"][0]["name"] += "x" * (65536 - len(json.dumps(payload, indent=2)))
            path.write_bytes(json.dumps(payload, indent=2).encode())
            self.assertEqual(65536, path.stat().st_size)
            validate_completed_migration_claimed_auth_state(temp_dir, binding)
            upgraded = ApiKeyStore.from_file(name)
            validate_completed_migration_claimed_auth_state(temp_dir, binding)
            upgraded.save()
            validate_completed_migration_claimed_auth_state(temp_dir, binding)
            self.assertIsNotNone(ApiKeyStore.from_file(name).find_ui_session_by_secret(secret))

    def test_malformed_or_ambiguous_verifiers_do_not_reopen_bootstrap(self):
        from seedsync import Seedsync
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir) / "api-keys.json"
            store = ApiKeyStore()
            key = store.create_api_key("admin", ["admin"])["record"]
            issued = store.create_remembered_browser_session_for_api_key(key.id)
            payload = json.loads(store.to_str())
            row = payload["ui_session_verifiers"][0]
            for bad in ([row, row], [dict(row, secret=issued.secret)], [dict(row, secret_sha256="bad")]):
                payload["ui_session_verifiers"] = bad
                original = json.dumps(payload).encode()
                path.write_bytes(original)
                with self.assertRaises(AppError) as error:
                    Seedsync._load_persist(ApiKeyStore, str(path))
                self.assertNotIsInstance(error.exception, PersistError)
                self.assertEqual(original, path.read_bytes())
                self.assertFalse(list(path.parent.glob("*.bak")))
            self.assertNotIn(issued.secret, json.dumps(_read_history_entries(str(path))))

    def test_browser_session_is_persisted_and_tracks_current_api_key_state(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            store_path = os.path.join(temp_dir, "api-keys.json")
            store = ApiKeyStore(file_path=store_path)

            created = store.create_api_key("admin", ["admin", "read"])
            record = created["record"]
            session = store.create_browser_session_for_api_key(record.id)

            self.assertTrue(os.path.isfile(store_path))
            self.assertIsNotNone(store.find_ui_session_by_secret(session.secret))
            self.assertEqual(record.id, store.resolve_ui_session_api_key(session).id)
            self.assertEqual(12 * 60 * 60, session.cookie_max_age_seconds())

            updated = store.update_api_key(record.id, scopes=["admin", "read", "stream"])
            self.assertEqual(["admin", "read", "stream"], updated.scopes)
            self.assertEqual(["admin", "read", "stream"], store.resolve_ui_session_api_key(session).scopes)

            rotated = store.rotate_api_key(record.id)
            self.assertIsNone(store.resolve_ui_session_api_key(session))

            replacement_session = store.create_browser_session_for_api_key(record.id)
            self.assertEqual(record.id, store.resolve_ui_session_api_key(replacement_session).id)

            store.revoke_api_key(record.id)
            self.assertIsNone(store.resolve_ui_session_api_key(replacement_session))

    def test_create_ui_session_preserves_legacy_positional_argument_compatibility(self):
        store = ApiKeyStore()

        session = store.create_ui_session(["admin"], False, "api-key-id", "api-key-secret")

        self.assertFalse(session.bootstrap)
        self.assertFalse(session.remembered)
        self.assertEqual("api-key-id", session.api_key_id)
        self.assertEqual("api-key-secret", session.api_key_secret_hash)

    def test_remembered_ui_session_is_not_time_pruned_and_cleared_with_api_key_revoke(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            store_path = os.path.join(temp_dir, "api-keys.json")
            store = ApiKeyStore(file_path=store_path)
            created = store.create_api_key("admin", ["admin", "read"])
            record = created["record"]

            bootstrap_session = store.create_ui_session(["bootstrap"], bootstrap=True)
            remembered_session = store.create_remembered_browser_session_for_api_key(record.id)
            self.assertEqual("", remembered_session.expires_at)
            self.assertGreater(
                remembered_session.cookie_max_age_seconds(),
                12 * 60 * 60,
            )

            fresh_reload = ApiKeyStore.from_file(store_path)
            durable_remembered = fresh_reload.find_ui_session_by_secret(remembered_session.secret)

            self.assertIsNotNone(durable_remembered)
            self.assertTrue(durable_remembered.remembered)
            self.assertEqual(record.id, fresh_reload.resolve_ui_session_api_key(durable_remembered).id)
            self.assertGreater(
                durable_remembered.cookie_max_age_seconds(),
                12 * 60 * 60,
            )

            store._ApiKeyStore__ui_sessions[bootstrap_session.secret_sha256].expires_at = "2000-01-01T00:00:00+00:00"
            store._ApiKeyStore__ui_sessions[remembered_session.secret_sha256].expires_at = "2000-01-01T00:00:00+00:00"
            store.save()

            expired_reload = ApiKeyStore.from_file(store_path)
            self.assertIsNone(expired_reload.find_ui_session_by_secret(bootstrap_session.secret))
            durable_after_timestamp_change = expired_reload.find_ui_session_by_secret(remembered_session.secret)
            self.assertIsNotNone(durable_after_timestamp_change)
            self.assertTrue(durable_after_timestamp_change.remembered)

            expired_reload.revoke_api_key(record.id)
            self.assertIsNone(expired_reload.find_ui_session_by_secret(remembered_session.secret))
            self.assertNotIn(remembered_session.secret_sha256, expired_reload._ApiKeyStore__ui_sessions)

            history_entries = _read_history_entries(store_path)
            remembered_creation = [
                entry for entry in history_entries
                if entry["event"] == "ui_session_created" and entry["reason"] == "remembered_browser_session_created"
            ]
            self.assertEqual(1, len(remembered_creation))
            discarded_entries = [
                entry for entry in history_entries
                if entry["event"] == "ui_sessions_discarded" and entry["reason"] == "api_key_revoked"
            ]
            self.assertEqual(1, len(discarded_entries))
            self.assertEqual(1, discarded_entries[0]["details"]["discarded_count"])
            self.assertEqual(1, discarded_entries[0]["details"]["remembered_count"])

    def test_delete_api_key_removes_remembered_browser_sessions_for_revoked_key(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            store = ApiKeyStore(file_path=os.path.join(temp_dir, "api-keys.json"))
            created = store.create_api_key("admin", ["admin", "read"])
            record = created["record"]
            remembered_session = store.create_remembered_browser_session_for_api_key(record.id)

            record.revoked_at = "2026-04-05T00:00:00+00:00"
            record.updated_at = "2026-04-05T00:00:00+00:00"

            deleted = store.delete_api_key(record.id)
            self.assertEqual(record.id, deleted.id)
            self.assertIsNone(store.find_ui_session_by_secret(remembered_session.secret))
            self.assertNotIn(remembered_session.secret_sha256, store._ApiKeyStore__ui_sessions)

    def test_initial_admin_claim_reopens_when_handover_version_changes(self):
        store = ApiKeyStore()

        self.assertTrue(store.can_claim_initial_admin(""))

        store.create_api_key("admin", ["admin"])

        self.assertFalse(store.can_claim_initial_admin(""))
        self.assertTrue(store.can_claim_initial_admin("2026.04.03"))

        store.claim_initial_admin("2026.04.03")

        self.assertFalse(store.can_claim_initial_admin("2026.04.03"))
        self.assertTrue(store.can_claim_initial_admin("2026.04.04"))

    def test_initial_admin_claim_is_atomic_across_concurrent_requests(self):
        store = ApiKeyStore()
        store.create_api_key("admin", ["admin"])
        store.claim_initial_admin("2026.04.03")

        gate = threading.Barrier(2)
        results = []

        def _claim():
            gate.wait()
            results.append(store.claim_initial_admin_if_available("2026.04.04"))

        first = threading.Thread(target=_claim)
        second = threading.Thread(target=_claim)
        first.start()
        second.start()
        first.join()
        second.join()

        self.assertEqual(1, results.count(True))
        self.assertEqual(1, results.count(False))
        self.assertFalse(store.can_claim_initial_admin("2026.04.04"))

    def test_initial_claim_window_is_eight_hours_preserved_then_reopened_by_restart(self):
        started = datetime(2026, 8, 8, 8, 0, tzinfo=timezone.utc)
        config = Config()
        with tempfile.TemporaryDirectory() as temp_dir:
            store_path = os.path.join(temp_dir, "api-keys.json")
            store = ApiKeyStore(file_path=store_path)
            store.save()
            with patch("web.auth_store._current_time", return_value=started):
                opened = store.activate_browser_handover(config)
            self.assertTrue(opened["open"])
            self.assertEqual("initial", opened["window_type"])
            self.assertEqual((started + timedelta(hours=8)).isoformat(timespec="seconds"), opened["expires_at"])

            with patch("web.auth_store._current_time", return_value=started + timedelta(hours=4)):
                self.assertEqual(opened["expires_at"], store.get_browser_handover_state(config)["expires_at"])
            with patch("web.auth_store._current_time", return_value=started + timedelta(hours=8)):
                self.assertFalse(store.get_browser_handover_state(config)["open"])

            restarted = ApiKeyStore.from_file(store_path)
            with patch("web.auth_store._current_time", return_value=started + timedelta(hours=8)):
                reopened = restarted.activate_browser_handover(config)
            self.assertTrue(reopened["open"])
            self.assertEqual(
                (started + timedelta(hours=16)).isoformat(timespec="seconds"), reopened["expires_at"],
            )

    def test_recovery_window_is_two_hours_version_bound_and_deadline_enforced(self):
        started = datetime(2026, 8, 8, 8, 0, tzinfo=timezone.utc)
        config = Config()
        config.general.browser_handover_recovery_version = "recovery-1"
        with tempfile.TemporaryDirectory() as temp_dir:
            store_path = os.path.join(temp_dir, "api-keys.json")
            store = ApiKeyStore(file_path=store_path)
            with patch("web.auth_store._current_time", return_value=started):
                self.assertIsNotNone(store.create_initial_admin_api_key_if_available("claimed", "admin"))
                opened = store.activate_browser_handover(config)
            self.assertTrue(opened["open"])
            self.assertEqual("recovery", opened["window_type"])
            self.assertEqual((started + timedelta(hours=2)).isoformat(timespec="seconds"), opened["expires_at"])

            restarted = ApiKeyStore.from_file(store_path)
            with patch("web.auth_store._current_time", return_value=started + timedelta(hours=1)):
                preserved = restarted.activate_browser_handover(config)
            self.assertTrue(preserved["open"])
            self.assertEqual(opened["expires_at"], preserved["expires_at"])
            with patch("web.auth_store._current_time", return_value=started + timedelta(hours=2)):
                self.assertFalse(restarted.get_browser_handover_state(config)["open"])
                self.assertIsNone(restarted.create_initial_admin_api_key_if_available("recovery-1", "late"))

            same_version_restart = ApiKeyStore.from_file(store_path)
            with patch("web.auth_store._current_time", return_value=started + timedelta(hours=2)):
                self.assertFalse(same_version_restart.activate_browser_handover(config)["open"])
            config.general.browser_handover_recovery_version = "recovery-2"
            with patch("web.auth_store._current_time", return_value=started + timedelta(hours=2)):
                next_version = same_version_restart.get_browser_handover_state(config)
            self.assertTrue(next_version["open"])
            self.assertEqual("recovery", next_version["window_type"])
            self.assertEqual((started + timedelta(hours=4)).isoformat(timespec="seconds"), next_version["expires_at"])

    def test_expired_recovery_claim_is_atomic_and_corrupt_deadline_fails_closed(self):
        started = datetime(2026, 8, 8, 8, 0, tzinfo=timezone.utc)
        config = Config()
        config.general.browser_handover_recovery_version = "recovery-1"
        store = ApiKeyStore()
        with patch("web.auth_store._current_time", return_value=started):
            self.assertIsNotNone(store.create_initial_admin_api_key_if_available("claimed", "admin"))
            store.activate_browser_handover(config)
        with patch("web.auth_store._current_time", return_value=started + timedelta(hours=2)):
            self.assertFalse(store.claim_initial_admin_if_available("recovery-1"))

        with tempfile.TemporaryDirectory() as temp_dir:
            store_path = os.path.join(temp_dir, "api-keys.json")
            ApiKeyStore(file_path=store_path).save()
            with open(os.path.join(temp_dir, "browser-handover-deadline.json"), "w", encoding="utf-8") as handle:
                handle.write("not-json")
            corrupt = ApiKeyStore.from_file(store_path)
            with patch("web.auth_store._current_time", return_value=started):
                state = corrupt.activate_browser_handover(Config())
            self.assertFalse(state["open"])
            self.assertTrue(state["state_invalid"])

    def test_recovery_version_history_prevents_a_to_b_to_a_reopen_across_reload(self):
        started = datetime(2026, 8, 8, 8, 0, tzinfo=timezone.utc)
        config = Config()
        with tempfile.TemporaryDirectory() as temp_dir:
            store_path = os.path.join(temp_dir, "api-keys.json")
            store = ApiKeyStore(file_path=store_path)
            with patch("web.auth_store._current_time", return_value=started):
                self.assertIsNotNone(store.create_initial_admin_api_key_if_available("claimed", "admin"))
                config.general.browser_handover_recovery_version = "recovery-a"
                self.assertTrue(store.activate_browser_handover(config)["open"])
                config.general.browser_handover_recovery_version = "recovery-b"
                self.assertTrue(store.get_browser_handover_state(config)["open"])
                config.general.browser_handover_recovery_version = "recovery-a"
                returned_a = store.get_browser_handover_state(config)
            self.assertFalse(returned_a["open"])
            self.assertTrue(returned_a["recovery_version_closed"])

            reloaded = ApiKeyStore.from_file(store_path)
            with patch("web.auth_store._current_time", return_value=started + timedelta(minutes=1)):
                self.assertFalse(reloaded.activate_browser_handover(config)["open"])
                self.assertTrue(reloaded.get_browser_handover_state(config)["recovery_version_closed"])

    def test_unsafe_or_oversize_deadline_sidecar_fails_closed(self):
        started = datetime(2026, 8, 8, 8, 0, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as temp_dir:
            store_path = os.path.join(temp_dir, "api-keys.json")
            sidecar_path = os.path.join(temp_dir, "browser-handover-deadline.json")
            store = ApiKeyStore(file_path=store_path)
            store.save()
            with patch("web.auth_store._current_time", return_value=started):
                self.assertTrue(store.activate_browser_handover(Config())["open"])
            with open(sidecar_path, "wb") as handle:
                handle.write(b"x" * (16 * 1024 + 1))
            oversize = ApiKeyStore.from_file(store_path)
            with patch("web.auth_store._current_time", return_value=started):
                state = oversize.activate_browser_handover(Config())
            self.assertFalse(state["open"])
            self.assertTrue(state["state_invalid"])

            if os.name == "posix":
                os.unlink(sidecar_path)
                os.symlink(store_path, sidecar_path)
                unsafe = ApiKeyStore.from_file(store_path)
                with patch("web.auth_store._current_time", return_value=started):
                    state = unsafe.activate_browser_handover(Config())
                self.assertFalse(state["open"])
                self.assertTrue(state["state_invalid"])

    def test_activation_retries_stale_claim_window_finalization(self):
        started = datetime(2026, 8, 8, 8, 0, tzinfo=timezone.utc)
        config = Config()
        with tempfile.TemporaryDirectory() as temp_dir:
            store_path = os.path.join(temp_dir, "api-keys.json")
            sidecar_path = os.path.join(temp_dir, "browser-handover-deadline.json")
            store = ApiKeyStore(file_path=store_path)
            store.save()
            with patch("web.auth_store._current_time", return_value=started):
                store.activate_browser_handover(config)
                with patch.object(store, "_ApiKeyStore__write_browser_handover_deadline", side_effect=OSError("disk full")):
                    self.assertIsNotNone(store.create_initial_admin_api_key_if_available("", "admin"))
            self.assertFalse(store.get_browser_handover_state(config)["open"])

            reloaded = ApiKeyStore.from_file(store_path)
            with patch("web.auth_store._current_time", return_value=started):
                self.assertFalse(reloaded.activate_browser_handover(config)["open"])
            self.assertIsNone(json.loads(open(sidecar_path, encoding="utf-8").read())["active"])

    def test_version_1_payload_without_browser_handover_state_still_loads(self):
        payload = {
            "version": 1,
            "obsolete_token_marker": True,
            "api_keys": [],
        }

        store = ApiKeyStore.from_str(json.dumps(payload))

        self.assertEqual(0, store.active_admin_key_count)
        self.assertTrue(store.can_claim_initial_admin(""))
