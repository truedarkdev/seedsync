"""Contract tests for the actual runtime image verifier, with no registry access."""

import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import unittest


GATE = Path(__file__).with_name("verify_runtime_image.sh")
CONTAINER_ID = "c" * 64
STAGING_DIGEST = "sha256:" + "d" * 64
IMAGE_REF = "ghcr.io/example/seedsync:test"
FIXTURE_SECRET_NAME = "synthetic-entry"
SELECTED_ID_FORMAT = "{{if .ImageManifestDescriptor}}{{.ImageManifestDescriptor.Digest}}{{else}}{{.Image}}{{end}}"


def tar_bytes(entries):
    output = io.BytesIO()
    with tarfile.open(fileobj=output, mode="w") as archive:
        for name, value in entries.items():
            entry = tarfile.TarInfo(name)
            if value is None:
                entry.type = tarfile.DIRTYPE
                archive.addfile(entry)
            else:
                entry.size = len(value)
                archive.addfile(entry, io.BytesIO(value))
    return output.getvalue()


def fixture_archive(*layers, tag=None):
    """Build the single-image Docker save format from synthetic layer tars."""
    names = [f"layer-{index}/layer.tar" for index in range(len(layers))]
    config = json.dumps({
        "architecture": "amd64",
        "os": "linux",
        "rootfs": {
            "type": "layers",
            "diff_ids": ["sha256:" + hashlib.sha256(layer).hexdigest() for layer in layers],
        },
        "config": {"Volumes": {"/config": {}, "/downloads": {}}},
        "history": [{"created_by": "synthetic data-root test"} for _ in layers],
    }).encode()
    digest = hashlib.sha256(config).hexdigest()
    config_name = digest + ".json"
    manifest = [{"Config": config_name, "RepoTags": [tag] if tag else [], "Layers": names}]
    return "sha256:" + digest, tar_bytes({
        **dict(zip(names, layers, strict=True)),
        config_name: config,
        "manifest.json": json.dumps(manifest).encode(),
    })


def platform_archive(*layers, omit_last=False):
    """A filtered OCI save has the selected manifest but not the original index."""
    blobs = {hashlib.sha256(layer).hexdigest(): layer for layer in layers}
    manifest = json.dumps({
        "schemaVersion": 2,
        "layers": [{"digest": "sha256:" + digest} for digest in blobs],
    }).encode()
    if omit_last:
        blobs.popitem()
    selected = hashlib.sha256(manifest).hexdigest()
    blobs[selected] = manifest
    return "sha256:" + selected, tar_bytes({"blobs/sha256/" + key: value for key, value in blobs.items()})


class RuntimeImageDataGateTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.saved = self.root / "image.tar"
        self.rootfs = self.root / "rootfs.tar"
        self.rootfs.write_bytes(tar_bytes({"config": None, "downloads": None, "app/bin": b"app"}))
        self.log = self.root / "docker.jsonl"
        self.stub = self.root / "docker"
        self.stub.write_text(
            """#!/usr/bin/env python3
import json, os, shutil, sys
from pathlib import Path
args = sys.argv[1:]
with open(os.environ['DOCKER_STUB_LOG'], 'a') as log:
    print(json.dumps(args), file=log)
if args[:3] == ['buildx', 'imagetools', 'inspect']:
    print(json.dumps(os.environ['DOCKER_STUB_DIGEST']))
elif args[0] == 'create':
    print(os.environ['DOCKER_STUB_CONTAINER'])
elif args == ['container', 'inspect', '--format', '{{.Image}}', os.environ['DOCKER_STUB_CONTAINER']]:
    print(os.environ['DOCKER_STUB_IMAGE'])
elif args == ['container', 'inspect', '--format', os.environ['DOCKER_STUB_FORMAT'], os.environ['DOCKER_STUB_CONTAINER']]:
    print(os.environ.get('DOCKER_STUB_SELECTED', os.environ['DOCKER_STUB_IMAGE']))
elif args[:2] == ['image', 'save'] and args[-1] == os.environ['DOCKER_STUB_IMAGE']:
    sys.stdout.buffer.write(Path(os.environ['DOCKER_STUB_SAVED']).read_bytes())
    sys.exit(int(os.environ.get('DOCKER_STUB_SAVE_EXIT', '0')))
elif args[:2] == ['export', '--output']:
    shutil.copyfile(os.environ['DOCKER_STUB_ROOTFS'], args[2])
elif args != ['rm', '-v', os.environ['DOCKER_STUB_CONTAINER']]:
    sys.exit('unexpected Docker invocation')
""",
            encoding="utf-8",
        )
        self.stub.chmod(0o755)
        self.env = dict(
            os.environ, SEEDSYNC_DOCKER_BIN=str(self.stub), SEEDSYNC_PYTHON_BIN=sys.executable,
            DOCKER_STUB_LOG=str(self.log), DOCKER_STUB_DIGEST=STAGING_DIGEST,
            DOCKER_STUB_FORMAT=SELECTED_ID_FORMAT,
            DOCKER_STUB_CONTAINER=CONTAINER_ID, DOCKER_STUB_SAVED=str(self.saved),
            DOCKER_STUB_ROOTFS=str(self.rootfs),
        )

    def verify(self, image_id, *args, **changes):
        self.log.write_text("", encoding="utf-8")
        env = dict(self.env, DOCKER_STUB_IMAGE=image_id, **changes)
        result = subprocess.run(["bash", GATE, *args], env=env, text=True, capture_output=True, check=False)
        return result, [json.loads(row) for row in self.log.read_text().splitlines()]

    def test_digest_gate_checks_exact_local_layers_before_final_export(self):
        selected, archive = platform_archive(tar_bytes({"config": None, "downloads": None}))
        self.saved.write_bytes(archive)
        result, calls = self.verify(STAGING_DIGEST, IMAGE_REF, STAGING_DIGEST, "linux/arm/v7",
                                    DOCKER_STUB_SELECTED=selected)
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual(["create", "--platform", "linux/arm/v7", f"{IMAGE_REF}@{STAGING_DIGEST}"], calls[1])
        self.assertEqual(["container", "inspect", "--format", "{{.Image}}", CONTAINER_ID], calls[2])
        self.assertEqual(["container", "inspect", "--format", SELECTED_ID_FORMAT, CONTAINER_ID], calls[3])
        self.assertEqual(["image", "save", "--platform", "linux/arm/v7", STAGING_DIGEST], calls[4])
        self.assertEqual(["export", "--output"], calls[5][:2])
        self.assertEqual(["rm", "-v", CONTAINER_ID], calls[6])

    def test_classic_config_id_and_unqualified_saves_remain_supported(self):
        image_id, archive = fixture_archive(tar_bytes({"config": None, "downloads": None}))
        self.saved.write_bytes(archive)
        result, calls = self.verify(image_id, IMAGE_REF, STAGING_DIGEST, "linux/amd64")
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual(["image", "save", "--platform", "linux/amd64", image_id], calls[4])

        result, calls = self.verify(image_id, IMAGE_REF, STAGING_DIGEST, SEEDSYNC_PLATFORM="")
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual(["image", "save", image_id], calls[3])

    def test_platform_save_rejects_mismatched_manifest_missing_layer_and_hidden_data(self):
        clean = tar_bytes({"config": None})
        dirty = tar_bytes({"downloads/" + FIXTURE_SECRET_NAME: b"synthetic-payload"})
        deletion = tar_bytes({"downloads/.wh." + FIXTURE_SECRET_NAME: b""})
        _, archive = platform_archive(clean)
        for label, (expected, saved), error in (
            ("mismatch", (STAGING_DIGEST, archive), "could not verify"),
            ("missing", platform_archive(clean, omit_last=True), "could not verify"),
            ("hidden", platform_archive(dirty, deletion), "baked data found under /downloads"),
        ):
            with self.subTest(label):
                self.saved.write_bytes(saved)
                result, calls = self.verify(STAGING_DIGEST, IMAGE_REF, STAGING_DIGEST, "linux/arm/v7",
                                            DOCKER_STUB_SELECTED=expected)
                self.assertNotEqual(0, result.returncode)
                self.assertIn(error, result.stderr)
                self.assertNotIn(FIXTURE_SECRET_NAME, result.stdout + result.stderr)
                self.assertNotIn("export", [call[0] for call in calls])
                self.assertEqual(["rm", "-v", CONTAINER_ID], calls[-1])

    def test_failed_platform_save_cannot_pass_even_after_writing_a_valid_archive(self):
        selected, archive = platform_archive(tar_bytes({"config": None}))
        self.saved.write_bytes(archive)
        result, calls = self.verify(STAGING_DIGEST, IMAGE_REF, STAGING_DIGEST, "linux/arm/v7",
                                    DOCKER_STUB_SELECTED=selected, DOCKER_STUB_SAVE_EXIT="19")
        self.assertEqual(19, result.returncode, result.stderr)
        self.assertNotIn("passed", result.stdout)
        self.assertNotIn("export", [call[0] for call in calls])

    def test_both_callers_reject_hidden_lower_layer_data_without_disclosing_names(self):
        image_id, archive = fixture_archive(
            tar_bytes({"config": None, "config/" + FIXTURE_SECRET_NAME: b"synthetic-payload"}),
            tar_bytes({"config/.wh." + FIXTURE_SECRET_NAME: b""}),
        )
        self.saved.write_bytes(archive)
        result, calls = self.verify(image_id, IMAGE_REF, STAGING_DIGEST, "linux/amd64")
        self.assertNotEqual(0, result.returncode)
        self.assertIn("baked data found under /config", result.stderr)
        self.assertNotIn(FIXTURE_SECRET_NAME, result.stdout + result.stderr)
        self.assertNotIn("export", [call[0] for call in calls])
        self.assertEqual(["rm", "-v", CONTAINER_ID], calls[-1])

        result, calls = self.verify(image_id, "--local-data-roots", image_id)
        self.assertNotEqual(0, result.returncode)
        self.assertIn("baked data found under /config", result.stderr)
        self.assertEqual([["image", "save", image_id]], calls)

    def test_clean_layers_still_require_the_existing_final_rootfs_inventory(self):
        image_id, archive = fixture_archive(tar_bytes({"config": None, "downloads": None}))
        self.saved.write_bytes(archive)
        self.rootfs.write_bytes(tar_bytes({"app/python/tests": None}))
        result, calls = self.verify(image_id, IMAGE_REF, STAGING_DIGEST, "linux/amd64")
        self.assertNotEqual(0, result.returncode)
        self.assertIn("app-test-directory", result.stderr)
        self.assertEqual(["rm", "-v", CONTAINER_ID], calls[-1])

    def test_unbound_id_and_failed_save_cannot_pass(self):
        image_id, archive = fixture_archive(tar_bytes({"config": None}))
        self.saved.write_bytes(archive)
        unbound = "sha256:" + "f" * 64
        result, _ = self.verify(unbound, "--local-data-roots", unbound)
        self.assertNotEqual(0, result.returncode)
        self.assertIn("could not verify", result.stderr)

        result, calls = self.verify(image_id, "--local-data-roots", image_id, DOCKER_STUB_SAVE_EXIT="19")
        self.assertEqual(19, result.returncode, result.stderr)
        self.assertNotIn("passed", result.stdout)
        self.assertEqual([["image", "save", image_id]], calls)


if __name__ == "__main__":
    unittest.main()
