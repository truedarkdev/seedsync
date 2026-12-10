"""Inspect every layer of one immutable Docker image-save stream."""

import hashlib
import json
import posixpath
import re
import sys
import tarfile


DATA_ROOTS = frozenset({"config", "downloads"})


def data_roots_in_layer(stream):
    roots = set()
    with tarfile.open(fileobj=stream, mode="r|*") as layer:
        for entry in layer:
            root, _, child = posixpath.normpath("/" + entry.name.lstrip("/")).lstrip("/").partition("/")
            if root not in DATA_ROOTS or not child and entry.isdir():
                continue
            # A whiteout only records a deletion. Every older layer is still
            # checked, including the entry that this marker hides.
            marker = posixpath.basename(child)
            if marker.startswith(".wh.") and marker[4:] not in ("", ".", "..") and entry.isfile() and entry.size == 0:
                continue
            roots.add(root)
    return roots


def data_roots_in_image(stream, image_id):
    """Match the saved manifest to the exact image config and walk its layers."""
    config_hash = image_id.removeprefix("sha256:")
    bound_names = set()
    bound_metadata = None
    layers = {}
    manifest = None
    with tarfile.open(fileobj=stream, mode="r|*") as archive:
        for entry in archive:
            if not entry.isfile():
                continue
            name = entry.name.removeprefix("./")
            payload = archive.extractfile(entry)
            if name == "manifest.json":
                if manifest is not None:
                    raise ValueError("ambiguous image manifest")
                manifest = json.load(payload)
            elif posixpath.basename(name).removesuffix(".json") == config_hash:
                content = payload.read()
                if hashlib.sha256(content).hexdigest() == config_hash:
                    bound_names.add(name)
                    bound_metadata = json.loads(content)
            else:
                try:
                    roots = data_roots_in_layer(payload)
                except tarfile.ReadError:
                    # Docker saves metadata beside layer tars. A referenced
                    # layer must parse, even when it resembles metadata.
                    continue
                if name in layers:
                    raise ValueError("ambiguous image layer")
                layers[name] = roots

    if not isinstance(bound_metadata, dict):
        raise ValueError("cannot bind the saved image to its ID")
    # Docker can identify an image by its OCI manifest or, on classic
    # stores, by its config. Bind both save formats to the actual bytes.
    if "layers" in bound_metadata:
        descriptors = bound_metadata["layers"]
        if not isinstance(descriptors, list):
            raise ValueError("missing OCI layers")
        names = []
        for descriptor in descriptors:
            digest = descriptor.get("digest") if isinstance(descriptor, dict) else None
            if not isinstance(digest, str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
                raise ValueError("invalid OCI layer digest")
            names.append("blobs/" + digest.replace(":", "/"))
    else:
        if not isinstance(manifest, list) or not manifest:
            raise ValueError("missing Docker save manifest")
        if "manifests" in bound_metadata:
            # Docker records the locally saved platform images of an index
            # in manifest.json. Inspect every platform present in this save.
            matches = manifest
        else:
            matches = [
                item for item in manifest if isinstance(item, dict) and isinstance(item.get("Config"), str)
                and item["Config"].removeprefix("./") in bound_names
            ]
        if not matches or any(not isinstance(item, dict) or not isinstance(item.get("Layers"), list)
                              for item in matches):
            raise ValueError("cannot bind saved layers to the image")
        names = [name for item in matches for name in item["Layers"]]

    roots = set()
    for name in names:
        if not isinstance(name, str) or name.removeprefix("./") not in layers:
            raise ValueError("unreadable image layer")
        roots.update(layers[name.removeprefix("./")])
    return roots


def main():
    if len(sys.argv) != 2 or not re.fullmatch(r"sha256:[0-9a-f]{64}", sys.argv[1]):
        sys.exit("runtime image data gate: expected an immutable sha256 image ID")
    try:
        roots = data_roots_in_image(sys.stdin.buffer, sys.argv[1])
    except (OSError, EOFError, ValueError, tarfile.TarError):
        sys.exit("runtime image data gate: could not verify the exact saved image layers")
    if roots:
        paths = ", ".join("/" + root for root in sorted(roots))
        sys.exit(f"runtime image data gate: baked data found under {paths} in image layers")


if __name__ == "__main__":
    main()
