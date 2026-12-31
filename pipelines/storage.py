"""Where the pipeline keeps its files, chosen by the settings of the collector.

WWDM_STORAGE_BACKEND=s3 reads Bronze from WWDM_S3_BUCKET and keeps published batches
under lake/{batch_id}/ of the same bucket. Anything unset or "filesystem" means local
directories, and then nothing in this module opens a connection.

A failed request raises StorageError. Only an object that does not exist is missing.
"""

import json
import os
import shutil
from functools import lru_cache
from pathlib import Path

MANIFEST_FILE = "manifest.json"
_CHUNK = 8 << 20


class StorageError(Exception):
    """S3 is not configured or a request failed. Has no object names or URLs."""


def uses_s3():
    backend = os.environ.get("WWDM_STORAGE_BACKEND") or "filesystem"
    if backend not in ("filesystem", "s3"):
        raise StorageError("WWDM_STORAGE_BACKEND must be filesystem or s3")
    return backend == "s3"


def _setting(name):
    value = os.environ.get("WWDM_S3_" + name)
    if not value:
        raise StorageError(f"WWDM_S3_{name} is not set")
    return value


@lru_cache(maxsize=1)
def _client():
    """Opened on first use, so every Spark worker process has its own."""
    from pyarrow.fs import S3FileSystem  # only in the integration image

    scheme, separator, host = _setting("ENDPOINT").rstrip("/").partition("://")
    if not separator or scheme not in ("http", "https"):
        raise StorageError("WWDM_S3_ENDPOINT must be an http or https URL")
    return S3FileSystem(
        access_key=_setting("ACCESS_KEY"), secret_key=_setting("SECRET_KEY"),
        region=_setting("REGION"), scheme=scheme, endpoint_override=host,
        connect_timeout=10, request_timeout=60)


def _path(key):
    return _setting("BUCKET") + "/" + key


def read(key):
    """Bytes of an object, None if there is no such object."""
    try:
        with _client().open_input_stream(_path(key)) as stream:
            return stream.read()
    except FileNotFoundError:
        return None
    except OSError:
        raise StorageError("S3 read failed") from None


def names(prefix):
    """Paths of all objects below prefix, relative to it."""
    from pyarrow.fs import FileSelector, FileType

    root = _path(prefix)
    try:
        found = _client().get_file_info(
            FileSelector(root, recursive=True, allow_not_found=True))
    except OSError:
        raise StorageError("S3 list failed") from None
    return sorted(info.path[len(root) + 1:] for info in found
                  if info.type == FileType.File)


def _batch_key(batch_id, name):
    return f"lake/{batch_id}/{name}"


def _tables(manifest):
    return {table: (entry["rows"], entry["digest"])
            for table, entry in manifest["tables"].items()}


def upload_batch(batch_path, batch_id):
    """Copy a published batch to S3, manifest last. Return False if it was there.

    A batch without its manifest is an interrupted upload and is replaced. A complete
    one is never changed.
    """
    root = Path(batch_path)
    raw = (root / MANIFEST_FILE).read_bytes()
    manifest = json.loads(raw)
    existing = read(_batch_key(batch_id, MANIFEST_FILE))
    if existing is not None:
        if _tables(json.loads(existing)) != _tables(manifest):
            raise StorageError("a different batch with this ID already exists")
        return False
    client = _client()
    try:
        client.delete_dir_contents(_path(f"lake/{batch_id}"), missing_dir_ok=True)
        for name in sorted(manifest["files"]):
            with open(root / name, "rb") as source, \
                    client.open_output_stream(_path(_batch_key(batch_id, name))) as target:
                shutil.copyfileobj(source, target, _CHUNK)
        with client.open_output_stream(
                _path(_batch_key(batch_id, MANIFEST_FILE))) as target:
            target.write(raw)
    except OSError:
        raise StorageError("S3 upload failed") from None
    return True


def download_batch(batch_id, target):
    """Copy a complete batch to the new directory target, for load_batch to verify."""
    raw = read(_batch_key(batch_id, MANIFEST_FILE))
    if raw is None:
        raise StorageError("no complete batch with this ID")
    root = Path(target)
    root.mkdir(parents=True)
    client = _client()
    try:
        for name in json.loads(raw)["files"]:
            path = root / name
            if ".." in path.parts or not path.is_relative_to(root):
                raise StorageError("unsafe file name in the batch manifest")
            path.parent.mkdir(parents=True, exist_ok=True)
            with client.open_input_stream(_path(_batch_key(batch_id, name))) as source, \
                    open(path, "wb") as file:
                shutil.copyfileobj(source, file, _CHUNK)
    except OSError:
        raise StorageError("batch download failed") from None
    (root / MANIFEST_FILE).write_bytes(raw)
    return root
