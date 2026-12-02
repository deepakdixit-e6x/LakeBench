"""File stores addressed by URI: local paths (or ``file://``) and ``s3://`` (ADR-0004).

One ``storage_options`` mapping, using delta-rs key names, configures both reading
(``pyarrow.fs``) and Delta writing (delta-rs). Without credentials the default AWS chain
applies. Other schemes are passed to ``pyarrow.fs.FileSystem.from_uri`` unchanged.
"""

from __future__ import annotations

import os
import posixpath
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple
from urllib.parse import urlparse

S3_SCHEMES = ("s3", "s3a")

#: Accepted spellings (lower-cased) of the options the S3 reader understands.
_S3_KEYS = {
    "access_key": ("aws_access_key_id", "access_key_id"),
    "secret_key": ("aws_secret_access_key", "secret_access_key"),
    "session_token": ("aws_session_token", "session_token", "aws_token", "token"),
    "region": ("aws_region", "region", "aws_default_region"),
    "endpoint": ("aws_endpoint_url", "aws_endpoint", "endpoint_url", "endpoint"),
    "allow_http": ("aws_allow_http", "allow_http"),
}


def scheme(uri: str) -> str:
    """``""`` for local paths (including Windows drive paths), else the lower-case URI scheme."""
    uri = os.fspath(uri)
    if "://" not in uri:
        return ""
    return urlparse(uri).scheme.lower()


def is_local(uri: str) -> bool:
    return scheme(uri) in ("", "file")


def local_path(uri: str) -> str:
    uri = os.fspath(uri)
    if scheme(uri) == "file":
        from urllib.request import url2pathname

        parsed = urlparse(uri)
        return url2pathname(f"//{parsed.netloc}{parsed.path}" if parsed.netloc else parsed.path)
    return os.path.abspath(uri)


def join(uri: str, *parts: str) -> str:
    """Joins path segments onto a local path or URI."""
    uri = os.fspath(uri)
    if is_local(uri):
        return os.path.join(local_path(uri), *parts)
    return posixpath.join(uri.rstrip("/"), *parts)


def _option(options: Mapping[str, Any], key: str) -> Optional[str]:
    lowered = {str(name).lower(): value for name, value in options.items()}
    for name in _S3_KEYS[key]:
        if lowered.get(name) not in (None, ""):
            return str(lowered[name])
    return None


def _truthy(value: Optional[str]) -> bool:
    return str(value).strip().lower() in ("1", "true", "yes", "on")


def filesystem(uri: str, storage_options: Optional[Mapping[str, Any]] = None) -> Tuple[Any, str]:
    """``(pyarrow FileSystem, path within it)`` for ``uri``."""
    import pyarrow.fs as pafs

    options = dict(storage_options or {})
    kind = scheme(uri)
    if kind in ("", "file"):
        return pafs.LocalFileSystem(), local_path(uri)
    if kind in S3_SCHEMES:
        parsed = urlparse(uri)
        kwargs: Dict[str, Any] = {}
        access_key, secret_key = _option(options, "access_key"), _option(options, "secret_key")
        if access_key and secret_key:
            kwargs.update(access_key=access_key, secret_key=secret_key)
            token = _option(options, "session_token")
            if token:
                kwargs["session_token"] = token
        region = _option(options, "region")
        endpoint = _option(options, "endpoint")
        if not region and not endpoint and parsed.netloc:
            # S3FileSystem() does not look up the bucket's region (only from_uri does).
            try:
                region = pafs.resolve_s3_region(parsed.netloc)
            except Exception:  # unreachable or forbidden: fall back to the SDK default
                region = None
        if region:
            kwargs["region"] = region
        if endpoint:
            endpoint_url = urlparse(endpoint if "://" in endpoint else f"https://{endpoint}")
            kwargs["endpoint_override"] = endpoint_url.netloc
            kwargs["scheme"] = endpoint_url.scheme or "https"
            if endpoint_url.scheme == "http" and not _truthy(_option(options, "allow_http")):
                raise ValueError("An http:// S3 endpoint needs storage option aws_allow_http=true.")
        return pafs.S3FileSystem(**kwargs), f"{parsed.netloc}{parsed.path}".rstrip("/")
    if options:
        raise ValueError(
            f"storage_options are supported for local and s3:// locations only; for {kind}:// "
            "use ambient credentials (no storage_options)."
        )
    filesystem_, path = pafs.FileSystem.from_uri(uri)
    return filesystem_, path


def delta_storage_options(uri: str, storage_options: Optional[Mapping[str, Any]] = None) -> Dict[str, str]:
    """delta-rs options for writing ``uri``: the caller's, plus single-writer S3 defaults (ADR-0004 §4)."""
    options = {str(key): str(value) for key, value in (storage_options or {}).items()}
    if scheme(uri) in S3_SCHEMES:
        lowered = {key.lower() for key in options}
        has_locking = bool(lowered & {"aws_s3_locking_provider", "conditional_put", "aws_conditional_put"})
        if not has_locking and "aws_s3_allow_unsafe_rename" not in lowered:
            # One loader process writes each table once; no concurrent writer to race.
            options["AWS_S3_ALLOW_UNSAFE_RENAME"] = "true"
    return options


def list_files(fs: Any, root: str, suffixes: Sequence[str]) -> List[str]:
    """Files under ``root`` (recursive) ending in one of ``suffixes``, skipping hidden and ``_`` entries."""
    import pyarrow.fs as pafs

    info = fs.get_file_info(root)
    if info.type == pafs.FileType.NotFound:
        return []
    if info.type == pafs.FileType.File:
        return [root] if root.endswith(tuple(suffixes)) else []
    selector = pafs.FileSelector(root, recursive=True)
    found = []
    for entry in fs.get_file_info(selector):
        if entry.type != pafs.FileType.File:
            continue
        relative = entry.path[len(root.rstrip("/")) :].lstrip("/")
        if any(part.startswith((".", "_")) for part in relative.split("/")):
            continue
        if entry.path.endswith(tuple(suffixes)):
            found.append(entry.path)
    return sorted(found)


def exists(fs: Any, path: str) -> bool:
    import pyarrow.fs as pafs

    return fs.get_file_info(path).type != pafs.FileType.NotFound
