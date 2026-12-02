"""One reading of S3 storage options for the embedded-engine paths (s3fs, DuckDB).

Storage options use delta-rs key names (``aws_access_key_id``, ``aws_region``,
``aws_endpoint_url``, ``aws_allow_http``, ...); the s3fs spellings ``key``/``secret``/``token``
and ``profile`` are accepted too. Keys are case-insensitive.
"""

import os
from typing import Any, Dict, Mapping, Optional
from urllib.parse import urlparse

S3_SCHEMES = ("s3", "s3a")

_KEYS = {
    "key_id": ("aws_access_key_id", "access_key_id", "key"),
    "secret": ("aws_secret_access_key", "secret_access_key", "secret"),
    "token": ("aws_session_token", "session_token", "aws_token", "token"),
    "region": ("aws_region", "region", "aws_default_region"),
    "endpoint": ("aws_endpoint_url", "aws_endpoint", "endpoint_url", "endpoint"),
    "allow_http": ("aws_allow_http", "allow_http"),
    "profile": ("aws_profile", "profile"),
    "virtual_hosted": ("aws_virtual_hosted_style_request", "virtual_hosted_style_request"),
    "skip_signature": ("aws_skip_signature", "skip_signature"),
}
#: s3fs boolean arguments; string values (JSON/env-built options) are coerced.
_S3FS_BOOLEANS = {"anon", "use_ssl", "requester_pays", "version_aware", "skip_instance_cache", "use_listings_cache"}
#: Other delta-rs/object_store options that are not s3fs arguments (dropped for s3fs).
_OBJECT_STORE_ONLY = {"allow_invalid_certificates", "timeout", "connect_timeout", "conditional_put",
                      "unsigned_payload", "checksum", "imdsv1_fallback"}  # fmt: skip
#: Every key this module understands (lower-case); others are delta-rs/engine specific.
KNOWN_KEYS = {name for names in _KEYS.values() for name in names}


def _truthy(value: Any) -> bool:
    return str(value).strip().lower() in ("1", "true", "yes", "on")


def s3_settings(storage_options: Optional[Mapping[str, Any]]) -> Dict[str, Any]:
    """Normalized S3 settings: key_id, secret, token, region, endpoint (with a scheme), allow_http, profile."""
    options = {str(k).lower(): v for k, v in (storage_options or {}).items() if v not in (None, "")}

    def first(name: str) -> Optional[str]:
        return next((str(options[key]) for key in _KEYS[name] if key in options), None)

    allow_http = _truthy(first("allow_http") or "")
    endpoint = first("endpoint")
    if endpoint and "://" not in endpoint:
        # A bare host[:port]: the scheme follows aws_allow_http (http) or defaults to https.
        endpoint = ("http://" if allow_http else "https://") + endpoint
    if endpoint and endpoint.lower().startswith("http://"):
        allow_http = True
    return {
        "key_id": first("key_id"),
        "secret": first("secret"),
        "token": first("token"),
        # Like delta-rs, fall back to the environment's region when the options carry none.
        "region": first("region") or os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION"),
        "endpoint": endpoint,
        "virtual_hosted": _truthy(first("virtual_hosted") or ""),
        "skip_signature": _truthy(first("skip_signature") or ""),
        "allow_http": allow_http,
        "profile": first("profile"),
    }


def is_s3(uri: Optional[str]) -> bool:
    return bool(uri) and urlparse(uri).scheme in S3_SCHEMES


def s3fs_options(storage_options: Optional[Mapping[str, Any]]) -> Dict[str, Any]:
    """s3fs keyword arguments. Unknown delta-rs/AWS-style keys are dropped, never passed on."""
    settings = s3_settings(storage_options)
    kwargs: Dict[str, Any] = {}
    if settings["key_id"] and settings["secret"]:
        kwargs.update(key=settings["key_id"], secret=settings["secret"])
        if settings["token"]:
            kwargs["token"] = settings["token"]
    if settings["profile"]:
        kwargs["profile"] = settings["profile"]
    if settings["skip_signature"]:
        kwargs["anon"] = True
    client: Dict[str, Any] = dict((storage_options or {}).get("client_kwargs") or {})
    if settings["region"]:
        client["region_name"] = settings["region"]
    if settings["endpoint"]:
        client["endpoint_url"] = settings["endpoint"]
    if client:
        kwargs["client_kwargs"] = client
    # Other lower-case s3fs arguments (anon, use_ssl, config_kwargs, ...) pass through; upper-case
    # or aws_-prefixed keys are delta-rs/environment options s3fs would silently ignore.
    for name, value in (storage_options or {}).items():
        lowered = str(name).lower()
        if lowered in KNOWN_KEYS or lowered == "client_kwargs":
            continue
        if str(name) != lowered or lowered.startswith("aws_") or lowered in _OBJECT_STORE_ONLY:
            continue
        kwargs[name] = _truthy(value) if lowered in _S3FS_BOOLEANS and isinstance(value, str) else value
    if settings["skip_signature"]:
        kwargs["anon"] = True  # takes precedence over a passed-through anon
    return kwargs


def _sql_string(value: Any) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def duckdb_s3_secret_sql(
    storage_options: Optional[Mapping[str, Any]], scope: Optional[str] = None, name: str = "lakebench_s3"
) -> str:
    """``CREATE SECRET`` for DuckDB's S3 access (keys, else the AWS credential chain).

    ``scope`` (e.g. ``s3://bucket``) limits the secret to that prefix, so reads of other buckets
    keep DuckDB's defaults instead of this endpoint/credentials.
    """
    settings = s3_settings(storage_options)
    parts = ["TYPE S3"]
    if scope:
        parts.append(f"SCOPE {_sql_string(scope)}")
    if settings["skip_signature"]:
        pass  # public data: no credentials
    elif settings["key_id"] and settings["secret"]:
        parts += [f"KEY_ID {_sql_string(settings['key_id'])}", f"SECRET {_sql_string(settings['secret'])}"]
        if settings["token"]:
            parts.append(f"SESSION_TOKEN {_sql_string(settings['token'])}")
    else:
        # VALIDATION 'none': the chain is resolved when data is read, so building the engine does
        # not fail where credentials only exist at query time (or the data is public).
        parts += ["PROVIDER credential_chain", "VALIDATION 'none'"]
        if settings["profile"]:
            parts.append(f"PROFILE {_sql_string(settings['profile'])}")
    if settings["region"]:
        parts.append(f"REGION {_sql_string(settings['region'])}")
    if settings["endpoint"]:
        parsed = urlparse(settings["endpoint"])
        if parsed.path.strip("/"):
            raise ValueError(f"DuckDB S3 endpoints cannot carry a path: {settings['endpoint']!r}")
        parts += [
            f"ENDPOINT {_sql_string(parsed.netloc)}",
            f"URL_STYLE '{'vhost' if settings['virtual_hosted'] else 'path'}'",
            f"USE_SSL {'false' if settings['allow_http'] else 'true'}",
        ]
    return f"CREATE OR REPLACE SECRET {name} (" + ", ".join(parts) + ");"
