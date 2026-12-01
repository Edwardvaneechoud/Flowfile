"""The URL a recipient downloads one data file of a shared table from.

A table on local disk gets a signed URL on core's own protocol route (``file_tokens``). A table on S3 gets an S3
presigned URL signed with the access key held by the catalog's storage connection. A table on ADLS gets a read-only
SAS for the one blob, signed with the connection's account key. A connection signing in with a SAS token of its own
cannot sign here: appending that token would hand recipients the connection's own rights, scope and expiry. Nor can
a connection that runs as this server's identity (``sharing.SERVER_IDENTITY_AUTH_METHODS``, judged by its method
since ``aws-cli`` and ``iam_role`` fill in keys that are the server's), or GCS: :func:`signing_refusal` refuses such
a table, so no link is ever signed with the server's ambient credentials or carries a connection's token.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import quote

from flowfile_core.auth.sharing import SERVER_IDENTITY_AUTH_METHODS
from flowfile_core.catalog.storage_backend import CatalogStorageTarget
from flowfile_core.delta_sharing import file_tokens
from shared.cloud_storage.storage_options import build_s3_client
from shared.cloud_storage.uri import parse_uri, storage_type_for_uri
from shared.path_utils import contained_path

FILES_ROUTE = "files"

_KEYLESS = (
    "Its catalog's storage connection holds no access key of its own, so Flowfile cannot hand out "
    "download links for it."
)
_ADLS_SAS = (
    "Its catalog's storage connection signs in with a SAS token, which would reach recipients as it is, with all its "
    "rights and its own expiry. Use a connection with the account key, which signs a read-only link per file."
)


def signing_refusal(target: CatalogStorageTarget, table_path: str) -> str | None:
    """Why file URLs cannot be signed for a table at *table_path*, or ``None`` when they can."""
    if not target.is_cloud:
        return None
    # The method, not the options: aws-cli and iam_role fill in keys that are the server's own.
    auth_method = target.worker_interface.auth_method if target.worker_interface else None
    if auth_method is None or auth_method in SERVER_IDENTITY_AUTH_METHODS:
        return _KEYLESS
    options = target.storage_options
    kind = storage_type_for_uri(table_path)
    if kind == "s3":
        return None if options.get("aws_access_key_id") and options.get("aws_secret_access_key") else _KEYLESS
    if kind == "adls":
        if options.get("account_key"):
            return None
        return _ADLS_SAS if options.get("sas_token") else _KEYLESS
    if kind == "gcs":
        return "Tables on Google Cloud Storage cannot be shared yet."
    return "Its storage location cannot hand out download links."


def _join_key(prefix: str, rel_path: str) -> str:
    return f"{prefix.rstrip('/')}/{rel_path}" if prefix else rel_path


def _s3_url(target: CatalogStorageTarget, table_path: str, rel_path: str, ttl: int) -> str:
    parsed = parse_uri(table_path)
    client = build_s3_client(target.storage_options, path_style=True, signature_version="s3v4")
    return client.generate_presigned_url(
        "get_object",
        Params={"Bucket": parsed.container, "Key": _join_key(parsed.key, rel_path)},
        ExpiresIn=ttl,
    )


def _adls_parts(table_path: str, options: dict[str, str]) -> tuple[str, str, str]:
    """``(account, container, blob prefix)`` of an ``az://``/``abfs(s)://`` table path."""
    parsed = parse_uri(table_path)
    container, _, host = parsed.container.partition("@")
    account = host.split(".", 1)[0] if host else options.get("account_name", "")
    if not account:
        raise ValueError("The table's storage connection names no Azure account.")
    return account, container, parsed.key


def _adls_url(target: CatalogStorageTarget, table_path: str, rel_path: str, expires: datetime) -> str:
    from azure.storage.blob import BlobSasPermissions, generate_blob_sas

    options = target.storage_options
    account, container, prefix = _adls_parts(table_path, options)
    blob = _join_key(prefix, rel_path)
    endpoint = options.get("azure_storage_endpoint") or f"https://{account}.blob.core.windows.net"
    if not options.get("account_key"):
        raise ValueError(_ADLS_SAS if options.get("sas_token") else _KEYLESS)
    sas = generate_blob_sas(
        account_name=account,
        container_name=container,
        blob_name=blob,
        account_key=options["account_key"],
        permission=BlobSasPermissions(read=True),
        expiry=expires,
    )
    return f"{endpoint.rstrip('/')}/{container}/{quote(blob)}?{sas}"


def file_url(
    *,
    target: CatalogStorageTarget,
    table_path: str,
    rel_path: str,
    share_table_id: int | None,
    protocol_base_url: str,
    ttl: int,
    now: float,
) -> tuple[str, int]:
    """``(url, expiration in epoch milliseconds)`` for one file of a shared table."""
    expires_at = int(now) + ttl
    if not target.is_cloud:
        if share_table_id is None:
            raise ValueError("A table on local disk gets file URLs only as a table of a share.")
        token = file_tokens.mint(share_table_id, rel_path, table_path, expires_at)
        return f"{protocol_base_url.rstrip('/')}/{FILES_ROUTE}/{token}", expires_at * 1000
    refusal = signing_refusal(target, table_path)
    if refusal is not None:
        raise ValueError(refusal)
    kind = storage_type_for_uri(table_path)
    if kind == "s3":
        return _s3_url(target, table_path, rel_path, ttl), expires_at * 1000
    return _adls_url(target, table_path, rel_path, datetime.fromtimestamp(expires_at, UTC)), expires_at * 1000


def local_file(table_path: str, rel_path: str) -> Path | None:
    """The file *rel_path* names inside the table directory, or ``None`` when it would leave the directory."""
    if not rel_path or rel_path.startswith(("/", "\\")) or "\x00" in rel_path:
        return None
    resolved = contained_path(table_path, os.path.join(table_path, rel_path))
    if resolved is None or resolved == os.path.realpath(table_path) or not os.path.isfile(resolved):
        return None
    return Path(resolved)
