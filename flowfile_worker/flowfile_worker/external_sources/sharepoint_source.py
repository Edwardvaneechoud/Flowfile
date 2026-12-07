"""Worker-side file reads from SharePoint Online via Microsoft Graph."""

from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory

import fastexcel
import httpx
import polars as pl
from cryptography.fernet import InvalidToken

from flowfile_worker.create import FileType, table_creator_factory_method
from flowfile_worker.create.models import InputCsvTable, InputExcelTable, ReceivedTable
from flowfile_worker.secrets import decrypt_secret
from shared.sharepoint import (
    SharePointListSource,
    SharePointReadError,
    SharePointReadSettings,
    acquire_token,
    download_file,
    graph_listing,
    is_file_glob,
)

FILE_DOWNLOAD_LIMIT = 64 * 1024 * 1024


def _http_client() -> httpx.Client:
    return httpx.Client(timeout=30)


def read_saved_file(settings: SharePointReadSettings) -> pl.DataFrame:
    try:
        credential = decrypt_secret(settings.client_secret_encrypted)
    except (InvalidToken, ValueError):
        raise SharePointReadError("SharePoint connection credentials are unavailable.") from None

    with _http_client() as client:
        if settings.list_source is not None:

            token = acquire_token(
                client, str(settings.tenant_id), str(settings.client_id), credential.get_secret_value(),
                auth_method=settings.auth_method,
            )
            return _read_list(client, token, settings.list_source)
        return read_file(
            client,
            str(settings.tenant_id),
            str(settings.client_id),
            credential.get_secret_value(),
            settings.drive_id,
            settings.file_path,
            settings.sheet_name,
            csv_delimiter=settings.csv_delimiter,
            auth_method=settings.auth_method,
        )


def _read_list(client: httpx.Client, token: str, source: SharePointListSource) -> pl.DataFrame:
    columns = dict.fromkeys(source.columns)
    params = {"$expand": f"fields($select={','.join(columns)})", "$top": "200"}
    if source.odata_filter:
        params["$filter"] = source.odata_filter
    path = f"/v1.0/sites/{source.site_id}/lists/{source.list_id}/items"
    rows = []
    for item in graph_listing(client, path, None, token, "SharePoint list read", **params):
        fields = item.get("fields")
        if not isinstance(fields, dict):
            raise SharePointReadError("SharePoint returned invalid list fields.")
        rows.append({name: fields.get(name) for name in columns})
    try:
        if not rows:
            return pl.DataFrame(schema=dict.fromkeys(columns, pl.Null))
        return pl.from_dicts(rows, infer_schema_length=None)
    except (pl.exceptions.PolarsError, TypeError, ValueError, OverflowError):
        raise SharePointReadError("SharePoint returned unsupported list field values.") from None


def read_file(
    client: httpx.Client,
    tenant_id: str,
    client_id: str,
    client_secret: str,
    drive_id: str,
    file_path: str,
    sheet_name: str | None = None,
    *,
    csv_delimiter: str = ",",
    auth_method: str = "client_secret",
) -> pl.DataFrame:
    parts = file_path.strip("/").split("/")
    if not drive_id or drive_id in {".", ".."} or any(
        part in {"", ".", ".."} or "\\" in part or "\0" in part for part in parts
    ):
        raise SharePointReadError("A valid SharePoint drive ID and file path are required.")

    _, separator, extension = parts[-1].lower().rpartition(".")
    is_excel = extension in {"xls", "xlsx"}
    readers = {"csv", "parquet", "json"}
    if not separator or (not is_excel and extension not in readers):
        raise SharePointReadError("SharePoint reads support only .csv, .xls, .xlsx, .parquet, and .json files.")
    if sheet_name is not None and not is_excel:
        raise SharePointReadError("Worksheet selection is only supported for .xls and .xlsx files.")


    if is_file_glob(file_path):
        raise SharePointReadError("Select a single SharePoint file; wildcards are not supported.")
    token = acquire_token(client, tenant_id, client_id, client_secret, auth_method=auth_method)
    content = download_file(
        client, token, drive_id, parts, limit=FILE_DOWNLOAD_LIMIT,
        limit_message=f"The SharePoint read exceeds the download size limit ({FILE_DOWNLOAD_LIMIT:,} bytes).",
    )
    return _parse_file(BytesIO(content), extension, sheet_name, csv_delimiter)


def _parse_file(
    source: BytesIO, extension: str, sheet_name: str | None, csv_delimiter: str
) -> pl.DataFrame:
    if extension in {"xls", "xlsx"}:
        try:
            names = fastexcel.read_excel(source.getvalue()).sheet_names if sheet_name else None
            if sheet_name is not None and names is not None and sheet_name not in names:
                raise SharePointReadError(
                    "The selected SharePoint worksheet is missing. "
                    "Enter an existing sheet name or clear Sheet name to use the first sheet, then run again."
                )
            if extension == "xls":
                # The shared reader's openpyxl header handling cannot open binary .xls workbooks.
                frame = pl.read_excel(source, engine="calamine", sheet_name=sheet_name, raise_if_empty=False)
            else:
                frame = _read_with_file_reader(source, extension, "excel", InputExcelTable(sheet_name=sheet_name))
        except SharePointReadError:
            raise
        except Exception:
            # Engine errors can carry workbook data; expose only the stable message.
            raise SharePointReadError("The SharePoint workbook or requested worksheet could not be read.") from None
        return frame
    try:
        if extension == "json":
            return pl.read_json(source)
        settings = InputCsvTable(delimiter=csv_delimiter) if extension == "csv" else None
        return _read_with_file_reader(source, extension, "csv" if extension == "csv" else "parquet", settings)
    except (pl.exceptions.PolarsError, ValueError):
        raise SharePointReadError(f"The SharePoint file could not be parsed as {extension.upper()}.") from None


def _read_with_file_reader(
    source: BytesIO, extension: str, file_type: FileType, settings: InputCsvTable | InputExcelTable | None
) -> pl.DataFrame:
    with TemporaryDirectory(prefix="flowfile-sharepoint-") as directory:
        path = Path(directory) / f"input.{extension}"
        path.write_bytes(source.getbuffer())
        table = ReceivedTable.create_from_path(str(path), file_type)
        table.abs_file_path = str(path)
        if settings is not None:
            table.table_settings = settings
        result = table_creator_factory_method(file_type)(table)
        # Lazy readers still need the temporary file until collection finishes.
        return result.collect() if isinstance(result, pl.LazyFrame) else result
