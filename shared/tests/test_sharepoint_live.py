"""Opt-in smoke tests against a dedicated SharePoint Online test site."""

import os
from collections import Counter
from urllib.parse import quote
from uuid import UUID, uuid4

import httpx
import polars as pl
import pytest

from flowfile_worker.external_sources.sharepoint_source import _read_list, read_file
from flowfile_worker.external_sources.sharepoint_writer import write_file, write_list
from shared.sharepoint import (
    SharePointListSource,
    SharePointListTarget,
    SharePointReadError,
    acquire_token,
    graph_listing,
)

pytestmark = pytest.mark.sharepoint

_PREFIX = "FLOWFILE_TEST_SHAREPOINT_"
_SEED_TITLE = "flowfile-live-input"
_NONMATCHING_TITLE = "flowfile-live-other"


def _target_setting(name, *, fail_if_missing=False):
    value = os.environ.get(f"{_PREFIX}{name}", "")
    if not value.strip():
        message = f"Set {_PREFIX}{name} to configure the SharePoint live test target"
        if fail_if_missing:
            pytest.fail(message, pytrace=False)
        pytest.skip(message)
    return value


def _live_settings(*, write_opt_in=None):
    if os.environ.get(f"{_PREFIX}ENABLED") != "1":
        pytest.skip(f"Set {_PREFIX}ENABLED=1 to opt in to a dedicated non-production test site")
    if write_opt_in and os.environ.get(f"{_PREFIX}{write_opt_in}") != "1":
        pytest.skip(f"Set {_PREFIX}{write_opt_in}=1 to opt in to this write test")

    required = ("TENANT_ID", "CLIENT_ID", "CLIENT_SECRET", "SITE_ID")
    values = [os.environ.get(f"{_PREFIX}{name}", "") for name in required]
    missing = [f"{_PREFIX}{name}" for name, value in zip(required, values, strict=True) if not value.strip()]
    if missing:
        message = f"SharePoint live test configuration is incomplete: {', '.join(missing)}"
        if write_opt_in:
            pytest.fail(message, pytrace=False)
        pytest.skip(message)

    tenant_id, client_id, _, site_id = values
    try:
        UUID(tenant_id)
        UUID(client_id)
        host, site, web = site_id.split(",")
        if not host.endswith(".sharepoint.com"):
            raise ValueError
        UUID(site)
        UUID(web)
    except ValueError:
        pytest.fail("Expected Entra UUIDs and a Graph site ID (hostname,site UUID,web UUID)", pytrace=False)
    return values


def _check_test_drive(client, token, site_id, drive_id):
    drives = graph_listing(
        client, f"/v1.0/sites/{quote(site_id, safe=',')}/drives", "id", token, "SharePoint test library listing"
    )
    if not any(drive.get("id") == drive_id for drive in drives):
        pytest.fail("Configured test drive is not a library on the configured site", pytrace=False)


def test_read_known_csv_from_dedicated_sharepoint_library():
    tenant_id, client_id, credential, site_id = _live_settings()
    drive_id = _target_setting("DRIVE_ID")
    with httpx.Client(timeout=30) as client:
        token = acquire_token(client, tenant_id, client_id, credential)
        _check_test_drive(client, token, site_id, drive_id)
        data = read_file(client, tenant_id, client_id, credential, drive_id, "flowfile-live-input.csv")

    assert data.schema == {"sku": pl.String, "quantity": pl.Int64}
    assert data.to_dicts() == [{"sku": "A", "quantity": 2}, {"sku": "B", "quantity": 5}]


def test_write_csv_and_reject_conflict_in_dedicated_sharepoint_library():
    tenant_id, client_id, credential, site_id = _live_settings(write_opt_in="FILE_WRITE_ENABLED")
    drive_id = _target_setting("DRIVE_ID", fail_if_missing=True)
    path = f"flowfile-live-output-{uuid4()}.csv"
    expected = pl.DataFrame({"sku": ["A", "B"], "quantity": [2, 5]})
    with httpx.Client(timeout=30) as client:
        token = acquire_token(client, tenant_id, client_id, credential)
        _check_test_drive(client, token, site_id, drive_id)
        write_file(client, token, expected.lazy(), drive_id, path, "csv", "error")
        replacement = pl.LazyFrame({"sku": ["replacement"], "quantity": [99]})
        with pytest.raises(SharePointReadError, match=r"SharePoint upload (session|chunk) failed \(HTTP 409\)"):
            write_file(client, token, replacement, drive_id, path, "csv", "error")
        actual = read_file(client, tenant_id, client_id, credential, drive_id, path)

    assert actual.schema == expected.schema
    assert actual.to_dicts() == expected.to_dicts()


def _list_source(site_id, *, fail_if_missing=False):
    list_id = _target_setting("LIST_ID", fail_if_missing=fail_if_missing)
    try:
        list_id = str(UUID(list_id))
    except ValueError:
        pytest.fail("Expected a Microsoft Graph list ID (UUID)", pytrace=False)
    return SharePointListSource(site_id=site_id, list_id=list_id, columns=["Title"])


def test_read_known_item_from_dedicated_sharepoint_list():
    tenant_id, client_id, credential, site_id = _live_settings()
    list_source = _list_source(site_id)
    with httpx.Client(timeout=30) as client:
        token = acquire_token(client, tenant_id, client_id, credential)
        data = _read_list(client, token, list_source)

    assert data.schema == {"Title": pl.String}
    assert data.filter(pl.col("Title") == _SEED_TITLE).to_dicts() == [{"Title": _SEED_TITLE}]


def test_filter_items_in_dedicated_sharepoint_list():
    tenant_id, client_id, credential, site_id = _live_settings()
    list_source = _list_source(site_id)
    filtered_source = list_source.model_copy(update={"odata_filter": f"fields/Title eq '{_SEED_TITLE}'"})
    with httpx.Client(timeout=30) as client:
        token = acquire_token(client, tenant_id, client_id, credential)
        unfiltered = _read_list(client, token, list_source)
        assert _NONMATCHING_TITLE in unfiltered["Title"].to_list(), f"Seed {_NONMATCHING_TITLE} before filtering"
        filtered = _read_list(client, token, filtered_source)

    assert filtered.schema == {"Title": pl.String}
    assert filtered.to_dicts() == [{"Title": _SEED_TITLE}]


def test_append_item_to_dedicated_sharepoint_list():
    tenant_id, client_id, credential, site_id = _live_settings(write_opt_in="APPEND_ENABLED")
    list_source = _list_source(site_id, fail_if_missing=True)
    title = f"flowfile-live-append-{uuid4()}"
    target = SharePointListTarget(
        site_id=list_source.site_id, list_id=list_source.list_id, column_mapping={"sku": "Title"}
    )
    with httpx.Client(timeout=30) as client:
        token = acquire_token(client, tenant_id, client_id, credential)
        before = _read_list(client, token, list_source)
        expected = Counter(before["Title"].to_list())
        assert expected[_SEED_TITLE] == 1
        write_list(client, token, pl.LazyFrame({"sku": [title]}), target)
        after = _read_list(client, token, list_source)

    expected[title] += 1
    assert Counter(after["Title"].to_list()) == expected
