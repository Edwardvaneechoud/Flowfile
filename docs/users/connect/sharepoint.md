# SharePoint Online files and lists

Use the **Read from SharePoint** node to read CSV (`.csv`), Excel (`.xls` and `.xlsx`), Parquet (`.parquet`), or JSON (`.json`) files into a flow. For JSON, use a single document containing an array of row objects, not newline-delimited JSON. The same reader also supports SharePoint Lists.

## Before you connect

SharePoint nodes require a protocol v5 worker build that includes the SharePoint operations. If you manage the deployment, keep `FLOWFILE_COMPUTE_PROTOCOL` enabled. Workers that lack these operations cannot run SharePoint nodes, and neither can the legacy worker API.

Flowfile uses a saved app-only connection with a tenant ID, application (client) ID, and either a client secret or certificate. This connection is separate from your Flowfile login. For setup on the Microsoft side, follow Microsoft Learn:

- [Register an application in Microsoft Entra ID](https://learn.microsoft.com/en-us/entra/identity-platform/quickstart-register-app)
- [Add and manage app credentials](https://learn.microsoft.com/en-us/entra/identity-platform/how-to-add-credentials)
- [Configure `Sites.Selected` and grant access to the target site](https://learn.microsoft.com/en-us/graph/permissions-selected-overview)

## Connect and pick a file in Flowfile

Create or manage a saved connection on the **Connections** page under **SharePoint**. You can also create one from the reader's settings. For an app-only connection, have your **Tenant ID**, **Application (client) ID**, and client secret or certificate ready. Ask your Microsoft 365 administrator for access to the target site if you don't manage its permissions. For **Certificate**, select a PEM file containing the certificate and its matching unencrypted RSA private key; register only the public certificate in Entra. For desktop read-only access, see [Microsoft sign-in](#microsoft-sign-in-desktop-only).

1. Add a **Read from SharePoint** node, open its settings, and select your saved connection.
2. Under **Browse SharePoint**, enter the **Site URL** and click **Find libraries**. Choose a **Document library**, navigate to a folder, and select a file. The picker fills in **Drive ID** and **File path**. You can also enter them manually: open **Advanced connection settings** for the drive ID. The file path is relative to the library root.
3. Under **Advanced connection settings**, click **Test connection** to check access to the drive. This does not read the selected file.
4. For Excel, leave **Sheet name** blank to read the first sheet, or enter a sheet name directly. **Refresh File Metadata** checks the selected file without downloading it or discovering new worksheet names. If a saved worksheet is missing, enter an existing name or clear the field, then apply and run again. Flowfile never changes the selection for you.
5. Click **Apply**, then run the flow. Select the reader and check that its output contains the rows you expect before connecting a writer.

You can reuse a saved connection across multiple nodes. Flowfile encrypts the credential and does not include it in the saved flow. In a multi-user deployment, an owner can use **Share** to grant a group access to use the connection without giving members the credential. Choose **Manage** to also allow the group to edit or delete the connection.

Select a saved connection and choose **Edit** to rename it. To use a different saved default site or tenant, create a new connection and authenticate again. After renaming a connection, update flows that reference its old name. If more than one accessible connection has the same name, a fresh run stops rather than choosing one. Rename one of the connections and update the affected flows before running again. **Delete** removes the saved credential and group grants. Flows need an accessible connection for fresh SharePoint reads or writes. Deleting a connection or revoking its grant does not invalidate results already cached by Flowfile; access to those results still follows the existing flow and result permissions.

FlowFrame Python export references the saved connection by name and does not include credentials. Run the exported script in a Flowfile environment that has access to that connection.

Run SharePoint nodes on the canvas before collecting their results in a notebook cell. A notebook cell cannot start a fresh SharePoint run. Use Python code export to generate a standalone script.

When creating a connection, you can set a **Default site URL**. Selecting that connection prefills the picker with its site instead of the deployment default. You can still browse another site by editing the URL; this does not change the saved connection or any previously selected file.

Core also exposes site search through `GET /sharepoint_connections/{connection_id}/sites?search=...`. Microsoft Graph does not support site search with the `Sites.Selected` application permission. For a least-privilege connection, continue to browse by the known Site URL rather than broadening permissions just to search.

## Read a SharePoint list

In the **Read from SharePoint** node, set **Source** to **SharePoint list**. Enter a site URL, click **Find lists**, select a list, and select at least one column. Optionally enter a Graph OData filter expression such as `fields/Quantity gt 0` (without the `$filter=` prefix; use the internal column name). Graph applies the filter using its usual restrictions, including indexed-column requirements. Then click **Apply** and run the flow. List schema is available after execution, not before. The reader requests up to 200 items per page and fails rather than returning partial data if Graph requires more than 10 pages.

## Write a file to a SharePoint document library

Connect **Write to SharePoint** to an upstream node and select a saved app connection with write access to the destination site. If using `Sites.Selected`, grant the app the `write` role on that site. Personal Microsoft sign-in is not supported for writes.

1. Enter the **Site URL**, click **Find libraries**, and select your document library. Open an existing folder and click **Use this folder**, or enter its drive ID and a library-relative path manually.
2. Choose CSV, Excel (`.xlsx`), or Parquet and enter a filename with the matching extension, such as `Reports/output.csv`.
3. Choose **Create** (fails if the file exists), **Overwrite** (replaces the whole file), or **Create a new file with a suffix** (keeps the existing file).
4. **Write output when there are no rows** is off by default. With it off, the writer leaves the destination unchanged. Turn it on to create or replace a zero-row file (with headers for Excel and CSV). **Create** still fails on a name conflict; the suffix option writes a separate file on conflict; **Overwrite** replaces the entire file
5. Click **Apply**, then run the flow. Opening the settings or previewing the node does not upload a file. Larger files use a Microsoft Graph upload session.

In standalone Python, `frame.write_sharepoint("My SharePoint", drive_id="…", file_path="Reports/output.csv", format="csv", conflict_mode="error").collect()` runs the upload using a saved app connection. Python export references the saved connection by name and does not embed its credentials. Shared browser flows show the writer as an unsupported placeholder and cannot upload files.



For [headless or scheduled runs](../deployment/where-flows-run.md), use a saved app-only connection accessible to the account that runs the flow. The runtime needs the corresponding Flowfile credential store; a flow file or exported script alone does not carry credentials. In Docker and other multi-user server deployments, use app-only connections for both reads and writes. A write runs on each execution, so choose a conflict mode appropriate for repeated runs. If Graph denies or throttles an upload, the run fails rather than retrying it automatically.

To try the workflow against Microsoft Graph, use a dedicated non-production site, library, and test connection. Grant only the necessary access, read a known fixture file, then write to a separate test folder and inspect the uploaded contents before removing the test files. Keep connection credentials in the runtime's credential store or project secret configuration, not in fixtures, shell history, or logs.

## Append items to a SharePoint list

In **Write to SharePoint**, select **SharePoint list (append items)**, use a saved app connection with write access, and choose the site and list. Enter a JSON mapping from input column names to the list's internal column names, for example `{"sku": "Title", "quantity": "Quantity"}`. **Show writable columns** displays the internal names. The writer supports text, single-choice, boolean, number, currency, and date/time values. Nulls are omitted; each row needs at least one mapped non-null value.

Each run appends new items; there is no update, overwrite, or deduplication. If Graph rejects a request partway through, Flowfile reports how many items Graph confirmed. Check the list before retrying to avoid duplicates. Opening or previewing the writer does not append items.

## Optional deployment default

Set `FLOWFILE_SHAREPOINT_DEFAULT_SITE_URL` on the Flowfile Core service to prefill the picker's **Site URL** field. Users can edit the prefilled URL. This setting does not grant access, share connections, or retarget saved flows.

The workflow has been verified locally with simulated Microsoft responses. Live tenant access has not yet been verified.

## Microsoft sign-in (desktop only)

For a personal connection, choose **Microsoft sign-in** and enter the tenant and
application IDs. Configure the Entra app as a public client and grant delegated
Microsoft Graph permissions for `Files.Read.All` and `Sites.Read.All`. See
[Microsoft's device code flow documentation](https://learn.microsoft.com/en-us/entra/identity-platform/v2-oauth2-device-code)
for the sign-in flow and tenant requirements.

Open the Microsoft link shown in Flowfile and enter the displayed code. Flowfile
asks you to save the connection after sign-in. It encrypts the refresh token and keeps the connection private. Access is limited to what your Microsoft account can access.


Flowfile does not yet persist replacement refresh tokens issued during token renewal. If the stored token stops working, select the saved connection and choose **Reconnect**. Sign in with the intended Microsoft account and confirm. Existing flows keep the same connection selection. App-only authentication is unaffected.

## Run the opt-in live smoke tests

Use a dedicated **non-production** SharePoint Online site. Create a test Entra app with Microsoft Graph application permission `Sites.Selected`, grant admin consent, and grant the app the `read` role on that site only (`write` if running either write test).

For the CSV read test, create a synthetic file named `flowfile-live-input.csv` in the test library root:

```csv
sku,quantity
A,2
B,5
```

For the list tests, create a dedicated custom list with the default `Title` text column. Index `Title` for the server-side filter, and add two items: `flowfile-live-input` and `flowfile-live-other`. No document library ID is needed for these tests.

Set the following environment variables in the test process:

| Variable | Value |
| --- | --- |
| `FLOWFILE_TEST_SHAREPOINT_ENABLED` | `1` to explicitly opt in |
| `FLOWFILE_TEST_SHAREPOINT_TENANT_ID` | Test Entra directory (tenant) UUID |
| `FLOWFILE_TEST_SHAREPOINT_CLIENT_ID` | Test app (client) UUID |
| `FLOWFILE_TEST_SHAREPOINT_CLIENT_SECRET` | Test app secret value, injected from a secure store |
| `FLOWFILE_TEST_SHAREPOINT_SITE_ID` | Microsoft Graph site ID (`hostname,site UUID,web UUID`) |
| `FLOWFILE_TEST_SHAREPOINT_DRIVE_ID` | Microsoft Graph drive ID of the dedicated test library (CSV tests only) |
| `FLOWFILE_TEST_SHAREPOINT_FILE_WRITE_ENABLED` | `1` to separately opt in to writing a CSV to the test library |
| `FLOWFILE_TEST_SHAREPOINT_LIST_ID` | Microsoft Graph list ID (UUID) of the dedicated test list (list tests only) |
| `FLOWFILE_TEST_SHAREPOINT_APPEND_ENABLED` | `1` to separately opt in to appending an item to the test list |

From the repository root, run:

```bash
poetry run pytest -q -rs --tb=short --show-capture=no -m sharepoint shared/tests/test_sharepoint_live.py
```

Without opt-in, tests skip without contacting Microsoft. A read test skips if required settings are missing; once both the global and individual write opt-ins are set, missing configuration fails that write test before any request. Both CSV tests check that the library belongs to the specified site. The write test uploads a uniquely named CSV, expects `409 Conflict` when it writes different rows to the same path in error-if-exists mode, then downloads the file and checks that the original rows and schema remain. The list read checks the seed item. The filter test sends an OData filter to Graph and checks that only the matching item is returned. The append test compares title counts before and after, expecting exactly one new title and no changes to existing title counts. Avoid other edits to the test list while it runs.

After testing, remove any `flowfile-live-output-<UUID>.csv` files, `flowfile-live-append-<UUID>` items, and other test fixtures. Revoke any temporary site grant or app credential. Do not put the secret in a committed file, shell history, or test report; do not run with `--showlocals`.

These smoke tests exercise the worker's SharePoint connector with app-only client-secret authentication. They do not verify saved connections, full Flowfile runs, other auth methods, or desktop and Docker scheduling.
