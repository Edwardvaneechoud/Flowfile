# Settings

Configure Flowfile's appearance and behavior.

## The side menu

The menu on the left lists one page per row, grouped in sections. A page with sub-pages shows them as tabs at its top.

The bar across the top of the window holds the menu button, search, and the **Page info**, **Feedback** and **Help & more** buttons. The menu button folds the menu to one icon per section; pointing at a section's icon lists its pages, and clicking the icon opens the first. Drag the menu's right edge to make it wider or narrower, or far to the left to fold it; a double-click on the edge restores the default width. The browser remembers both choices. A narrow window always shows the icons; in a phone-width window the menu stays off the page until the menu button opens it over the page.

| Section | Row | Opens |
|---------|-----|-------|
| | Home, Designer | The start page and the flow designer. |
| **Catalog** | Catalog, SQL, Notebook, Dashboards | The [Catalog](catalog/index.md) on that tab. **Favorites** is a tab of the Catalog page. |
| **Operate** | Run History, Schedules, Alerts, APIs | The catalog's run history, [schedules](catalog/schedules.md), [alerts](catalog/alerts.md) and [published APIs](catalog/flow-api.md). |
| **Extend** | Node Designer, Custom Nodes, Community Nodes | [Node Designer](node-designer.md) authors and publishes nodes; [Community Nodes](community-nodes.md) browses and installs shared ones. |
| **Settings** | Connections | The [Connections](connections.md) page on **Overview**, with tabs for Database, Cloud Storage, Kafka, Google Analytics and [Secrets](catalog/secrets.md). |
| | AI | Tabs **Providers** (the API keys per LLM provider and the optional on-device model) and **Assistant** (the main model, a model per task, the **Send data values** switch and how flows are built), see [Provider Setup](../../ai/providers.md#the-assistant-tab) and [AI Assistant](../../ai/index.md). |
| | Compute | Tabs **Python Kernels**, the containers described in [Kernel Execution](kernels.md), and **Backends**, the workers flows run on, see [Remote workers](../deployment/remote-worker.md#add-the-worker-to-core). **Backends** is admin-only on a server. |
| | Preferences | Tabs **Hub**, **Privacy**, the telemetry consent described in [Privacy & Telemetry](../telemetry.md), and **Backups**, see [Database backups](../deployment/backups.md). **Hub** and **Backups** are admin-only on a server; on a server that belongs to a hub everyone sees **Hub**. |
| | Project | [Project tracking](../projects.md). |
| | Workspace, User Groups, User Management | On a server only: your own files and the shared folder, groups, and accounts. User Management is admin-only. [Sharing](../deployment/sharing.md) covers groups and grants. |

## Theme

Open the **Help & more** menu (the **?** button at the right of the top bar) and click **Dark mode** / **Light mode** to switch between:

| Mode | Description |
|------|-------------|
| **Light** | White backgrounds |
| **Dark** | Reduced brightness for low-light |

Flowfile starts in light mode. Your preference persists across sessions.

## User Management

*Available in Docker mode only.*

Manage team access from the User Management page. In the side menu, open **Settings → User Management**.

![Admin panel showing the user list](../../assets/images/guides/settings/user_management.png)

### Creating Users

1. Click **Add User**
2. Enter username, email, full name
3. Set temporary password
4. Optionally grant admin privileges
5. Click **Create**

New users must change their password on first login.

### Password Requirements

- Minimum 8 characters
- At least one number
- At least one special character (`!@#$%^&*()_+-=[]{}|;:,.<>?`)

### Admin Privileges

Admins can:

- Create, modify, and delete users
- View all users in the system
- Grant/revoke admin status

### Deleting Users

Deleting a user removes their:

- Account and login access
- Stored secrets
- Saved connections

Flow definitions are preserved.

## Usage telemetry

Flowfile can send anonymous usage statistics, which the maintainers use to see how the platform is used and what to improve. It is off by default. A one-time dialog asks for consent, and you can change your answer under **Settings → Preferences → Privacy**. [Privacy & Telemetry](../telemetry.md) lists what is sent.

## Related

- [Secrets](catalog/secrets.md) - Encrypted credential storage
- [Docker](../deployment/docker.md) - Docker deployment
- [Privacy & Telemetry](../telemetry.md) - What usage statistics are sent, and how to turn them off
