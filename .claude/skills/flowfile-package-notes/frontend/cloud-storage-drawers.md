# Cloud storage drawers

From `flowfile_frontend/CLAUDE.md`.

**Cloud storage drawers** (`cloudStorageReader/`, `cloudStorageWriter/`): `data-testid="cloud-path-warning"` (non-blocking, from `utils/cloudPathWarning.ts`: empty or non-URI path, or an upper-case scheme since core's `is_cloud_uri` is case-sensitive; a leading `${param}` stays quiet) mirrors core's run-time path guard; a failed node load shows `node-load-error` with Retry and exposes `canApply` false to hide Apply; failed Delta probes surface through `utils/cloudDeltaProbe.ts::deltaProbeHint` (`delta-probe-hint`, quiet for `NOT_A_DELTA_TABLE`).
Both pass `ambient-credentials` to `CloudConnectionPicker`, whose "No connection" option then means this machine's credentials with no endpoint (`no-connection-warning`; worded AWS/Azure/Google Cloud from the scheme of the node's `resource-path`, as core picks them) and is disabled in multi-user mode (`useMultiUser()` ⇒ `/health/status` `mode === "docker"` or `"server"`), where core refuses it.
The connection form's auth-method lists live in `views/CloudConnectionView/CloudConnectionTypes.ts::authMethodsByStorageType` (no `auto`: it is a node-level mode the backend rejects on a saved connection); `#aws-profile` shows for AWS CLI only, `#aws-session-token` for Access Key only.
