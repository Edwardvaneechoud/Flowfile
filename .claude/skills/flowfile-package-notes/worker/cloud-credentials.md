# Core-built cloud plans carry their credentials encrypted

From `flowfile_worker/CLAUDE.md`.

**Core-built cloud plans carry their credentials encrypted**, as a Polars `credential_provider` (`shared.cloud_credential_provider.EncryptedCredentialProvider`) rather than in `storage_options`; it decrypts through the decryptor `utils.py` registers, which imports `secrets` only at first use so pydantic stays out of children that never read cloud data.
A child that never imports `utils` cannot execute such a plan; the viz child imports it for that.
With `FLOWFILE_COMPUTE_PROTOCOL` on in core, a read of a saved connection carries a `shared.cloud_credential_provider.CredentialRefProvider` instead, resolved in the worker: by the child that resolves a `/v1` deferred submit's columns, as resolving a scan's columns calls its provider, and by the child that collects, samples or exports the plan.
Either looks the connection up in the catalog database the worker is configured for (`FLOWFILE_DATABASE_URL`, else `FLOWFILE_DB_PATH`, else the SQLite file under its storage dir; co-located that is core's file, on another host it must be the deployment's shared Postgres catalog), refuses it unless the reference's user owns it or is in a group it was shared with (`shared.database.cloud_connection_record`, checked by each process that resolves the plan), and decrypts its secrets with the worker's master key, and an `aws-cli` profile or `iam_role` role resolves with the worker's AWS identity, not core's.
