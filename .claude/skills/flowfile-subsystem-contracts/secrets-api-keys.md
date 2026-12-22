# Secrets & API keys

**Secrets & API keys**: user secrets use a Fernet master key → **HKDF per-user key**.
Stored format `$ffsec$1$<user_id>$<token>` embeds the user_id so the **worker re-derives the key independently of core** (`flowfile_core/secret_manager/secret_manager.py`, `flowfile_worker/secrets.py`) — don't change the format without migrating both sides.
**Decrypted cloud credentials never go into a lazy scan's `storage_options`** (Polars inlines them into the plan core ships to the worker): `CloudStorageReader.get_secure_scan_kwargs(storage_options, user_id)` (`flowfile_core/flowfile_core/flowfile/flow_data_engine/cloud_storage_reader.py`) moves them into `shared/cloud_credential_provider.py::EncryptedCredentialProvider`, a Polars `credential_provider` holding only a `$ffsec$` ciphertext, decrypted wherever the plan executes (core registers its decryptor on importing that module, the worker in `flowfile_worker/utils.py`).
Use it for every serializable cloud scan.
With `FLOWFILE_COMPUTE_PROTOCOL` on, a scan of a stored connection carries a `CredentialRefProvider` (the connection's id and user, resolved where the plan runs) instead: a cloud read through `CloudStorageReader.get_read_credentials`, a cloud change read through `flow_graph/cloud.py::_cloud_change_scan_kwargs`, a catalog scan through `catalog/storage_backend.py::CatalogStorageTarget.scan_kwargs`.
ADLS service-principal secrets and GCS service-account keys cannot go through a provider and still travel in the options (known gap).
API keys are hashed with **SHA-256** (`flowfile_core/auth/api_key.py`): intentional for 256-bit tokens; the CodeQL weak-hash alert is a known false positive, not a bug to "fix" with a KDF.
