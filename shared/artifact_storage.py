"""Storage backend abstraction for global artifacts.

This module provides a common interface for artifact blob storage, with
implementations for shared filesystem (local/Docker) and S3-compatible storage.

The Core API never handles blob data directly - all binary data flows between
kernel and storage backend. Core only manages metadata.
"""

import hashlib
import shutil
from abc import ABC, abstractmethod
from dataclasses import dataclass
from pathlib import Path

from shared.path_utils import below, put_in_folder, take_from_folder


@dataclass
class UploadTarget:
    """Returned by prepare_upload - tells kernel where to write.

    Attributes:
        method: Storage method - "file" for local filesystem or "s3_presigned" for S3.
        path: Local filesystem path OR presigned URL for upload.
        storage_key: Unique key identifying this blob in storage (e.g., "42/model.joblib").
    """

    method: str
    path: str
    storage_key: str


@dataclass
class DownloadSource:
    """Returned by prepare_download - tells kernel where to read.

    Attributes:
        method: Storage method - "file" for local filesystem or "s3_presigned" for S3.
        path: Local filesystem path OR presigned URL for download.
    """

    method: str
    path: str


class ArtifactStorageBackend(ABC):
    """Abstract interface for artifact blob storage.

    Implementations must handle:
    - Preparing upload targets (where kernel writes)
    - Finalizing uploads (verify integrity, move to permanent storage)
    - Preparing download sources (where kernel reads)
    - Deleting blobs
    - Checking blob existence
    """

    @abstractmethod
    def prepare_upload(self, artifact_id: int, filename: str) -> UploadTarget:
        """Generate upload target for kernel. Does not write any data.

        Args:
            artifact_id: Database ID of the artifact being uploaded.
            filename: Name for the stored file (e.g., "model.joblib").

        Returns:
            UploadTarget with method, path, and storage_key.
        """
        pass

    @abstractmethod
    def finalize_upload(self, storage_key: str, expected_sha256: str) -> int:
        """Verify upload completed successfully and move to permanent storage.

        Args:
            storage_key: The storage key returned from prepare_upload.
            expected_sha256: SHA-256 hash provided by the kernel.

        Returns:
            Size in bytes of the uploaded file.

        Raises:
            FileNotFoundError: If the staged file doesn't exist.
            ValueError: If SHA-256 verification fails.
        """
        pass

    @abstractmethod
    def prepare_download(self, storage_key: str) -> DownloadSource:
        """Generate download source for kernel.

        Args:
            storage_key: The storage key for the artifact blob.

        Returns:
            DownloadSource with method and path.
        """
        pass

    @abstractmethod
    def copy(self, src_key: str, dst_key: str) -> int:
        """Copy a stored blob to a new key, backend-natively (Core never streams bytes).

        Args:
            src_key: Storage key of the blob to copy.
            dst_key: Storage key to copy it to.

        Returns:
            Size in bytes of the copied blob.

        Raises:
            FileNotFoundError: If the source blob does not exist.
        """
        pass

    @abstractmethod
    def delete(self, storage_key: str) -> None:
        """Remove blob from storage.

        Args:
            storage_key: The storage key for the artifact blob.
        """
        pass

    @abstractmethod
    def exists(self, storage_key: str) -> bool:
        """Check if blob exists in storage.

        Args:
            storage_key: The storage key for the artifact blob.

        Returns:
            True if blob exists, False otherwise.
        """
        pass


class SharedFilesystemStorage(ArtifactStorageBackend):
    """Storage backend for local/Docker deployments with shared filesystem.

    Kernel and Core share a volume at /shared (container) <-> ~/.flowfile/shared (host).

    Layout:
        <staging_root>/                     <- kernel writes here (temp)
        <artifacts_root>/<id>/<filename>    <- permanent storage
        <handout_root>/<id>/<filename>      <- a kernel's copy to read, when there is a handout root
    """

    def __init__(self, staging_root: Path, artifacts_root: Path, handout_root: Path | None = None):
        """Initialize filesystem storage backend.

        Args:
            staging_root: Directory for temporary uploads (shared with kernel).
            artifacts_root: Directory for permanent artifact storage.
            handout_root: Directory a download is copied into for one kernel to read; ``None`` hands out the
                permanent path.
        """
        self.staging = Path(staging_root)
        self.permanent = Path(artifacts_root)
        self.handout = Path(handout_root) if handout_root is not None else None
        self.staging.mkdir(parents=True, exist_ok=True)
        self.permanent.mkdir(parents=True, exist_ok=True)
        if self.handout is not None:
            self.handout.mkdir(parents=True, exist_ok=True)

    def for_kernel(self, folder: Path) -> "SharedFilesystemStorage":
        """This store as one kernel uses it, all in the kernel's own *folder*: uploads staged in
        ``artifact_staging``, downloads copied into ``global_artifacts``, the permanent blobs where they are."""
        folder = Path(folder)
        return SharedFilesystemStorage(folder / "artifact_staging", self.permanent, folder / "global_artifacts")

    def prepare_upload(self, artifact_id: int, filename: str) -> UploadTarget:
        """Prepare a local filesystem path for the kernel to write to."""
        staging_path = self.staging / f"{artifact_id}_{filename}"
        storage_key = f"{artifact_id}/{filename}"

        return UploadTarget(
            method="file",
            path=str(staging_path),
            storage_key=storage_key,
        )

    def finalize_upload(self, storage_key: str, expected_sha256: str) -> int:
        """Move the staged file into permanent storage, then verify its SHA-256.

        The file is moved first (``take_from_folder``: a regular file only, reached without following a link), so
        the kernel that staged it cannot change it while it is hashed; a mismatch removes it again.
        """
        if any(part in ("", ".", "..") for part in storage_key.replace("\\", "/").split("/")):
            raise ValueError("The storage key does not name a file of this store")
        artifact_id, filename = storage_key.split("/", 1)
        staging_path = below(self.staging, f"{artifact_id}_{filename}")
        final_path = Path(below(self.permanent, storage_key))
        final_path.parent.mkdir(parents=True, exist_ok=True)
        if not take_from_folder(self.staging, staging_path, final_path):
            raise FileNotFoundError(f"Staged file not found: {staging_path}")

        actual_sha256 = self._compute_sha256(final_path)
        if actual_sha256 != expected_sha256:
            final_path.unlink()
            raise ValueError(f"SHA-256 mismatch: expected {expected_sha256}, got {actual_sha256}")
        return final_path.stat().st_size

    def prepare_download(self, storage_key: str) -> DownloadSource:
        """Return the permanent storage path for download, or with a handout root a copy of the blob there.

        A copy, never a link: a kernel runs as root and could rewrite the stored blob through one.
        """
        source = self.permanent / storage_key
        if self.handout is None:
            return DownloadSource(method="file", path=str(source))
        handout = self.handout / storage_key
        put_in_folder(self.handout, handout, source, copy=True, reuse=True)
        return DownloadSource(method="file", path=str(handout))

    def copy(self, src_key: str, dst_key: str) -> int:
        """Copy a permanent blob to another key on the same filesystem."""
        src = self.permanent / src_key
        if not src.is_file():
            raise FileNotFoundError(f"Artifact blob not found: {src}")
        dst = self.permanent / dst_key
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)
        return dst.stat().st_size

    def delete(self, storage_key: str) -> None:
        """Delete blob from permanent storage."""
        path = self.permanent / storage_key
        if path.exists():
            path.unlink()
            # Remove parent directory if empty
            try:
                path.parent.rmdir()
            except OSError:
                pass  # Directory not empty or doesn't exist

    def exists(self, storage_key: str) -> bool:
        """Check if blob exists in permanent storage."""
        return (self.permanent / storage_key).is_file()

    def _compute_sha256(self, path: Path) -> str:
        """Compute SHA-256 hash of a file using streaming to handle large files."""
        h = hashlib.sha256()
        with open(path, "rb") as f:
            for chunk in iter(lambda: f.read(8 * 1024 * 1024), b""):  # 8MB chunks
                h.update(chunk)
        return h.hexdigest()


class S3Storage(ArtifactStorageBackend):
    """Storage backend for cloud deployments with S3-compatible storage.

    Kernel uploads/downloads directly via presigned URLs, keeping Core lightweight.
    Supports AWS S3, MinIO, and other S3-compatible services.
    """

    def __init__(
        self,
        bucket: str,
        prefix: str = "global_artifacts/",
        region: str = "us-east-1",
        endpoint_url: str | None = None,
    ):
        """Initialize S3 storage backend.

        Args:
            bucket: S3 bucket name.
            prefix: Key prefix for all artifacts (default: "global_artifacts/").
            region: AWS region (default: "us-east-1").
            endpoint_url: Custom endpoint URL for S3-compatible services (e.g., MinIO).
        """
        try:
            import boto3
        except ImportError:
            raise ImportError("boto3 is required for S3 storage backend. " "Install with: pip install boto3") from None

        self.bucket = bucket
        self.prefix = prefix
        self.client = boto3.client(
            "s3",
            region_name=region,
            endpoint_url=endpoint_url,
        )

    def prepare_upload(self, artifact_id: int, filename: str) -> UploadTarget:
        """Generate a presigned URL for the kernel to upload directly to S3."""
        storage_key = f"{artifact_id}/{filename}"
        s3_key = f"{self.prefix}{storage_key}"

        # Generate presigned URL for PUT (valid 1 hour)
        presigned_url = self.client.generate_presigned_url(
            "put_object",
            Params={
                "Bucket": self.bucket,
                "Key": s3_key,
            },
            ExpiresIn=3600,
        )

        return UploadTarget(
            method="s3_presigned",
            path=presigned_url,
            storage_key=storage_key,
        )

    def finalize_upload(self, storage_key: str, expected_sha256: str) -> int:
        """Verify the upload exists in S3 and return its size.

        WARNING: This currently only checks existence, not integrity.
        We trust the kernel's SHA-256 hash without verification.

        TODO: For production integrity guarantees, either:
        1. Use S3's ChecksumSHA256 feature (requires SDK support on upload)
        2. Download the object and verify hash (adds latency/egress cost)
        3. Use S3 Object Lock for immutability guarantees
        """
        s3_key = f"{self.prefix}{storage_key}"

        try:
            head = self.client.head_object(
                Bucket=self.bucket,
                Key=s3_key,
            )
        except self.client.exceptions.ClientError as e:
            if e.response["Error"]["Code"] == "404":
                raise FileNotFoundError(f"S3 object not found: {s3_key}") from e
            raise

        return head["ContentLength"]

    def prepare_download(self, storage_key: str) -> DownloadSource:
        """Generate a presigned URL for the kernel to download from S3."""
        s3_key = f"{self.prefix}{storage_key}"

        presigned_url = self.client.generate_presigned_url(
            "get_object",
            Params={"Bucket": self.bucket, "Key": s3_key},
            ExpiresIn=3600,
        )

        return DownloadSource(
            method="s3_presigned",
            path=presigned_url,
        )

    def copy(self, src_key: str, dst_key: str) -> int:
        """Server-side copy within the bucket; no bytes pass through Core."""
        src_s3_key = f"{self.prefix}{src_key}"
        dst_s3_key = f"{self.prefix}{dst_key}"
        try:
            self.client.copy_object(
                Bucket=self.bucket,
                CopySource={"Bucket": self.bucket, "Key": src_s3_key},
                Key=dst_s3_key,
            )
            head = self.client.head_object(Bucket=self.bucket, Key=dst_s3_key)
        except self.client.exceptions.ClientError as e:
            if e.response["Error"]["Code"] in ("404", "NoSuchKey"):
                raise FileNotFoundError(f"S3 object not found: {src_s3_key}") from e
            raise
        return head["ContentLength"]

    def delete(self, storage_key: str) -> None:
        """Delete object from S3."""
        s3_key = f"{self.prefix}{storage_key}"
        self.client.delete_object(Bucket=self.bucket, Key=s3_key)

    def exists(self, storage_key: str) -> bool:
        """Check if object exists in S3."""
        s3_key = f"{self.prefix}{storage_key}"
        try:
            self.client.head_object(Bucket=self.bucket, Key=s3_key)
            return True
        except self.client.exceptions.ClientError:
            return False
