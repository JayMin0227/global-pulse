"""One inventory per single-writer run, with create-only object storage."""

import os
import re
from collections import Counter
from contextlib import closing, contextmanager
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Protocol

MAX_BYTES = 1_000_000_000
MAX_OBJECTS = 5_000
MAX_OPERATIONS = 4_000
MAX_OBJECT_BYTES = 64 * 1024 * 1024
MAX_TRANSFER = 1_000_000_000


class HistoryError(Exception):
    """A safe failure code, without object contents or connection details."""


class Backend(Protocol):
    def list_page(self, token: str | None) -> tuple[list[tuple[str, int]], str | None]: ...
    def read(self, key: str, size: int) -> bytes: ...
    def create(self, key: str, body: bytes) -> None: ...


class Local:
    def __init__(self, root: Path):
        self.root = root
        root.mkdir(mode=0o700, parents=True, exist_ok=True)
        if root.is_symlink():
            raise HistoryError("unsafe_root")

    @contextmanager
    def writer(self):
        # The directory lock covers inventory through commit, including different keys.
        import fcntl

        fd = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY)
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise HistoryError("writer_busy") from None
            yield
        finally:
            os.close(fd)

    def list_page(self, token):
        def raise_error(error):
            raise error

        objects = []
        for directory, _, files in self.root.walk(on_error=raise_error):
            for name in files:
                path = directory / name
                if path.is_symlink() or not path.is_file():
                    raise HistoryError("unsafe_object")
                objects.append((path.relative_to(self.root).as_posix(), path.stat().st_size))
                if len(objects) > MAX_OBJECTS:
                    raise HistoryError("object_limit")
        return objects, None

    def _path(self, key):
        path = self.root / key
        if ".." in key.split("/") or key.startswith("/") or path.resolve() != path.absolute():
            raise HistoryError("unsafe_key")
        return path

    def read(self, key, size):
        with self._path(key).open("rb") as file:
            return file.read(size + 1)

    def create(self, key, body):
        path = self._path(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        with NamedTemporaryFile(dir=path.parent) as file:
            file.write(body)
            file.flush()
            os.fsync(file.fileno())
            try:
                os.link(file.name, path)
            except FileExistsError:
                raise HistoryError("write_conflict") from None


class S3:
    def __init__(self, client, bucket):
        self.client = client
        self.bucket = bucket

    @classmethod
    def from_env(cls, env):
        names = ("ENDPOINT", "BUCKET", "ACCESS_KEY_ID", "SECRET_ACCESS_KEY")
        endpoint, bucket, access, secret = [env.get("HISTORY_S3_" + name, "").strip() for name in names]
        if env.get("HISTORY_S3_ENABLED") != "true" or not all((endpoint, bucket, access, secret)):
            raise HistoryError("s3_disabled_or_incomplete")
        if not re.fullmatch(r"https://[a-zA-Z0-9.-]+(:[0-9]+)?", endpoint):
            raise HistoryError("invalid_endpoint")

        from botocore.config import Config
        from botocore.session import get_session

        client = get_session().create_client(
            "s3", endpoint_url=endpoint, region_name=env.get("HISTORY_S3_REGION") or "auto",
            aws_access_key_id=access, aws_secret_access_key=secret,
            config=Config(signature_version="s3v4", s3={"addressing_style": "path"},
                          retries={"total_max_attempts": 1}, connect_timeout=5, read_timeout=15,
                          request_checksum_calculation="when_required",
                          response_checksum_validation="when_required"),
        )
        return cls(client, bucket)

    def list_page(self, token):
        args = {"ContinuationToken": token} if token else {}
        page = self.client.list_objects_v2(Bucket=self.bucket, **args)
        items = [(obj["Key"], obj["Size"]) for obj in page.get("Contents", [])]
        next_token = page.get("NextContinuationToken")
        if (page["KeyCount"] != len(items) or page["IsTruncated"] is not bool(next_token)
                or next_token and not isinstance(next_token, str)):
            raise HistoryError("incomplete_inventory")
        return items, next_token

    def read(self, key, size):
        result = self.client.get_object(Bucket=self.bucket, Key=key)
        with closing(result["Body"]) as body:
            if result["ContentLength"] != size:
                raise HistoryError("size_mismatch")
            return body.read(size + 1)

    def create(self, key, body):
        try:
            self.client.put_object(Bucket=self.bucket, Key=key, Body=body, IfNoneMatch="*")
        except Exception as error:
            status = getattr(error, "response", {}).get("ResponseMetadata", {}).get("HTTPStatusCode")
            if status in (409, 412):
                raise HistoryError("write_conflict") from None
            raise


class Store:
    """Account for the entire dedicated root, including unfinished and old runs."""

    def __init__(self, backend: Backend):
        self.backend = backend
        self.operations = Counter()
        self.transferred = 0
        self.sizes = {}
        token, seen = None, set()
        while True:
            self._charge("list")
            items, token = backend.list_page(token)
            for key, size in items:
                if type(size) is not int or size < 0 or key in self.sizes:
                    raise HistoryError("invalid_inventory")
                self.sizes[key] = size
            if len(self.sizes) > MAX_OBJECTS:
                raise HistoryError("object_limit")
            if token is None:
                break
            if token in seen:
                raise HistoryError("incomplete_inventory")
            seen.add(token)

    def metrics(self):
        return {"objects": len(self.sizes), "stored_bytes": sum(self.sizes.values()),
                "operations": dict(self.operations), "object_transfer_budget_used": self.transferred}

    def _charge(self, operation, size=0):
        if self.operations.total() >= MAX_OPERATIONS or self.transferred + size > MAX_TRANSFER:
            raise HistoryError("operation_or_transfer_limit")
        if size > MAX_OBJECT_BYTES:
            raise HistoryError("object_too_large")
        self.operations[operation] += 1
        self.transferred += size

    def read(self, key):
        if key not in self.sizes:
            raise HistoryError("missing_object")
        size = self.sizes[key]
        self._charge("get", size)
        data = self.backend.read(key, size)
        if len(data) != size:
            raise HistoryError("size_mismatch")
        return data

    def publish(self, files: dict[str, bytes], commit_key: str, manifest: bytes):
        """Preflight all objects. Only expose the commit after every read-back."""
        if commit_key in self.sizes or commit_key in files:
            raise HistoryError("write_conflict")
        objects = {**files, commit_key: manifest}
        additions = {key: len(body) for key, body in objects.items() if key not in self.sizes}
        if sum(self.sizes.values()) + sum(additions.values()) > MAX_BYTES:
            raise HistoryError("capacity_limit")
        if len(self.sizes) + len(additions) > MAX_OBJECTS:
            raise HistoryError("object_limit")
        # Budget the complete write and verification before creating even the receipt.
        required = sum(additions.values()) + sum(map(len, objects.values()))
        if (self.transferred + required > MAX_TRANSFER
                or self.operations.total() + len(additions) + len(objects) > MAX_OPERATIONS):
            raise HistoryError("operation_or_transfer_limit")
        if any(len(body) > MAX_OBJECT_BYTES for body in objects.values()):
            raise HistoryError("object_too_large")
        for key, body in objects.items():
            if key in additions:
                self._charge("put", len(body))
                self.backend.create(key, body)
                self.sizes[key] = len(body)
            if self.read(key) != body:
                raise HistoryError("readback_mismatch")
