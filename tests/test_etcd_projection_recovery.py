import asyncio
import json
import time
from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest

from src.core import etcd_op, minio_op
from src.core import sync
from src.core.exception import CustomException, ErrorDesc
from src.modules.etcd import service
from src.modules.public import crud as public_crud
from src.modules.storage import crud as storage_crud


def _entry(name, revision, data):
  return SimpleNamespace(
    key=f"/storagent/{name}".encode(),
    mod_revision=revision,
    value=json.dumps(data).encode(),
  )


@pytest.mark.asyncio
async def test_projection_only_applies_current_complete_snapshot(monkeypatch):
  locked = False
  projected = []
  entries = [
    _entry("applications", 12, {"current-app": {"enabled": True}}),
    _entry("api_keys", 15, {"key-id": {"app_name": "current-app"}}),
  ]

  @asynccontextmanager
  async def projection_lock(_client):
    nonlocal locked
    locked = True
    try:
      yield
    finally:
      locked = False

  class Client:
    async def get_prefix(self, key, *, keys_only):
      assert locked and not keys_only and key == b"/storagent/a"
      return SimpleNamespace(header=SimpleNamespace(revision=15), kvs=entries, more=False)

  async def apps(data):
    assert locked
    projected.append(("apps", data))

  async def keys(data):
    assert locked
    projected.append(("keys", data))

  monkeypatch.setattr(sync, "application_projection_lock", projection_lock)
  monkeypatch.setattr(sync, "sync_applications_to_mongo", apps)
  monkeypatch.setattr(sync, "sync_api_keys_to_mongo", keys)
  with pytest.raises(RuntimeError):
    await sync.pull_application_projection(Client(), minimum_revision=16)
  assert projected == []

  projection = await sync.pull_application_projection(Client(), minimum_revision=14)
  assert list(projection.enabled) == ["current-app"]
  assert projection.key_revisions == {"applications": 12, "api_keys": 15}
  assert [kind for kind, _ in projected] == ["apps", "keys"]

  entries[:] = [_entry("api_keys", 15, {})]
  projected.clear()
  await sync.pull_application_projection(Client())
  assert projected == [("keys", {})]

  entries[:] = [_entry("applications", 15, {})]
  projected.clear()
  await sync.pull_application_projection(Client())
  assert projected == [("apps", {})]


@pytest.mark.asyncio
async def test_watch_stays_live_while_bucket_repair_waits(monkeypatch):
  bucket_started = asyncio.Event()
  newer_snapshot_applied = asyncio.Event()
  never = asyncio.Event()
  updates = []

  class Client:
    async def watch_prefix(self, _prefix, *, start_revision):
      assert start_revision == 11

      async def events():
        await bucket_started.wait()
        yield SimpleNamespace(kv=_entry("applications", 11, {}))
        yield SimpleNamespace(kv=_entry("api_keys", 16, {}))
        await never.wait()

      return events()

    async def close(self):
      return None

  async def read_head(_client, *, keys_only):
    return 10, {}, {}

  async def bootstrap(**_kwargs):
    return sync.ApplicationProjection(12, {"applications": 12}, {"big-bucket": 10})

  async def project(_client, *, minimum_revision):
    updates.append(minimum_revision)
    newer_snapshot_applied.set()
    return sync.ApplicationProjection(16, {"applications": 12, "api_keys": 16}, {"big-bucket": 10})

  async def repair(_name):
    bucket_started.set()
    await never.wait()

  monkeypatch.setattr(sync, "read_application_projection", read_head)
  monkeypatch.setattr(sync, "pull_all_and_sync", bootstrap)
  monkeypatch.setattr(sync, "pull_application_projection", project)
  monkeypatch.setattr(sync, "repair_local_bucket", repair)

  job = asyncio.create_task(etcd_op.watch_etcd_task(Client()))
  try:
    await asyncio.wait_for(newer_snapshot_applied.wait(), 1)
    assert updates == [12]
  finally:
    job.cancel()
    await asyncio.gather(job, return_exceptions=True)


@pytest.mark.asyncio
async def test_api_key_cannot_reenable_pending_application(monkeypatch):
  pending = SimpleNamespace(enabled=False)

  async def missing_key(_key):
    return None

  async def read_app(_name):
    return pending

  async def unexpected_write(*_args):
    pytest.fail("a key must not create or enable an application")

  monkeypatch.setattr(public_crud, "read_api_key_by_key_including_deleted", missing_key)
  monkeypatch.setattr(public_crud, "read_application_by_name", read_app)
  monkeypatch.setattr(public_crud, "create_api_key", unexpected_write)
  assert await sync.upsert_api_key_from_etcd("test-key", {"app_name": "pending"}) is None
  assert pending.enabled is False


@pytest.mark.asyncio
async def test_bucket_probe_does_not_treat_access_denied_as_absence(monkeypatch):
  observed = []

  async def read_server(_name):
    return SimpleNamespace(host="minio", minio_port=9000)

  class Client:
    def __init__(self, **kwargs):
      observed.append(kwargs["endpoint"])

    def bucket_exists(self, bucket):
      observed.append(bucket)
      raise PermissionError("403")

  monkeypatch.setattr(storage_crud, "read_minio_server_by_region_name", read_server)
  monkeypatch.setattr(storage_crud, "plain_minio_credentials", lambda _server: ("test", "test"))
  monkeypatch.setattr(minio_op, "Minio", Client)
  with pytest.raises(CustomException) as error:
    await minio_op.check_server_bucket_existed("test-region", "large-bucket")
  assert error.value.error_desc == ErrorDesc.MINIO_ACCESS_FAILED
  assert observed == ["minio:9000", "large-bucket"]


@pytest.mark.asyncio
async def test_watch_health_recovers_without_clearing_reconnect_counter(monkeypatch):
  gauges = {
    "etcd_watch_connected": 1,
    "etcd_watch_last_progress_timestamp_seconds": time.time(),
    "etcd_watch_processing_since_seconds": time.monotonic() - 20,
  }
  monkeypatch.setattr(
    service.metrics, "snapshot",
    lambda: {"counters": {"etcd_watch_reconnects_total": 1}, "gauges": gauges},
  )
  stalled = await service._sync_status()
  assert stalled.watch_status == "critical"

  gauges["etcd_watch_processing_since_seconds"] = 0
  recovered = await service._sync_status()
  assert recovered.watch_status == "healthy"
  assert recovered.watch_reconnects == 1
