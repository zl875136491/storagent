"""Unit tests for zero-config unified Virtual Storage and reserved bucket exclusion."""
from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from src.configs.consts import is_virtual_storage_bucket
from src.core import minio_op
from src.core.exception import CustomException, ErrorDesc
from src.modules.public import service as public_service
from src.modules.storage import operations as storage_operations
from src.modules.storage import service as storage_service
from src.virtual_storage.core.exception import QuotaExceededError
from src.virtual_storage.services import quota as vs_quota
from src.virtual_storage.settings import get_settings, reset_settings_cache, set_embedded_mode


def test_is_virtual_storage_bucket_matches_prefix_and_env(monkeypatch):
  assert is_virtual_storage_bucket("vs-pool-v1") is True
  assert is_virtual_storage_bucket("VS-POOL-beijing") is True
  assert is_virtual_storage_bucket("vs-pool-custom") is True
  assert is_virtual_storage_bucket("app-bucket") is False
  assert is_virtual_storage_bucket("storagent-expired-archive") is False

  monkeypatch.setenv("VS_MINIO_BUCKET", "custom-shared-pool")
  assert is_virtual_storage_bucket("custom-shared-pool") is True


def test_minio_sync_scanners_skip_virtual_storage_buckets():
  listed_object_buckets: list[str] = []

  class FakeClient:
    def list_buckets(self):
      now = datetime(2026, 12, 1, tzinfo=timezone.utc)
      return [
        SimpleNamespace(name="vs-pool-v1", creation_date=now),
        SimpleNamespace(name="app-a", creation_date=now),
      ]

    def list_objects(self, bucket_name: str, recursive: bool = True):
      listed_object_buckets.append(bucket_name)
      now = datetime(2026, 12, 1, tzinfo=timezone.utc)
      return [SimpleNamespace(object_name="hello.txt", size=12, last_modified=now)]

  client = FakeClient()
  info = minio_op._get_buckets_info_sync(client)
  assert [row["name"] for row in info] == ["Bucket: app-a"]
  assert listed_object_buckets == ["app-a"]

  listed_object_buckets.clear()
  buckets, objects = minio_op._list_server_object_rows_sync(client)
  assert [b["name"] for b in buckets] == ["app-a"]
  assert [o["bucket"] for o in objects] == ["app-a"]
  assert listed_object_buckets == ["app-a"]


@pytest.mark.asyncio
async def test_list_server_buckets_and_get_buckets_skip_vs_pool(monkeypatch):
  async def fake_mc(args, **_kwargs):
    assert args[:2] == ["ls", "beijing"]
    return True, [{"key": "vs-pool-v1/"}, {"key": "vs-pool-beijing/"}, {"key": "app-a/"}], "", 1.0

  monkeypatch.setattr(minio_op, "run_mc_json", fake_mc)
  ok, buckets, err, _ = await minio_op.list_server_buckets("beijing")
  assert ok is True
  assert err == ""
  assert buckets == ["app-a"]

  async def fake_servers():
    return ["beijing"]

  async def fake_apps():
    return []

  async def fake_server_buckets(_server):
    return ["vs-pool-v1", "app-a"]

  monkeypatch.setattr(storage_service.storage_crud, "read_minio_server_names", fake_servers)
  monkeypatch.setattr(storage_service.public_crud, "read_application_list", fake_apps)
  monkeypatch.setattr(storage_service, "get_server_buckets", fake_server_buckets)
  bucket_result = await storage_service.get_buckets()
  assert [item["name"] for item in bucket_result["data"]] == ["app-a"]


@pytest.mark.asyncio
async def test_unmanaged_bucket_overview_and_guard_skip_vs_pool(monkeypatch):
  async def server_names():
    return ["beijing"]

  async def authoritative_apps():
    return {"app-a": {"enabled": True, "shown_name": "App A"}}

  async def raw_list_buckets(*_args, **_kwargs):
    return True, ["app-a", "vs-pool-v1", "vs-pool-test", "orphan-b"], "", 1.0

  async def dispositions():
    return []

  async def no_latest(*_args, **_kwargs):
    return None

  monkeypatch.setattr(storage_operations.storage_crud, "read_minio_server_names", server_names)
  monkeypatch.setattr(storage_operations, "_read_authoritative_application_entries", authoritative_apps)
  monkeypatch.setattr(storage_operations.minio_op, "list_server_buckets", raw_list_buckets)
  monkeypatch.setattr(storage_operations.storage_crud, "list_unmanaged_bucket_dispositions", dispositions)
  monkeypatch.setattr(storage_operations.storage_crud, "read_latest_storage_operation", no_latest)

  overview = await storage_operations.get_unmanaged_bucket_overview()
  assert [item["name"] for item in overview["buckets"]] == ["orphan-b"]

  with pytest.raises(CustomException) as exc_info:
    await storage_operations._require_unmanaged_bucket("vs-pool-v1")
  assert exc_info.value.error_desc == ErrorDesc.OPERATION_NOT_ALLOWED


@pytest.mark.asyncio
async def test_validate_application_name_rejects_vs_pool_name():
  with pytest.raises(CustomException) as exc_info:
    await public_service._validate_application_name("vs-pool-v1")
  assert exc_info.value.error_desc == ErrorDesc.INVALID_PARAMS


def test_zero_config_settings_inherit_from_main_settings(monkeypatch):
  for key in list(monkeypatch._setitem if hasattr(monkeypatch, "_setitem") else []):
    pass
  for env_name in (
    "VS_MONGO_URL",
    "VS_MONGO_DB",
    "VS_REGION",
    "VS_HOME_REGION",
    "VS_MINIO_ENDPOINT",
    "VS_MINIO_ACCESS_KEY",
    "VS_MINIO_SECRET_KEY",
    "VS_CONSOLE_TOKEN",
    "VS_OAUTH_SECRET",
    "VS_REQUIRE_HTTPS",
    "VS_REQUIRE_TRANSACTIONS",
  ):
    monkeypatch.delenv(env_name, raising=False)

  from src.configs.configs import settings as main_settings

  monkeypatch.setattr(main_settings, "REGION", "beijing")
  monkeypatch.setattr(main_settings, "SYNC_AUTHORITY_REGION", "beijing")
  monkeypatch.setattr(main_settings, "MONGO_DB_HOST", "10.0.0.5")
  monkeypatch.setattr(main_settings, "MONGO_DB_PORT", 27017)
  monkeypatch.setattr(main_settings, "MONGO_DB_USER", "stor")
  monkeypatch.setattr(main_settings, "MONGO_DB_PASSWD", "pw")
  monkeypatch.setattr(main_settings, "MONGO_DB_NAME", "storagent")
  monkeypatch.setattr(main_settings, "MINIO_HOST", "127.0.0.1")
  monkeypatch.setattr(main_settings, "MINIO_PORT", 9000)
  monkeypatch.setattr(main_settings, "MINIO_ACCESS_KEY", "ak")
  monkeypatch.setattr(main_settings, "MINIO_SECRET_KEY", "sk")
  monkeypatch.setattr(main_settings, "SECRET_KEY", "shared-cluster-secret-key")

  set_embedded_mode(True)
  reset_settings_cache()
  vs_bj = get_settings()
  assert vs_bj.region == "beijing"
  assert vs_bj.home_region == "beijing"
  assert vs_bj.mongo_db == "storagent"
  assert "10.0.0.5:27017" in vs_bj.mongo_url
  assert vs_bj.minio_endpoint == "127.0.0.1:9000"
  assert vs_bj.require_https is False
  assert vs_bj.require_transactions is False
  assert vs_bj.console_token
  assert vs_bj.oauth_secret

  monkeypatch.setattr(main_settings, "REGION", "shenzhen")
  reset_settings_cache()
  vs_sz = get_settings()
  assert vs_sz.region == "shenzhen"
  assert vs_sz.home_region == "beijing"
  assert vs_sz.console_token == vs_bj.console_token
  assert vs_sz.oauth_secret == vs_bj.oauth_secret

  set_embedded_mode(False)
  reset_settings_cache()


@pytest.mark.asyncio
async def test_standalone_apply_pair_compensates_tenant_when_account_fails(monkeypatch):
  calls: list[tuple[str, dict, dict]] = []

  class FakeTenantCol:
    async def update_one(self, flt, upd, session=None):
      calls.append(("tenant", flt, upd))
      return SimpleNamespace(modified_count=1)

  class FakeAccountCol:
    async def update_one(self, flt, upd, session=None):
      calls.append(("account", flt, upd))
      return SimpleNamespace(modified_count=0)

  monkeypatch.setattr(vs_quota, "_tenants", lambda: FakeTenantCol())
  monkeypatch.setattr(vs_quota, "_accounts", lambda: FakeAccountCol())

  with pytest.raises(QuotaExceededError):
    await vs_quota._apply_pair(
      account_id="acct-1",
      tenant_id="tn-1",
      tenant_filter={"tenant_id": "tn-1"},
      account_filter={"account_id": "acct-1"},
      tenant_inc={"quota_bytes_reserved": 128, "quota_objects_reserved": 1},
      account_inc={"quota_bytes_reserved": 128, "quota_objects_reserved": 1},
      session=None,
    )

  assert len(calls) == 3
  assert calls[0][0] == "tenant"
  assert calls[1][0] == "account"
  assert calls[2][0] == "tenant"
  assert calls[2][2]["$inc"]["quota_bytes_reserved"] == -128
  assert calls[2][2]["$inc"]["quota_objects_reserved"] == -1


def test_main_app_mounts_virtual_storage_and_cors_headers():
  from starlette.middleware.cors import CORSMiddleware
  from main import create_app

  app = create_app()
  paths = {getattr(route, "path", "") for route in app.routes}
  assert "/oauth2/token" in paths
  assert "/oauth2/refresh" in paths
  assert "/api/virtual-storage/v1/ready" in paths
  assert "/api/virtual-storage/v1/accounts/{app_name}" in paths
  assert "/api/v1/virtual-accounts" in paths
  assert "/api/v2/virtual-accounts" in paths
  assert "/ready" in paths
  assert "/health" in paths

  cors = next(m for m in app.user_middleware if m.cls is CORSMiddleware)
  assert "Idempotency-Key" in cors.kwargs["allow_headers"]
  assert "If-Match" in cors.kwargs["allow_headers"]


@pytest.mark.asyncio
async def test_resolve_home_base_url_uses_authority_minio_server_without_vs_env(monkeypatch):
  from src.virtual_storage import app as vs_app

  monkeypatch.delenv("VS_HOME_BASE_URL", raising=False)
  monkeypatch.setenv("REGION", "shenzhen")
  monkeypatch.setenv("SYNC_AUTHORITY_REGION", "beijing")
  monkeypatch.delenv("VS_REGION", raising=False)
  monkeypatch.delenv("VS_HOME_REGION", raising=False)

  from src.configs.configs import settings as main_settings

  monkeypatch.setattr(main_settings, "REGION", "shenzhen")
  monkeypatch.setattr(main_settings, "SYNC_AUTHORITY_REGION", "beijing")
  reset_settings_cache()

  async def fake_server(region_name: str):
    assert region_name == "beijing"
    return SimpleNamespace(host="10.41.102.223", server_port=6783)

  from src.modules.storage import crud as storage_crud

  monkeypatch.setattr(storage_crud, "read_minio_server_by_region_name", fake_server)
  resolved = await vs_app.resolve_home_base_url()
  assert resolved == "http://10.41.102.223:6783"
  reset_settings_cache()


def test_enqueue_scan_routes_embedded_mode_to_fast_main_queue(monkeypatch):
  from src.configs.configs import settings as main_settings
  from src.core import celery_client
  from src.virtual_storage.workers import queue as vs_queue

  sent: list[tuple[str, dict]] = []
  monkeypatch.setenv("REGION", "beijing")
  monkeypatch.delenv("VS_REGION", raising=False)
  monkeypatch.setattr(main_settings, "REGION", "beijing")
  monkeypatch.setattr(main_settings, "CELERY_ENABLED", True)
  set_embedded_mode(True)
  reset_settings_cache()

  def fake_dispatch(name: str, **kwargs):
    sent.append((name, kwargs))
    return "task-vs-1"

  monkeypatch.setattr(celery_client, "dispatch_task", fake_dispatch)
  vs_queue.enqueue_scan()
  assert sent == [("storagent.virtual_storage.scan", {"expires": 15.0})]
  reset_settings_cache()

