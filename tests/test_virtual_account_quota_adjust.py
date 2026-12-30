"""Unit tests for admin virtual account dual-quota adjustment and state exposure."""
from __future__ import annotations

import contextlib
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from src.modules.virtual_console import bridge
from src.virtual_storage.core.exception import (
  ConsoleForbiddenError,
  PreconditionError,
  QuotaExceededError,
  VirtualStorageError,
)
from src.virtual_storage.services import accounts as vs_accounts
from src.virtual_storage.services import applications as vs_applications
from src.virtual_storage.services import console_access as vs_console


def _make_account(**overrides):
  base = dict(
    account_id="acct_1",
    app_name="apps",
    public_account_id="apps",
    credential_version=1,
    display_name="apps",
    home_region="beijing",
    pool_id="vs-pool-beijing",
    enabled=True,
    management_credential_hint="hint",
    quota_bytes_total=536870912000,
    quota_bytes_allocated=108447924224,
    quota_bytes_used=88635221,
    quota_bytes_reserved=7894900,
    quota_bytes_trashed=0,
    quota_objects_total=10000,
    quota_objects_allocated=7048,
    quota_objects_used=60,
    quota_objects_reserved=6,
    quota_objects_trashed=0,
    revision=5,
  )
  base.update(overrides)
  return SimpleNamespace(**base)


class _DummyField:
  def __eq__(self, _other):
    return True


def _patch_transaction(monkeypatch):
  @contextlib.asynccontextmanager
  async def fake_tx():
    yield None

  monkeypatch.setattr(vs_accounts, "transaction", fake_tx)


def test_main_app_mounts_virtual_account_quota_routes():
  from main import create_app

  app = create_app()
  routes = {(getattr(route, "path", ""), tuple(sorted(getattr(route, "methods", []) or []))) for route in app.routes}
  assert any(path == "/api/v1/virtual-accounts/{account_id}/quota" and "PATCH" in methods for path, methods in routes)
  assert any(path == "/api/v2/virtual-accounts/{account_id}/quota" and "PATCH" in methods for path, methods in routes)


@pytest.mark.asyncio
async def test_bridge_rejects_non_admin_for_account_quota_adjust(monkeypatch):
  async def not_admin(_user):
    return False

  monkeypatch.setattr(bridge, "user_is_admin", not_admin)
  resp = await bridge.adjust_virtual_account_quota(
    "acct_1",
    {"quota_bytes": 100, "quota_objects": 10, "revision": 0},
    user=SimpleNamespace(id="u1", username="alice", roles=[]),
  )
  assert resp.status_code == 403
  assert b"CONSOLE_FORBIDDEN" in resp.body


@pytest.mark.asyncio
async def test_console_adjust_account_quota_rejects_non_admin():
  with pytest.raises(ConsoleForbiddenError):
    await vs_console.console_adjust_account_quota(
      actor_is_admin=False,
      actor_id="alice",
      account_id="acct_1",
      if_match="5",
      body={"quota_bytes": 100, "quota_objects": 10},
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
  ("quota_bytes", "quota_objects"),
  [
    (-1, 100),
    (100, -1),
    (True, 100),
    (100, False),
    (None, 100),
    (100, None),
    (12.5, 100),
    ("abc", 100),
  ],
)
async def test_adjust_account_quota_rejects_invalid_numbers(quota_bytes, quota_objects):
  with pytest.raises(VirtualStorageError) as exc_info:
    await vs_accounts.adjust_account_quota(
      account_id="acct_1",
      if_match="5",
      quota_bytes=quota_bytes,
      quota_objects=quota_objects,
    )
  assert exc_info.value.status_code == 400
  assert exc_info.value.error_code == "INVALID_QUOTA"


@pytest.mark.asyncio
async def test_adjust_account_quota_requires_matching_revision_and_allows_zero(monkeypatch):
  account = _make_account(revision=0)
  _patch_transaction(monkeypatch)

  class FakeAccountModel:
    account_id = _DummyField()

    @staticmethod
    async def find_one(_expr):
      return account

    @staticmethod
    def get_motor_collection():
      class Col:
        async def update_one(self, flt, upd, session=None):
          assert flt["revision"] == 0
          account.quota_bytes_total = upd["$set"]["quota_bytes_total"]
          account.quota_objects_total = upd["$set"]["quota_objects_total"]
          account.revision += 1
          return SimpleNamespace(modified_count=1)

      return Col()

  class FakeAppModel:
    @staticmethod
    def get_motor_collection():
      class Col:
        async def update_many(self, _flt, _upd, session=None):
          return SimpleNamespace(modified_count=0)

      return Col()

  async def fake_audit(**_kwargs):
    return None

  monkeypatch.setattr(vs_accounts, "VirtualAccount", FakeAccountModel)
  monkeypatch.setattr(vs_accounts, "VirtualAccountApplication", FakeAppModel)
  monkeypatch.setattr(vs_accounts, "write_audit", fake_audit)

  with pytest.raises(PreconditionError):
    await vs_accounts.adjust_account_quota(
      account_id="acct_1",
      if_match="",
      quota_bytes=account.quota_bytes_total,
      quota_objects=1024000,
    )

  with pytest.raises(PreconditionError):
    await vs_accounts.adjust_account_quota(
      account_id="acct_1",
      if_match="99",
      quota_bytes=account.quota_bytes_total,
      quota_objects=1024000,
    )

  updated = await vs_accounts.adjust_account_quota(
    account_id="acct_1",
    if_match="0",
    quota_bytes=account.quota_bytes_total,
    quota_objects=1024000,
  )
  assert updated.revision == 1
  assert updated.quota_objects_total == 1024000


@pytest.mark.asyncio
async def test_adjust_account_quota_enforces_allocated_and_occupied_floors(monkeypatch):
  account = _make_account(
    quota_bytes_allocated=1000,
    quota_bytes_used=1200,
    quota_bytes_reserved=200,
    quota_bytes_trashed=100,
    quota_objects_allocated=50,
    quota_objects_used=10,
    quota_objects_reserved=2,
    quota_objects_trashed=1,
    revision=3,
  )

  class FakeAccountModel:
    account_id = _DummyField()

    @staticmethod
    async def find_one(_expr):
      return account

  monkeypatch.setattr(vs_accounts, "VirtualAccount", FakeAccountModel)

  with pytest.raises(QuotaExceededError):
    await vs_accounts.adjust_account_quota(
      account_id="acct_1",
      if_match="3",
      quota_bytes=1499,  # below occupied 1500
      quota_objects=100,
    )

  with pytest.raises(QuotaExceededError):
    await vs_accounts.adjust_account_quota(
      account_id="acct_1",
      if_match="3",
      quota_bytes=2000,
      quota_objects=49,  # below allocated 50
    )


@pytest.mark.asyncio
async def test_adjust_account_quota_handles_concurrent_conflict_vs_floor(monkeypatch):
  _patch_transaction(monkeypatch)
  state = {"reads": 0, "account": _make_account(revision=5)}

  class FakeAccountModel:
    account_id = _DummyField()

    @staticmethod
    async def find_one(_expr):
      state["reads"] += 1
      if state["reads"] == 2 and state.get("bump_revision"):
        state["account"].revision = 6
      return state["account"]

    @staticmethod
    def get_motor_collection():
      class Col:
        async def update_one(self, _flt, _upd, session=None):
          return SimpleNamespace(modified_count=0)

      return Col()

  monkeypatch.setattr(vs_accounts, "VirtualAccount", FakeAccountModel)

  state["bump_revision"] = True
  with pytest.raises(PreconditionError):
    await vs_accounts.adjust_account_quota(
      account_id="acct_1",
      if_match="5",
      quota_bytes=536870912000,
      quota_objects=1024000,
    )

  state["reads"] = 0
  state["account"] = _make_account(revision=5)
  state["bump_revision"] = False
  with pytest.raises(QuotaExceededError):
    await vs_accounts.adjust_account_quota(
      account_id="acct_1",
      if_match="5",
      quota_bytes=536870912000,
      quota_objects=1024000,
    )


@pytest.mark.asyncio
async def test_adjust_account_quota_syncs_application_writes_audit_and_returns_view(monkeypatch):
  _patch_transaction(monkeypatch)
  account = _make_account(revision=5, quota_bytes_total=536870912000, quota_objects_total=10000)
  app_updates: list[tuple[dict, dict]] = []
  audits: list[dict] = []

  class FakeAccountModel:
    account_id = _DummyField()

    @staticmethod
    async def find_one(_expr):
      return account

    @staticmethod
    def get_motor_collection():
      class Col:
        async def update_one(self, flt, upd, session=None):
          assert flt["account_id"] == "acct_1"
          assert flt["revision"] == 5
          account.quota_bytes_total = upd["$set"]["quota_bytes_total"]
          account.quota_objects_total = upd["$set"]["quota_objects_total"]
          account.revision += 1
          return SimpleNamespace(modified_count=1)

      return Col()

  class FakeAppModel:
    @staticmethod
    def get_motor_collection():
      class Col:
        async def update_many(self, flt, upd, session=None):
          app_updates.append((flt, upd))
          return SimpleNamespace(modified_count=1)

      return Col()

  async def fake_audit(**kwargs):
    audits.append(kwargs)

  monkeypatch.setattr(vs_accounts, "VirtualAccount", FakeAccountModel)
  monkeypatch.setattr(vs_accounts, "VirtualAccountApplication", FakeAppModel)
  monkeypatch.setattr(vs_accounts, "write_audit", fake_audit)

  view = await vs_console.console_adjust_account_quota(
    actor_is_admin=True,
    actor_id="admin_user",
    account_id="acct_1",
    if_match="",
    body={
      "revision": 5,
      "quota_bytes": 644245094400,
      "quota_objects": 1228800,
      "reason": "expand for fif",
    },
  )

  assert view["quota_bytes_total"] == 644245094400
  assert view["quota_objects_total"] == 1228800
  assert view["revision"] == 6
  assert view["occupied_bytes"] == 88635221 + 7894900
  assert view["occupied_objects"] == 60 + 6

  assert len(app_updates) == 1
  app_flt, app_upd = app_updates[0]
  assert app_flt == {"account_id": "acct_1", "status": "approved"}
  assert "requested_quota_bytes" not in app_upd["$set"]
  assert "requested_quota_objects" not in app_upd["$set"]
  assert app_upd["$set"]["approved_quota_bytes"] == 644245094400
  assert app_upd["$set"]["approved_quota_objects"] == 1228800
  assert app_upd["$inc"] == {"revision": 1}

  assert len(audits) == 1
  assert audits[0]["action"] == "account.quota.adjust"
  assert audits[0]["actor_type"] == "console"
  assert audits[0]["actor_id"] == "admin_user"
  assert audits[0]["detail"] == {
    "quota_bytes_total_before": 536870912000,
    "quota_bytes_total_after": 644245094400,
    "quota_objects_total_before": 10000,
    "quota_objects_total_after": 1228800,
    "reason": "expand for fif",
  }


@pytest.mark.asyncio
async def test_application_state_exposes_live_account_quota_fields(monkeypatch):
  now = datetime(2026, 12, 29, 8, 0, 0, tzinfo=timezone.utc)
  account = _make_account(
    quota_bytes_total=536870912000,
    quota_objects_total=1024000,
    quota_bytes_allocated=108447924224,
    quota_objects_allocated=7048,
    quota_bytes_used=88635221,
    quota_bytes_reserved=7894900,
    quota_bytes_trashed=0,
    quota_objects_used=60,
    quota_objects_reserved=6,
    quota_objects_trashed=0,
    revision=263,
  )
  item = SimpleNamespace(
    application_id="vsa_1",
    public_account_id="apps",
    purpose="APPS",
    requested_quota_bytes=536870912000,
    requested_quota_objects=10000,
    approved_quota_bytes=536870912000,
    approved_quota_objects=1024000,
    status="approved",
    init_status="active",
    owner_user_id="u1",
    owner_username="zhangle",
    revision=4,
    reject_reason="",
    account_id="acct_1",
    init_error="",
    created_at=now,
    updated_at=now,
  )

  class FakeAccountModel:
    account_id = _DummyField()

    @staticmethod
    async def find_one(_expr):
      return account

  class FakeDeliveryModel:
    @staticmethod
    async def find_one(_query):
      return None

  monkeypatch.setattr(vs_applications, "VirtualAccount", FakeAccountModel)
  monkeypatch.setattr(vs_applications, "KeyDelivery", FakeDeliveryModel)

  state = await vs_applications.application_state(item)
  assert state["requested_quota_objects"] == 10000
  assert state["current_quota_bytes"] == 536870912000
  assert state["current_quota_objects"] == 1024000
  assert state["quota_bytes_allocated"] == 108447924224
  assert state["quota_objects_allocated"] == 7048
  assert state["occupied_bytes"] == 88635221 + 7894900
  assert state["occupied_objects"] == 66
  assert state["account_revision"] == 263
  assert state["client_secret_delivery"] == "missing"
