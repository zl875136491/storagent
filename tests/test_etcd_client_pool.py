"""Request-path Etcd clients reuse one authenticated channel."""
import inspect

import pytest

from src.core import etcd_op


class _FakeEtcd:
  created = 0
  closed = 0

  def __init__(self, **kwargs):
    type(self).created += 1
    self.kwargs = kwargs
    self.close_calls = 0

  async def close(self):
    self.close_calls += 1
    type(self).closed += 1


@pytest.fixture
async def reset_etcd_pool(monkeypatch):
  _FakeEtcd.created = 0
  _FakeEtcd.closed = 0
  monkeypatch.setattr(etcd_op, "aetcd", type("A", (), {"Client": _FakeEtcd}))
  monkeypatch.setattr(etcd_op.settings, "ETCD_HOST", "127.0.0.1")
  monkeypatch.setattr(etcd_op.settings, "ETCD_PORT", 2379)
  monkeypatch.setattr(etcd_op.settings, "ETCD_USERNAME", "root")
  monkeypatch.setattr(etcd_op.settings, "ETCD_PASSWORD", "secret")
  await etcd_op.close_shared_etcd_client()
  yield
  await etcd_op.close_shared_etcd_client()


@pytest.mark.asyncio
async def test_request_path_reuses_one_authenticated_client(reset_etcd_pool):
  first = await etcd_op.get_etcd_client()
  second = await etcd_op.get_etcd_client()
  await first.close()
  third = await etcd_op.get_etcd_client()

  assert first is second is third
  assert _FakeEtcd.created == 1
  assert first._inner.close_calls == 0
  assert first.kwargs["username"] == "root"


@pytest.mark.asyncio
async def test_dedicated_watch_client_can_close_without_dropping_pool(reset_etcd_pool):
  pooled = await etcd_op.get_etcd_client()
  watch = await etcd_op.get_etcd_client(dedicated=True)
  await watch.close()
  again = await etcd_op.get_etcd_client()

  assert watch is not pooled
  assert watch is not pooled._inner
  assert watch.close_calls == 1
  assert again is pooled
  assert _FakeEtcd.created == 2
  assert pooled._inner.close_calls == 0


@pytest.mark.asyncio
async def test_close_shared_etcd_client_drops_the_pool(reset_etcd_pool):
  first = await etcd_op.get_etcd_client()
  await etcd_op.close_shared_etcd_client()
  second = await etcd_op.get_etcd_client()

  assert first._inner.close_calls == 1
  assert second is not first
  assert _FakeEtcd.created == 2


def test_watch_reconnect_uses_a_dedicated_client():
  source = inspect.getsource(etcd_op.watch_etcd_task)
  assert "get_etcd_client(dedicated=True)" in source


def test_lifespan_keeps_watch_off_the_request_pool():
  from pathlib import Path
  text = (Path(__file__).resolve().parents[1] / "main.py").read_text()
  assert "get_etcd_client(dedicated=True)" in text
  assert "close_shared_etcd_client" in text
  assert "wait_for" in text


def test_stale_auth_error_detection():
  assert etcd_op.is_stale_etcd_auth_error(RuntimeError("etcdserver: invalid auth token"))
  assert not etcd_op.is_stale_etcd_auth_error(RuntimeError("etcd down"))
  assert etcd_op.is_recoverable_etcd_pool_error(RuntimeError("etcdserver: invalid auth token"))
  assert etcd_op.is_recoverable_etcd_pool_error(RuntimeError("failed to connect: connection refused"))
  assert not etcd_op.is_recoverable_etcd_pool_error(RuntimeError("etcd down"))


@pytest.mark.asyncio
async def test_pooled_status_retries_after_invalid_auth_token(reset_etcd_pool, monkeypatch):
  class AuthFake:
    created = 0

    def __init__(self, **kwargs):
      type(self).created += 1
      self.generation = type(self).created

    async def status(self):
      if self.generation == 1:
        raise RuntimeError("etcdserver: invalid auth token")
      return "ok"

    async def close(self):
      return None

  monkeypatch.setattr(etcd_op, "aetcd", type("A", (), {"Client": AuthFake}))
  pooled = await etcd_op.get_etcd_client()
  assert await pooled.status() == "ok"
  assert AuthFake.created == 2
  assert pooled._inner.generation == 2


@pytest.mark.asyncio
async def test_etcd_client_options_enables_large_grpc_message_cap(reset_etcd_pool):
  pooled = await etcd_op.get_etcd_client()
  options = pooled._inner.kwargs.get("options") or {}
  assert options.get("grpc.max_receive_message_length") == 64 * 1024 * 1024
  assert options.get("grpc.keepalive_time_ms") == 30_000


@pytest.mark.asyncio
async def test_pull_from_etcd_by_prefix_paginates_and_recovers_pool(reset_etcd_pool, monkeypatch):
  from types import SimpleNamespace
  from aetcd import rpc as aetcd_rpc

  seen_cursors = []
  range_calls = 0

  class _FakeKVStub:
    def __init__(self, generation: int):
      self.generation = generation

    async def Range(self, request, timeout=None, metadata=None):
      nonlocal range_calls
      range_calls += 1
      seen_cursors.append((self.generation, request.key, request.limit))
      if self.generation == 1 and range_calls == 2:
        raise RuntimeError("unavailable: socket closed")
      if request.key == b"/storagent/quota/uploads/big-app/":
        return SimpleNamespace(
          kvs=[
            SimpleNamespace(key=b"/storagent/quota/uploads/big-app/k1", value=b'{"n":1}', lease=11, mod_revision=10),
            SimpleNamespace(key=b"/storagent/quota/uploads/big-app/k2", value=b'{"n":2}', lease=0, mod_revision=11),
          ],
          more=True,
        )
      return SimpleNamespace(
        kvs=[
          SimpleNamespace(key=b"/storagent/quota/uploads/big-app/k3", value=b'{"n":3}', lease=22, mod_revision=12),
        ],
        more=False,
      )

  class _RangeClient:
    created = 0

    def __init__(self, **kwargs):
      type(self).created += 1
      self.generation = type(self).created
      self.kvstub = _FakeKVStub(self.generation)
      self._timeout = 3
      self.metadata = ()

    async def connect(self):
      return None

    async def get_prefix(self, *_args, **_kwargs):
      raise AssertionError("unbounded get_prefix must not be used when kvstub is available")

    async def close(self):
      return None

  monkeypatch.setattr(etcd_op, "aetcd", type("A", (), {"Client": _RangeClient, "rpc": aetcd_rpc}))
  client = await etcd_op.get_etcd_client()
  result = await etcd_op.pull_from_etcd_by_prefix("quota/uploads/big-app/", client=client, page_size=2)

  assert result == {
    "/storagent/quota/uploads/big-app/k1": {"n": 1},
    "/storagent/quota/uploads/big-app/k2": {"n": 2},
    "/storagent/quota/uploads/big-app/k3": {"n": 3},
  }
  assert _RangeClient.created == 2
  assert seen_cursors == [
    (1, b"/storagent/quota/uploads/big-app/", 2),
    (1, b"/storagent/quota/uploads/big-app/k2\x00", 2),
    (2, b"/storagent/quota/uploads/big-app/k2\x00", 2),
  ]


@pytest.mark.asyncio
async def test_snapshot_read_and_revision_pinned_prefix_scan(reset_etcd_pool, monkeypatch):
  from types import SimpleNamespace
  from aetcd import rpc as aetcd_rpc

  seen_revisions = []

  class _SnapKVStub:
    async def Range(self, request, timeout=None, metadata=None):
      seen_revisions.append((request.key, request.revision))
      if request.range_end == b"":
        return SimpleNamespace(
          header=SimpleNamespace(revision=777),
          kvs=[
            SimpleNamespace(
              key=b"/storagent/quota/admission/apps/app-1",
              value=b'{"compact_reservation_count":2}',
              mod_revision=50,
            )
          ],
        )
      return SimpleNamespace(
        header=SimpleNamespace(revision=778),
        kvs=[
          SimpleNamespace(
            key=b"/storagent/quota/uploads/app-1/o1",
            value=b'{"quota_finalized":false}',
            lease=1,
            mod_revision=51,
          )
        ],
        more=False,
      )

  class _SnapClient:
    def __init__(self, **_kwargs):
      self.kvstub = _SnapKVStub()
      self._timeout = 3
      self.metadata = ()

    async def connect(self):
      return None

    async def close(self):
      return None

  monkeypatch.setattr(etcd_op, "aetcd", type("A", (), {"Client": _SnapClient, "rpc": aetcd_rpc}))
  client = await etcd_op.get_etcd_client()
  val, mod_rev, cluster_rev = await etcd_op.pull_from_etcd_by_key_snapshot(
    "quota/admission/apps/app-1",
    client=client,
  )
  assert val == {"compact_reservation_count": 2}
  assert mod_rev == 50
  assert cluster_rev == 777

  pages = [
    page
    async for page in etcd_op.iter_etcd_prefix_pages(
      "quota/uploads/app-1/",
      client=client,
      revision=cluster_rev,
    )
  ]
  assert len(pages) == 1
  assert seen_revisions == [
    (b"/storagent/quota/admission/apps/app-1", 0),
    (b"/storagent/quota/uploads/app-1/", 777),
  ]
