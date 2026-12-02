"""Unit and integration tests for replication P90 convergence probing."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from bson import ObjectId

from src.modules.public import service as public_service
from src.modules.storage import convergence, operations, readiness, schema


def test_build_probe_payload_generates_exact_random_bytes():
  first = convergence.build_probe_payload("nuc-docker-a", "probe-1", 1, size_bytes=1024)
  second = convergence.build_probe_payload("nuc-docker-a", "probe-2", 2, size_bytes=1024)

  assert len(first) == 1024
  assert len(second) == 1024
  assert first != second
  assert first.startswith(b'{"src":"nuc-docker-a","id":"probe-1","seq":1,')
  assert first.split(b"\n", 1)[1] != second.split(b"\n", 1)[1]


def test_summarize_pair_samples_handles_percentiles_and_timeouts():
  now = datetime(2026, 12, 2, 8, 0, tzinfo=timezone.utc)
  empty = convergence.summarize_pair_samples(
    "beijing",
    "kunshan",
    [],
    poll_timeout_ms=15000.0,
    warning_ms=2000.0,
    critical_ms=10000.0,
  )
  assert empty["status"] == "unknown"
  assert empty["p90_ms"] is None

  # 10 samples: 100..1000ms step 100 => P50=550, P90=910, P99=991
  samples = [
    {"status": "succeeded", "latency_ms": float((i + 1) * 100), "probed_at": now + timedelta(minutes=i)}
    for i in range(10)
  ]
  healthy = convergence.summarize_pair_samples(
    "beijing",
    "kunshan",
    samples,
    poll_timeout_ms=15000.0,
    warning_ms=2000.0,
    critical_ms=10000.0,
  )
  assert healthy["p50_ms"] == 550.0
  assert healthy["p90_ms"] == 910.0
  assert healthy["max_ms"] == 1000.0
  assert healthy["success_rate"] == 100.0
  assert healthy["status"] == "healthy"

  # 2 timeouts out of 10 (>10%) pulls SLA P90 to timeout ceiling and marks critical
  with_timeouts = samples[:8] + [
    {"status": "timeout", "latency_ms": None, "probed_at": now + timedelta(minutes=8)},
    {"status": "timeout", "latency_ms": None, "probed_at": now + timedelta(minutes=9)},
  ]
  critical = convergence.summarize_pair_samples(
    "beijing",
    "kunshan",
    with_timeouts,
    poll_timeout_ms=15000.0,
    warning_ms=2000.0,
    critical_ms=10000.0,
  )
  assert critical["timeout_count"] == 2
  assert critical["p90_ms"] == 15000.0
  assert critical["status"] == "critical"

  all_timeouts = [
    {"status": "timeout", "latency_ms": None, "probed_at": now},
  ]
  timed_out = convergence.summarize_pair_samples(
    "beijing",
    "kunshan",
    all_timeouts,
    poll_timeout_ms=15000.0,
    warning_ms=2000.0,
    critical_ms=10000.0,
  )
  assert timed_out["status"] == "timeout"
  assert timed_out["p90_ms"] is None


def test_build_convergence_overview_builds_dynamic_directed_matrix():
  now = datetime(2026, 12, 2, 8, 30, tzinfo=timezone.utc)
  snapshots = {
    "nuc-docker-a": {
      "updated_at": now.isoformat(),
      "windows": {
        "1h": {
          "nuc-docker-b": {
            "source": "nuc-docker-a",
            "target": "nuc-docker-b",
            "p50_ms": 112.0,
            "p90_ms": 245.5,
            "p99_ms": 310.0,
            "max_ms": 320.0,
            "sample_count": 30,
            "success_count": 30,
            "timeout_count": 0,
            "error_count": 0,
            "success_rate": 100.0,
            "last_probe_at": now.isoformat(),
            "last_latency_ms": 140.0,
            "last_status": "succeeded",
            "status": "healthy",
            "message": "ok",
          },
        },
        "24h": {},
      },
    },
    "nuc-docker-b": {
      "updated_at": now.isoformat(),
      "windows": {
        "1h": {
          "nuc-docker-a": {
            "source": "nuc-docker-b",
            "target": "nuc-docker-a",
            "p50_ms": 980.0,
            "p90_ms": 2400.0,
            "sample_count": 30,
            "success_count": 30,
            "status": "degraded",
          },
        },
        "24h": {},
      },
    },
  }

  overview = convergence.build_convergence_overview_from_snapshots(
    ["nuc-docker-b", "nuc-docker-a"],
    snapshots,
  )
  assert overview["available"] is True
  assert overview["regions"] == ["nuc-docker-a", "nuc-docker-b"]
  assert len(overview["windows"]["1h"]) == 2
  assert overview["worst_pair_1h"] == "nuc-docker-b → nuc-docker-a"
  assert overview["worst_p90_1h_ms"] == 2400.0
  schema.ReplicationConvergenceSummary.model_validate(overview)


@pytest.mark.asyncio
async def test_probe_replication_convergence_once_records_samples_and_publishes(monkeypatch):
  convergence.clear_convergence_caches()
  monkeypatch.setattr(convergence.settings, "REGION", "nuc-docker-a")
  monkeypatch.setattr(convergence.settings, "REPLICATION_CONVERGENCE_ENABLED", True)
  monkeypatch.setattr(convergence.settings, "REPLICATION_PROBE_POLL_TIMEOUT_SECONDS", 5.0)

  servers = [
    SimpleNamespace(
      id=ObjectId(),
      name="nuc-docker-a",
      host="10.32.12.110",
      minio_port=19010,
      access_key="ak",
      secret_key="sk",
      region=SimpleNamespace(name="nuc-docker-a", shown_name="A"),
    ),
    SimpleNamespace(
      id=ObjectId(),
      name="nuc-docker-b",
      host="10.32.12.111",
      minio_port=19010,
      access_key="ak",
      secret_key="sk",
      region=SimpleNamespace(name="nuc-docker-b", shown_name="B"),
    ),
  ]

  async def fake_read_servers():
    return servers

  async def fake_ensure_ready(*, force=False):
    return servers

  monkeypatch.setattr(convergence.storage_crud, "read_minio_server_list", fake_read_servers)
  monkeypatch.setattr(convergence, "ensure_probe_bucket_ready", fake_ensure_ready)

  class FakeNotFoundError(Exception):
    code = "NoSuchVersion"

  class FakeMinioClient:
    def __init__(self, endpoint):
      self.endpoint = endpoint
      self.stat_attempts = 0
      self._http = SimpleNamespace(clear=lambda: None)

    def put_object(self, bucket, key, data, length, content_type=None):
      body = data.read(length)
      assert len(body) == length == 1024
      assert bucket == convergence.settings.REPLICATION_PROBE_BUCKET
      return SimpleNamespace(version_id="ver-123")

    def stat_object(self, bucket, key, version_id=None):
      assert version_id == "ver-123"
      self.stat_attempts += 1
      if self.stat_attempts < 2:
        raise FakeNotFoundError("not replicated yet")
      return SimpleNamespace(version_id="ver-123", size=1024)

  monkeypatch.setattr(
    convergence,
    "_build_probe_minio_client",
    lambda server: FakeMinioClient(f"{server.host}:{server.minio_port}"),
  )

  inserted: list = []

  class FakeCursor:
    def __init__(self, rows):
      self._rows = rows

    async def to_list(self, length=None):
      return list(self._rows)

  async def fake_insert_many(docs):
    inserted.extend(docs)

  sample_col = SimpleNamespace(
    insert_many=fake_insert_many,
    find=lambda *_a, **_kw: FakeCursor(inserted),
  )
  monkeypatch.setattr(
    convergence.ReplicationConvergenceSample,
    "get_motor_collection",
    lambda: sample_col,
  )

  snapshot_col = SimpleNamespace(update_one=AsyncMock())
  monkeypatch.setattr(
    convergence.ReplicationConvergenceSnapshot,
    "get_motor_collection",
    lambda: snapshot_col,
  )

  etcd_pushed: list[tuple[str, dict]] = []
  from src.core import etcd_op

  async def fake_push(key, value):
    etcd_pushed.append((key, value))

  monkeypatch.setattr(etcd_op, "push_to_etcd", fake_push)

  res = await convergence.probe_replication_convergence_once(apply_stagger=False)
  assert res["status"] == "ok"
  assert res["source_region"] == "nuc-docker-a"
  assert res["version_id"] == "ver-123"
  assert len(inserted) == 1
  assert inserted[0]["target_region"] == "nuc-docker-b"
  assert inserted[0]["status"] == "succeeded"
  assert inserted[0]["latency_ms"] is not None and inserted[0]["latency_ms"] >= 0
  snapshot_col.update_one.assert_awaited_once()
  assert len(etcd_pushed) == 1
  assert etcd_pushed[0][0] == "replication_convergence/nuc-docker-a"


@pytest.mark.asyncio
async def test_replication_overview_enriches_convergence_and_hides_probe_from_unmanaged(monkeypatch):
  servers = [
    SimpleNamespace(id=ObjectId(), name="beijing", host="10.32.129.241", minio_port=9000, region=SimpleNamespace(name="beijing", shown_name="北京")),
    SimpleNamespace(id=ObjectId(), name="tianjin", host="10.17.158.115", minio_port=9000, region=SimpleNamespace(name="tianjin", shown_name="天津")),
  ]

  async def fake_read_servers():
    return servers

  async def fake_read_apps():
    return [SimpleNamespace(name="app-a", shown_name="应用A", enabled=True)]

  async def fake_readiness(server_names, bucket_names=None, **_kwargs):
    return {
      "overall": readiness.build_watermark_readiness_from_counts(
        server_names,
        {},
        watermark_at=None,
        cutoff_buffer_seconds=10800,
      ),
      "buckets": {},
    }

  fake_conv = convergence.build_convergence_overview_from_snapshots(
    ["beijing", "tianjin"],
    {
      "beijing": {
        "updated_at": datetime.now(timezone.utc).isoformat(),
        "windows": {
          "1h": {
            "tianjin": {
              "source": "beijing",
              "target": "tianjin",
              "p50_ms": 80.0,
              "p90_ms": 145.0,
              "sample_count": 20,
              "success_count": 20,
              "timeout_count": 0,
              "status": "healthy",
            },
          },
          "24h": {},
        },
      },
    },
  )

  async def fake_convergence(server_names):
    return fake_conv

  async def fake_metrics(source, _bucket, *, timeout):
    target = "tianjin" if source == "beijing" else "beijing"
    endpoint = "10.17.158.115:9000" if target == "tianjin" else "10.32.129.241:9000"
    arn = f"arn:minio:replication::{target}:app-a"
    return True, {
      "replicationstats": {"currStats": {"Stats": {arn: {}}, "queued": {"curr": {"count": 0}}}},
      "remoteTargets": [{"endpoint": endpoint, "arn": arn, "isOnline": True}],
    }, "", 1.0

  async def fake_resync(*_a, **_kw):
    return True, {"resyncInfo": {"target": []}}, "", 1.0

  monkeypatch.setattr(operations.storage_crud, "read_minio_server_list", fake_read_servers)
  monkeypatch.setattr(operations.public_crud, "read_application_list", fake_read_apps)
  monkeypatch.setattr(operations.readiness, "compute_watermark_readiness", fake_readiness)
  monkeypatch.setattr(operations.convergence, "get_replication_convergence_overview", fake_convergence)
  monkeypatch.setattr(operations.minio_op, "get_bucket_replication_metrics", fake_metrics)
  monkeypatch.setattr(operations.minio_op, "get_bucket_replication_resync_status", fake_resync)

  repl = await operations.get_replication_overview()
  assert repl["summary"]["convergence"]["available"] is True
  bj_source = next(s for s in repl["buckets"][0]["sources"] if s["server"] == "beijing")
  assert bj_source["targets"][0]["convergence_p90_ms"] == 145.0
  assert bj_source["targets"][0]["convergence_p50_ms"] == 80.0
  assert bj_source["targets"][0]["convergence_status"] == "healthy"
  schema.ReplicationOperationsResponse.model_validate(repl)

  # Verify unmanaged buckets treats REPLICATION_PROBE_BUCKET as kind="system"
  async def fake_read_names():
    return ["beijing", "tianjin"]

  async def fake_list_buckets(server, *, timeout):
    return True, ["app-a", convergence.settings.REPLICATION_PROBE_BUCKET], "", 1.0

  async def fake_auth_apps():
    return {"app-a": {"enabled": True, "shown_name": "应用A"}}

  async def fake_dispositions():
    return []

  monkeypatch.setattr(operations.storage_crud, "read_minio_server_names", fake_read_names)
  monkeypatch.setattr(operations.minio_op, "list_server_buckets", fake_list_buckets)
  monkeypatch.setattr(operations, "_read_authoritative_application_entries", fake_auth_apps)
  monkeypatch.setattr(operations.storage_crud, "list_unmanaged_bucket_dispositions", fake_dispositions)

  unmanaged = await operations.get_unmanaged_bucket_overview()
  assert len(unmanaged["buckets"]) == 1
  probe_row = unmanaged["buckets"][0]
  assert probe_row["name"] == convergence.settings.REPLICATION_PROBE_BUCKET
  assert probe_row["kind"] == "system"
  assert probe_row["app_shown_name"] == "复制收敛探针"


@pytest.mark.asyncio
async def test_application_validation_rejects_probe_bucket_name():
  with pytest.raises(Exception, match="复制收敛探针"):
    await public_service._validate_application_name("storagent-repl-probe")
