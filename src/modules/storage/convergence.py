"""Directed MinIO replication convergence probing and P50/P90 aggregation."""
from __future__ import annotations

import asyncio
import io
import json
import math
import os
import time
import urllib3
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import uuid4

from beanie.exceptions import CollectionWasNotInitialized
from minio import Minio
from minio.commonconfig import ENABLED
from minio.lifecycleconfig import LifecycleConfig, NoncurrentVersionExpiration, Rule
from minio.versioningconfig import VersioningConfig

from src.configs.configs import settings
from src.modules.storage import crud as storage_crud
from src.modules.storage.model import (
  ReplicationConvergenceSample,
  ReplicationConvergenceSnapshot,
)
from src.utils.helpers import utc_now
from src.utils.logger import logger

PROBE_LIFECYCLE_RULE_ID = "storagent-repl-probe-noncurrent-cleanup"
ETCD_KEY_CONVERGENCE_PREFIX = "replication_convergence/"
CONVERGENCE_WINDOW_DELTAS: dict[str, timedelta] = {
  "1h": timedelta(hours=1),
  "24h": timedelta(hours=24),
}
_POLL_RETRY_CODES = frozenset({"nosuchkey", "nosuchversion", "nosuchobject", "nosuchbucket"})
_POLL_BACKOFF_SECONDS = (0.04, 0.06, 0.08, 0.1, 0.12, 0.15, 0.2, 0.25, 0.35, 0.5, 0.75)

_BOOTSTRAP_CACHE_LOCK = asyncio.Lock()
_BOOTSTRAP_CACHE: dict[str, Any] = {
  "bucket": "",
  "servers": (),
  "checked_at": 0.0,
}
_BOOTSTRAP_CACHE_TTL_SECONDS = 300.0
_OVERVIEW_CACHE_LOCK = asyncio.Lock()
_OVERVIEW_CACHE: dict[str, Any] = {
  "key": None,
  "fetched_at": 0.0,
  "value": None,
}
_OVERVIEW_CACHE_TTL_SECONDS = 5.0
_PROBE_SEQ = 0


def clear_convergence_caches() -> None:
  """Reset process-local bootstrap and overview caches for tests."""
  _BOOTSTRAP_CACHE["bucket"] = ""
  _BOOTSTRAP_CACHE["servers"] = ()
  _BOOTSTRAP_CACHE["checked_at"] = 0.0
  _OVERVIEW_CACHE["key"] = None
  _OVERVIEW_CACHE["fetched_at"] = 0.0
  _OVERVIEW_CACHE["value"] = None


def _utc_aware(value: datetime | None) -> datetime | None:
  if value is None:
    return None
  if value.tzinfo is None:
    return value.replace(tzinfo=timezone.utc)
  return value.astimezone(timezone.utc)


def _server_region_name(server: Any) -> str:
  region_name = getattr(getattr(server, "region", None), "name", None)
  return str(region_name or getattr(server, "name", "") or "").strip()


def probe_object_key(source_region: str) -> str:
  normalized = str(source_region or "").strip().lower() or "unknown"
  return f"probes/{normalized}/canary-1k.bin"


def build_probe_payload(
  source_region: str,
  probe_id: str,
  seq: int,
  size_bytes: int | None = None,
) -> bytes:
  """Generate an exact-size payload with an ASCII tracking header and CSPRNG tail."""
  target_size = max(int(size_bytes or settings.REPLICATION_PROBE_OBJECT_BYTES), 128)
  header = (
    json.dumps(
      {
        "src": str(source_region or ""),
        "id": str(probe_id or ""),
        "seq": int(seq),
        "ts_ns": time.time_ns(),
      },
      separators=(",", ":"),
      ensure_ascii=True,
    )
    + "\n"
  ).encode("ascii")
  if len(header) >= target_size:
    return header[:target_size]
  return header + os.urandom(target_size - len(header))


def compute_percentile(sorted_values: list[float], percentile: float) -> float | None:
  """Linearly interpolated percentile over non-empty ascending float values."""
  if not sorted_values:
    return None
  if len(sorted_values) == 1:
    return round(float(sorted_values[0]), 1)
  clamped = min(max(float(percentile), 0.0), 100.0)
  pos = (len(sorted_values) - 1) * (clamped / 100.0)
  lower = math.floor(pos)
  upper = math.ceil(pos)
  if lower == upper:
    return round(float(sorted_values[lower]), 1)
  weight = pos - lower
  val = sorted_values[lower] + (sorted_values[upper] - sorted_values[lower]) * weight
  return round(float(val), 1)


def summarize_pair_samples(
  source: str,
  target: str,
  samples: list[dict[str, Any]],
  *,
  poll_timeout_ms: float,
  warning_ms: float,
  critical_ms: float,
) -> dict[str, Any]:
  """Compute SLA-aware P50/P90/P99/Max metrics for one directed region pair."""
  total = len(samples)
  if total == 0:
    return {
      "source": source,
      "target": target,
      "p50_ms": None,
      "p90_ms": None,
      "p99_ms": None,
      "max_ms": None,
      "sample_count": 0,
      "success_count": 0,
      "timeout_count": 0,
      "error_count": 0,
      "success_rate": None,
      "last_probe_at": None,
      "last_latency_ms": None,
      "last_status": "unknown",
      "status": "unknown",
      "message": "尚无探针采样",
    }

  ordered = sorted(
    samples,
    key=lambda row: _utc_aware(row.get("probed_at")) or datetime.min.replace(tzinfo=timezone.utc),
  )
  latencies: list[float] = []
  timeout_count = 0
  error_count = 0
  for row in ordered:
    kind = str(row.get("status") or "unknown")
    lat = row.get("latency_ms")
    if kind == "succeeded" and lat is not None:
      latencies.append(max(float(lat), 0.0))
    elif kind == "timeout":
      timeout_count += 1
    else:
      error_count += 1

  success_count = len(latencies)
  success_rate = round((success_count / total) * 100.0, 2)
  latest = ordered[-1]
  last_probe_at = _utc_aware(latest.get("probed_at"))
  last_latency_ms = (
    round(max(float(latest["latency_ms"]), 0.0), 1)
    if latest.get("latency_ms") is not None
    else None
  )
  last_status = str(latest.get("status") or "unknown")

  if success_count == 0:
    status = "timeout" if timeout_count > 0 else "critical"
    message = (
      f"近期 {total} 次探测全部超时（>{int(poll_timeout_ms)}ms）"
      if timeout_count > 0
      else f"近期 {total} 次探测均异常失败"
    )
    return {
      "source": source,
      "target": target,
      "p50_ms": None,
      "p90_ms": None,
      "p99_ms": None,
      "max_ms": None,
      "sample_count": total,
      "success_count": 0,
      "timeout_count": timeout_count,
      "error_count": error_count,
      "success_rate": 0.0,
      "last_probe_at": last_probe_at,
      "last_latency_ms": last_latency_ms,
      "last_status": last_status,
      "status": status,
      "message": message,
    }

  # Include timeouts at the poll ceiling so percentile metrics surface drops when >10% stall.
  effective_sorted = sorted(latencies + [float(poll_timeout_ms)] * timeout_count)
  p50_ms = compute_percentile(effective_sorted, 50.0)
  p90_ms = compute_percentile(effective_sorted, 90.0)
  p99_ms = compute_percentile(effective_sorted, 99.0)
  max_ms = round(max(latencies), 1)

  if (timeout_count / total) > 0.10 or (p90_ms is not None and p90_ms > critical_ms):
    status = "critical"
  elif error_count > 0 or timeout_count > 0 or (p90_ms is not None and p90_ms > warning_ms):
    status = "degraded"
  else:
    status = "healthy"

  message = f"P90 {p90_ms:.0f} ms · P50 {p50_ms:.0f} ms · 成功 {success_count}/{total}"
  return {
    "source": source,
    "target": target,
    "p50_ms": p50_ms,
    "p90_ms": p90_ms,
    "p99_ms": p99_ms,
    "max_ms": max_ms,
    "sample_count": total,
    "success_count": success_count,
    "timeout_count": timeout_count,
    "error_count": error_count,
    "success_rate": success_rate,
    "last_probe_at": last_probe_at,
    "last_latency_ms": last_latency_ms,
    "last_status": last_status,
    "status": status,
    "message": message,
  }


def _build_probe_minio_client(server: Any) -> Minio:
  access_key, secret_key = storage_crud.plain_minio_credentials(server)
  http_client = urllib3.PoolManager(
    timeout=urllib3.Timeout(connect=2.0, read=4.0),
    retries=urllib3.Retry(total=0, backoff_factor=0),
  )
  return Minio(
    f"{server.host}:{server.minio_port}",
    access_key=access_key,
    secret_key=secret_key,
    secure=False,
    http_client=http_client,
  )


def _close_minio_client(client: Any) -> None:
  transport = getattr(client, "_http", None)
  if transport is not None and hasattr(transport, "clear"):
    try:
      transport.clear()
    except Exception:
      pass


def _is_missing_lifecycle(error: BaseException) -> bool:
  code = str(getattr(error, "code", "") or "").strip().lower()
  if code in {"nosuchlifecycleconfiguration", "nosuchbucketlifecycle"}:
    return True
  return "no such lifecycle configuration" in str(error).lower()


def _is_retryable_poll_miss(error: BaseException) -> bool:
  code = str(getattr(error, "code", "") or "").strip().lower().replace("_", "")
  if code in _POLL_RETRY_CODES:
    return True
  status = getattr(error, "status", None) or getattr(error, "response", None)
  if status == 404:
    return True
  text = str(error).lower()
  return any(marker in text for marker in ("nosuchkey", "nosuchversion", "not found", "does not exist"))


def _ensure_probe_bucket_policy_on_server(
  client: Any,
  bucket_name: str,
  noncurrent_days: int,
) -> None:
  if not client.bucket_exists(bucket_name):
    client.make_bucket(bucket_name)

  versioning = client.get_bucket_versioning(bucket_name)
  if str(getattr(versioning, "status", "") or "") != ENABLED:
    client.set_bucket_versioning(bucket_name, VersioningConfig(ENABLED))

  expected_days = max(int(noncurrent_days), 1)
  new_rule = Rule(
    ENABLED,
    rule_id=PROBE_LIFECYCLE_RULE_ID,
    noncurrent_version_expiration=NoncurrentVersionExpiration(
      noncurrent_days=expected_days,
    ),
  )
  try:
    lifecycle = client.get_bucket_lifecycle(bucket_name)
  except Exception as error:
    if not _is_missing_lifecycle(error):
      raise
    lifecycle = None

  rules = list(getattr(lifecycle, "rules", None) or []) if lifecycle is not None else []
  existing = next((r for r in rules if str(getattr(r, "rule_id", "") or "") == PROBE_LIFECYCLE_RULE_ID), None)
  if existing is not None:
    noncurrent = getattr(existing, "noncurrent_version_expiration", None)
    if (
      str(getattr(existing, "status", "") or "") == ENABLED
      and int(getattr(noncurrent, "noncurrent_days", 0) or 0) == expected_days
    ):
      return
    rules = [r for r in rules if str(getattr(r, "rule_id", "") or "") != PROBE_LIFECYCLE_RULE_ID]
  rules.append(new_rule)
  client.set_bucket_lifecycle(bucket_name, LifecycleConfig(rules))


async def ensure_probe_bucket_ready(
  *,
  force: bool = False,
) -> list[Any]:
  """Ensure the dedicated probe bucket, versioning, ILM cleanup, and full-mesh rules exist."""
  servers = await storage_crud.read_minio_server_list()
  servers = sorted(servers, key=_server_region_name)
  server_names = [_server_region_name(s) for s in servers if _server_region_name(s)]
  if len(server_names) < 2:
    return servers

  bucket_name = settings.REPLICATION_PROBE_BUCKET.strip().lower()
  now_mono = time.monotonic()
  if (
    not force
    and _BOOTSTRAP_CACHE["bucket"] == bucket_name
    and _BOOTSTRAP_CACHE["servers"] == tuple(server_names)
    and now_mono - float(_BOOTSTRAP_CACHE["checked_at"]) < _BOOTSTRAP_CACHE_TTL_SECONDS
  ):
    return servers

  async with _BOOTSTRAP_CACHE_LOCK:
    now_mono = time.monotonic()
    if (
      not force
      and _BOOTSTRAP_CACHE["bucket"] == bucket_name
      and _BOOTSTRAP_CACHE["servers"] == tuple(server_names)
      and now_mono - float(_BOOTSTRAP_CACHE["checked_at"]) < _BOOTSTRAP_CACHE_TTL_SECONDS
    ):
      return servers

    from src.core import sync as sync_module

    async def bootstrap_locked():
      await sync_module.refresh_local_aliases()
      noncurrent_days = max(int(settings.REPLICATION_PROBE_NONCURRENT_DAYS), 1)

      async def configure_server(server: Any) -> None:
        client = _build_probe_minio_client(server)
        try:
          await asyncio.to_thread(
            _ensure_probe_bucket_policy_on_server,
            client,
            bucket_name,
            noncurrent_days,
          )
        finally:
          _close_minio_client(client)

      await asyncio.gather(*(configure_server(s) for s in servers))
      await sync_module.setup_bucket_replication(bucket_name, server_names)

    try:
      async with sync_module.application_replication_lock(bucket_name, timeout=15):
        await bootstrap_locked()
    except sync_module.ReplicationLockBusyError:
      logger.info("复制探针桶正在由其他节点初始化，跳过本轮建桶锁竞争")
      return servers
    except Exception as error:
      # Tests or Etcd-less runners might not expose Etcd; try direct idempotent setup once.
      if "etcd" in str(error).lower() or "connect" in str(error).lower():
        await bootstrap_locked()
      else:
        raise

    _BOOTSTRAP_CACHE["bucket"] = bucket_name
    _BOOTSTRAP_CACHE["servers"] = tuple(server_names)
    _BOOTSTRAP_CACHE["checked_at"] = time.monotonic()
  return servers


async def _poll_target_for_version(
  target_server: Any,
  *,
  bucket_name: str,
  object_key: str,
  version_id: str,
  start_monotonic: float,
  timeout_seconds: float,
) -> dict[str, Any]:
  target_region = _server_region_name(target_server)
  deadline = start_monotonic + max(float(timeout_seconds), 1.0)
  client = _build_probe_minio_client(target_server)
  step = 0
  try:
    while True:
      try:
        await asyncio.to_thread(
          client.stat_object,
          bucket_name,
          object_key,
          version_id=version_id,
        )
        latency_ms = round(max((time.monotonic() - start_monotonic) * 1000.0, 0.0), 1)
        return {
          "target_region": target_region,
          "status": "succeeded",
          "latency_ms": latency_ms,
          "error": "",
        }
      except Exception as error:
        if not _is_retryable_poll_miss(error):
          return {
            "target_region": target_region,
            "status": "error",
            "latency_ms": None,
            "error": str(error)[:240],
          }
      remaining = deadline - time.monotonic()
      if remaining <= 0:
        return {
          "target_region": target_region,
          "status": "timeout",
          "latency_ms": None,
          "error": f"超过 {timeout_seconds:g}s 未在目标端观测到版本 {version_id}",
        }
      delay = _POLL_BACKOFF_SECONDS[min(step, len(_POLL_BACKOFF_SECONDS) - 1)]
      step += 1
      await asyncio.sleep(min(delay, remaining))
  finally:
    _close_minio_client(client)


def _window_docs_to_serializable(windows: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
  out: dict[str, dict[str, Any]] = {}
  for win_key, targets in windows.items():
    out[win_key] = {}
    for target, row in targets.items():
      item = dict(row)
      if isinstance(item.get("last_probe_at"), datetime):
        item["last_probe_at"] = item["last_probe_at"].isoformat()
      out[win_key][target] = item
  return out


async def _rebuild_source_windows(
  source_region: str,
  target_regions: list[str],
  now: datetime,
) -> dict[str, dict[str, Any]]:
  max_delta = max(CONVERGENCE_WINDOW_DELTAS.values())
  cutoff = now - max_delta
  rows = await ReplicationConvergenceSample.get_motor_collection().find({
    "source_region": source_region,
    "probed_at": {"$gte": cutoff},
  }).to_list(length=None)

  raw_rows = [
    {
      "target_region": str(row.get("target_region") or ""),
      "status": str(row.get("status") or "unknown"),
      "latency_ms": row.get("latency_ms"),
      "probed_at": _utc_aware(row.get("probed_at")),
    }
    for row in rows
  ]
  poll_timeout_ms = float(settings.REPLICATION_PROBE_POLL_TIMEOUT_SECONDS) * 1000.0
  warning_ms = float(settings.REPLICATION_CONVERGENCE_WARNING_MS)
  critical_ms = float(settings.REPLICATION_CONVERGENCE_CRITICAL_MS)

  windows: dict[str, dict[str, Any]] = {}
  for win_name, delta in CONVERGENCE_WINDOW_DELTAS.items():
    win_start = now - delta
    per_target: dict[str, list[dict[str, Any]]] = {t: [] for t in target_regions}
    for row in raw_rows:
      probed_at = row["probed_at"]
      if probed_at is None or probed_at < win_start:
        continue
      target = row["target_region"]
      if target in per_target:
        per_target[target].append(row)
    windows[win_name] = {
      target: summarize_pair_samples(
        source_region,
        target,
        per_target.get(target, []),
        poll_timeout_ms=poll_timeout_ms,
        warning_ms=warning_ms,
        critical_ms=critical_ms,
      )
      for target in target_regions
    }
  return windows


async def _persist_source_snapshot(
  source_region: str,
  bucket_name: str,
  payload_bytes: int,
  updated_at: datetime,
  windows: dict[str, dict[str, Any]],
) -> None:
  serializable = _window_docs_to_serializable(windows)
  col = ReplicationConvergenceSnapshot.get_motor_collection()
  await col.update_one(
    {"source_region": source_region},
    {
      "$set": {
        "source_region": source_region,
        "probe_bucket": bucket_name,
        "payload_bytes": payload_bytes,
        "updated_at": updated_at,
        "windows": serializable,
      }
    },
    upsert=True,
  )
  try:
    from src.core import etcd_op

    async with asyncio.timeout(3.0):
      await etcd_op.push_to_etcd(
        f"{ETCD_KEY_CONVERGENCE_PREFIX}{source_region}",
        {
          "source_region": source_region,
          "probe_bucket": bucket_name,
          "payload_bytes": payload_bytes,
          "updated_at": updated_at.isoformat(),
          "windows": serializable,
        },
      )
  except Exception as error:
    logger.warning("发布复制收敛快照到 Etcd 失败 region={} error={}", source_region, error)


async def probe_replication_convergence_once(*, apply_stagger: bool = True) -> dict[str, Any]:
  """Run one directed canary write + concurrent target polling round for the local region."""
  global _PROBE_SEQ
  if not settings.REPLICATION_CONVERGENCE_ENABLED:
    return {"status": "disabled"}

  local_region = str(settings.REGION).strip().lower()
  servers = await storage_crud.read_minio_server_list()
  servers_by_region = {
    _server_region_name(s).lower(): s
    for s in servers
    if _server_region_name(s)
  }
  ordered_regions = sorted(servers_by_region)
  if len(ordered_regions) < 2 or local_region not in servers_by_region:
    return {"status": "skipped", "reason": "insufficient_or_unregistered_region", "region": local_region}

  if apply_stagger:
    rank = ordered_regions.index(local_region)
    stagger_seconds = min(rank * 3.0, 12.0)
    if stagger_seconds > 0:
      await asyncio.sleep(stagger_seconds)

  servers = await ensure_probe_bucket_ready()
  source_server = servers_by_region[local_region]
  target_servers = [servers_by_region[r] for r in ordered_regions if r != local_region]
  target_regions = [_server_region_name(s) for s in target_servers]
  source_region = _server_region_name(source_server)

  bucket_name = settings.REPLICATION_PROBE_BUCKET.strip().lower()
  object_key = probe_object_key(source_region)
  _PROBE_SEQ += 1
  probe_id = uuid4().hex[:12]
  payload = build_probe_payload(
    source_region,
    probe_id,
    _PROBE_SEQ,
    size_bytes=settings.REPLICATION_PROBE_OBJECT_BYTES,
  )

  source_client = _build_probe_minio_client(source_server)
  version_id = ""
  t0 = 0.0
  try:
    def do_put():
      return source_client.put_object(
        bucket_name,
        object_key,
        io.BytesIO(payload),
        len(payload),
        content_type="application/octet-stream",
      )

    try:
      result = await asyncio.to_thread(do_put)
      t0 = time.monotonic()
    except Exception as error:
      if _is_retryable_poll_miss(error):
        await ensure_probe_bucket_ready(force=True)
        result = await asyncio.to_thread(do_put)
        t0 = time.monotonic()
      else:
        raise
    version_id = str(getattr(result, "version_id", "") or "")
  finally:
    _close_minio_client(source_client)

  probed_at = utc_now()
  expires_at = probed_at + timedelta(days=max(int(settings.REPLICATION_PROBE_RETENTION_DAYS), 1))
  poll_timeout = float(settings.REPLICATION_PROBE_POLL_TIMEOUT_SECONDS)

  if not version_id:
    outcomes = [
      {
        "target_region": target_region,
        "status": "error",
        "latency_ms": None,
        "error": "源站 put_object 未返回 version_id，请检查探针桶版本控制状态",
      }
      for target_region in target_regions
    ]
  else:
    outcomes = list(
      await asyncio.gather(
        *(
          _poll_target_for_version(
            target_server,
            bucket_name=bucket_name,
            object_key=object_key,
            version_id=version_id,
            start_monotonic=t0,
            timeout_seconds=poll_timeout,
          )
          for target_server in target_servers
        )
      )
    )

  docs = [
    {
      "probe_id": probe_id,
      "source_region": source_region,
      "target_region": item["target_region"],
      "bucket": bucket_name,
      "object_key": object_key,
      "version_id": version_id,
      "payload_bytes": len(payload),
      "status": item["status"],
      "latency_ms": item["latency_ms"],
      "error": item["error"],
      "probed_at": probed_at,
      "expires_at": expires_at,
    }
    for item in outcomes
  ]
  if docs:
    await ReplicationConvergenceSample.get_motor_collection().insert_many(docs)

  windows = await _rebuild_source_windows(source_region, target_regions, probed_at)
  await _persist_source_snapshot(source_region, bucket_name, len(payload), probed_at, windows)
  clear_convergence_caches()

  return {
    "status": "ok",
    "source_region": source_region,
    "probe_id": probe_id,
    "version_id": version_id,
    "targets": outcomes,
  }


def _parse_iso_dt(value: Any) -> datetime | None:
  if value is None:
    return None
  if isinstance(value, datetime):
    return _utc_aware(value)
  try:
    return _utc_aware(datetime.fromisoformat(str(value)))
  except (TypeError, ValueError):
    return None


def _normalize_pair_entry(
  source: str,
  target: str,
  raw: dict[str, Any] | None,
) -> dict[str, Any]:
  if not isinstance(raw, dict):
    return summarize_pair_samples(
      source,
      target,
      [],
      poll_timeout_ms=float(settings.REPLICATION_PROBE_POLL_TIMEOUT_SECONDS) * 1000.0,
      warning_ms=float(settings.REPLICATION_CONVERGENCE_WARNING_MS),
      critical_ms=float(settings.REPLICATION_CONVERGENCE_CRITICAL_MS),
    )
  return {
    "source": source,
    "target": target,
    "p50_ms": raw.get("p50_ms"),
    "p90_ms": raw.get("p90_ms"),
    "p99_ms": raw.get("p99_ms"),
    "max_ms": raw.get("max_ms"),
    "sample_count": int(raw.get("sample_count") or 0),
    "success_count": int(raw.get("success_count") or 0),
    "timeout_count": int(raw.get("timeout_count") or 0),
    "error_count": int(raw.get("error_count") or 0),
    "success_rate": raw.get("success_rate"),
    "last_probe_at": _parse_iso_dt(raw.get("last_probe_at")),
    "last_latency_ms": raw.get("last_latency_ms"),
    "last_status": str(raw.get("last_status") or "unknown"),
    "status": str(raw.get("status") or "unknown"),
    "message": str(raw.get("message") or ""),
  }


def build_convergence_overview_from_snapshots(
  server_names: list[str],
  snapshots_by_source: dict[str, dict[str, Any]],
) -> dict[str, Any]:
  """Assemble the N x (N-1) convergence matrix cleanly without performing I/O."""
  regions = sorted({str(name).strip() for name in server_names if str(name).strip()})
  windows_out: dict[str, list[dict[str, Any]]] = {"1h": [], "24h": []}
  latest_ts: datetime | None = None
  any_samples = False

  snapshots_lower = {
    str(key).strip().lower(): value
    for key, value in snapshots_by_source.items()
    if str(key).strip()
  }

  for win_name in ("1h", "24h"):
    rows: list[dict[str, Any]] = []
    for src in regions:
      snap = snapshots_by_source.get(src) or snapshots_lower.get(src.lower()) or {}
      updated_at = _parse_iso_dt(snap.get("updated_at"))
      if updated_at is not None and (latest_ts is None or updated_at > latest_ts):
        latest_ts = updated_at
      win_map = (snap.get("windows") or {}).get(win_name) or {}
      for dst in regions:
        if src == dst:
          continue
        entry = _normalize_pair_entry(src, dst, win_map.get(dst))
        if entry["sample_count"] > 0:
          any_samples = True
        rows.append(entry)
    windows_out[win_name] = rows

  def worst_for(rows: list[dict[str, Any]]) -> tuple[str, float | None]:
    measured = [r for r in rows if r["p90_ms"] is not None]
    if not measured:
      timed_out = [r for r in rows if r["status"] in {"timeout", "critical"}]
      if timed_out:
        r0 = timed_out[0]
        return f"{r0['source']} → {r0['target']}", None
      return "", None
    worst = max(measured, key=lambda r: float(r["p90_ms"]))
    return f"{worst['source']} → {worst['target']}", float(worst["p90_ms"])

  worst_pair_1h, worst_p90_1h_ms = worst_for(windows_out["1h"])
  worst_pair_24h, worst_p90_24h_ms = worst_for(windows_out["24h"])

  return {
    "enabled": bool(settings.REPLICATION_CONVERGENCE_ENABLED),
    "available": any_samples,
    "method": "canary_probe",
    "probe_bucket": settings.REPLICATION_PROBE_BUCKET,
    "payload_bytes": int(settings.REPLICATION_PROBE_OBJECT_BYTES),
    "interval_seconds": float(settings.REPLICATION_PROBE_INTERVAL_SECONDS),
    "poll_timeout_seconds": float(settings.REPLICATION_PROBE_POLL_TIMEOUT_SECONDS),
    "warning_ms": float(settings.REPLICATION_CONVERGENCE_WARNING_MS),
    "critical_ms": float(settings.REPLICATION_CONVERGENCE_CRITICAL_MS),
    "generated_at": latest_ts,
    "regions": regions,
    "windows": windows_out,
    "worst_pair_1h": worst_pair_1h,
    "worst_p90_1h_ms": worst_p90_1h_ms,
    "worst_pair_24h": worst_pair_24h,
    "worst_p90_24h_ms": worst_p90_24h_ms,
    "message": (
      f"基于 {int(settings.REPLICATION_PROBE_OBJECT_BYTES)} B 错峰随机探针统计各向复制完成 90% 收敛耗时"
      if any_samples
      else "等待各地区 Celery 探针写入并完成首轮复制收敛统计"
    ),
  }


async def _load_source_snapshots(regions: list[str]) -> dict[str, dict[str, Any]]:
  snapshots: dict[str, dict[str, Any]] = {}
  try:
    from src.core import etcd_op

    async def read_etcd(region: str) -> tuple[str, dict[str, Any] | None]:
      region_key = region.strip().lower()
      try:
        async with asyncio.timeout(1.5):
          payload = await etcd_op.pull_from_etcd_by_key(f"{ETCD_KEY_CONVERGENCE_PREFIX}{region_key}")
          if isinstance(payload, dict):
            return region_key, payload
      except Exception:
        pass
      return region_key, None

    results = await asyncio.gather(*(read_etcd(r) for r in regions))
    for region_key, payload in results:
      if payload is not None:
        snapshots[region_key] = payload
  except Exception:
    pass

  missing = [r for r in regions if r.strip().lower() not in snapshots]
  if missing:
    missing_keys = sorted({r.strip().lower() for r in missing} | set(missing))
    try:
      docs = await ReplicationConvergenceSnapshot.get_motor_collection().find(
        {"source_region": {"$in": missing_keys}},
      ).to_list(length=None)
      for doc in docs:
        snapshots[str(doc.get("source_region") or "").strip().lower()] = {
          "source_region": doc.get("source_region"),
          "probe_bucket": doc.get("probe_bucket"),
          "payload_bytes": doc.get("payload_bytes"),
          "updated_at": doc.get("updated_at"),
          "windows": doc.get("windows"),
        }
    except (CollectionWasNotInitialized, RuntimeError):
      pass
    except Exception as error:
      logger.warning("读取本地 Mongo 复制收敛快照失败: {}", error)
  return snapshots


async def get_replication_convergence_overview(server_names: list[str]) -> dict[str, Any]:
  """Read pre-aggregated cross-region convergence metrics without scanning MinIO."""
  regions = sorted({str(name).strip() for name in server_names if str(name).strip()})
  if not settings.REPLICATION_CONVERGENCE_ENABLED or len(regions) < 2:
    return build_convergence_overview_from_snapshots(regions, {})

  cache_key = tuple(regions)
  now_mono = time.monotonic()
  if (
    _OVERVIEW_CACHE["key"] == cache_key
    and _OVERVIEW_CACHE["value"] is not None
    and now_mono - float(_OVERVIEW_CACHE["fetched_at"]) < _OVERVIEW_CACHE_TTL_SECONDS
  ):
    return _OVERVIEW_CACHE["value"]

  async with _OVERVIEW_CACHE_LOCK:
    now_mono = time.monotonic()
    if (
      _OVERVIEW_CACHE["key"] == cache_key
      and _OVERVIEW_CACHE["value"] is not None
      and now_mono - float(_OVERVIEW_CACHE["fetched_at"]) < _OVERVIEW_CACHE_TTL_SECONDS
    ):
      return _OVERVIEW_CACHE["value"]

    snapshots = await _load_source_snapshots(regions)
    overview = build_convergence_overview_from_snapshots(regions, snapshots)
    _OVERVIEW_CACHE["key"] = cache_key
    _OVERVIEW_CACHE["fetched_at"] = time.monotonic()
    _OVERVIEW_CACHE["value"] = overview
    return overview
