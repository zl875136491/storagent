"""Operational views and safe maintenance actions for managed MinIO sites."""
from __future__ import annotations

import asyncio
import re
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Any

from pymongo import ReturnDocument

from src.configs.configs import settings
from src.configs.consts import is_virtual_storage_bucket
from src.core import audit, metrics as metrics_mod, minio_op
from src.core.exception import CustomException, ErrorDesc
from src.modules.public import crud as public_crud
from src.modules.storage import convergence, crud as storage_crud, readiness
from src.modules.storage.model import StorageOperation
from src.utils.helpers import utc_now
from src.utils.logger import logger


_ALIAS_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_DURATION_RE = re.compile(r"^(?:[0-9]+(?:ms|s|m|h|d|w))+$")
_background_tasks: set[asyncio.Task] = set()


def _local_region() -> str:
  return str(settings.REGION).strip().lower()


class StorageOperationLockBusy(RuntimeError):
  pass


class StorageOperationNotFoundError(RuntimeError):
  """The consuming worker cannot find the operation in its local MongoDB."""


class StorageOperationRegionMismatchError(RuntimeError):
  """The persisted operation does not belong to the executing Region."""


@asynccontextmanager
async def _distributed_operation_lock(name: str):
  """Prevent the five regional backends from starting the same repair."""
  from src.core import etcd_op

  client = await etcd_op.get_etcd_client()
  ttl = max(int(settings.REPLICATION_LOCK_TTL_SECONDS), 30)
  lock = client.lock(f"/storagent/locks/storage-operation/{name}".encode(), ttl=ttl)
  acquired = False
  refresh_job = None

  async def refresh_lock():
    while True:
      await asyncio.sleep(max(ttl / 3, 5))
      await lock.refresh()

  try:
    acquired = await lock.acquire(timeout=0)
    if not acquired:
      raise StorageOperationLockBusy(f"{name} 已由其他区域执行")
    refresh_job = asyncio.create_task(refresh_lock())
    yield
  finally:
    if refresh_job is not None:
      refresh_job.cancel()
      try:
        await refresh_job
      except asyncio.CancelledError:
        pass
      except Exception as e:
        logger.warning(f"存储运维锁续租失败 {name}: {e}")
    if acquired:
      try:
        await lock.release()
      except Exception as e:
        logger.warning(f"存储运维锁释放失败 {name}: {e}")
    try:
      await client.close()
    except Exception:
      pass


def _as_int(value: Any) -> int:
  try:
    return int(value or 0)
  except (TypeError, ValueError):
    return 0


def _as_float(value: Any) -> float:
  try:
    return float(value or 0)
  except (TypeError, ValueError):
    return 0.0


def _as_bool(value: Any) -> bool:
  if isinstance(value, bool):
    return value
  if isinstance(value, str):
    return value.strip().lower() in ("1", "true", "yes", "on")
  return bool(value)


def _ns_to_ms(value: Any) -> float:
  return _as_float(value) / 1_000_000


def _ns_to_seconds(value: Any) -> float:
  return _as_float(value) / 1_000_000_000


def _safe_datetime(value: Any) -> Any:
  if not value or str(value).startswith("0001-"):
    return None
  return value


def _status_reason(
  code: str,
  message: str,
  value: Any = None,
  *,
  severity: str = "info",
) -> dict[str, Any]:
  return {
    "code": code,
    "message": message,
    "value": value,
    "severity": severity,
  }


def _validate_alias(value: str, field: str = "server") -> str:
  normalized = value.strip()
  if not _ALIAS_RE.fullmatch(normalized):
    raise CustomException(ErrorDesc.INVALID_PARAMS, f"{field} 格式不合法")
  return normalized


def _validate_bucket(value: str) -> str:
  # Keep the exact same bucket constraints used by topology management.
  from src.modules.storage.service import _validate_bucket_name
  return _validate_bucket_name(value)


def _endpoint_key(value: str) -> str:
  endpoint = str(value or "").strip().rstrip("/")
  endpoint = re.sub(r"^https?://", "", endpoint, flags=re.IGNORECASE)
  return endpoint.lower()


def _operation_dict(operation: StorageOperation | None) -> dict[str, Any] | None:
  if not operation:
    return None
  return {
    "id": str(operation.id),
    "kind": operation.kind,
    "status": operation.status,
    "server": operation.server,
    "bucket": operation.bucket,
    "target": operation.target,
    "actor": operation.actor,
    "message": operation.message,
    "result": operation.result,
    "origin_region": str(getattr(operation, "origin_region", "") or ""),
    "celery_task_id": str(getattr(operation, "celery_task_id", "") or ""),
    "dispatch_attempts": max(int(getattr(operation, "dispatch_attempts", 0) or 0), 0),
    "dispatched_at": getattr(operation, "dispatched_at", None),
    "created_at": operation.created_at,
    "started_at": operation.started_at,
    "finished_at": operation.finished_at,
  }


def _pool_totals(pools: Any) -> tuple[int, int, int]:
  capacity = 0
  used = 0
  healing = 0
  if not isinstance(pools, dict):
    return capacity, used, healing
  for pool in pools.values():
    if not isinstance(pool, dict):
      continue
    for item in pool.values():
      if not isinstance(item, dict):
        continue
      capacity += _as_int(item.get("rawCapacity"))
      used += _as_int(item.get("rawUsage"))
      healing += _as_int(item.get("healDisks"))
  return capacity, used, healing


def _percent(numerator: int, denominator: int) -> float:
  if denominator <= 0:
    return 0.0
  return round(max(min(numerator / denominator * 100, 100.0), 0.0), 2)


def _health_thresholds() -> tuple[float, float, float, float, float]:
  """Normalize health settings so invalid deployment values cannot hide alerts."""
  warning = min(max(float(settings.MINIO_DRIVE_WARNING_PERCENT), 1.0), 99.0)
  critical = min(max(float(settings.MINIO_DRIVE_CRITICAL_PERCENT), warning), 100.0)
  inode_warning = min(max(float(settings.MINIO_DRIVE_INODE_WARNING_PERCENT), 1.0), 99.0)
  inode_critical = min(max(float(settings.MINIO_DRIVE_INODE_CRITICAL_PERCENT), inode_warning), 100.0)
  skew = min(max(float(settings.MINIO_DRIVE_CAPACITY_SKEW_PERCENT), 0.0), 99.0)
  return warning, critical, inode_warning, inode_critical, skew


def _evaluate_drive_health(drives: list[dict[str, Any]]) -> None:
  """Add Storagent write-capacity health to MinIO's native drive state.

  MinIO reports ``state=ok`` when a drive is attached and readable. That
  state does not guarantee that another object can be written, so disk space,
  inodes, and erasure-set capacity skew are evaluated independently.
  """
  warning, critical, inode_warning, inode_critical, skew_limit = _health_thresholds()
  totals = [item["total_bytes"] for item in drives if item["total_bytes"] > 0]
  largest_total = max(totals, default=0)

  for item in drives:
    native_state = item["state"].strip().lower()
    reasons: list[str] = []
    usage_percent = _percent(item["used_bytes"], item["total_bytes"])
    inode_total = item["used_inodes"] + item["free_inodes"]
    inode_usage_percent = _percent(item["used_inodes"], inode_total)
    capacity_skew = bool(
      skew_limit > 0
      and largest_total > 0
      and item["total_bytes"] > 0
      and item["total_bytes"] < largest_total * (1 - skew_limit / 100)
    )

    health = "healthy"
    if native_state not in ("ok", "online", "healthy"):
      health = "offline"
      reasons.append(f"MinIO 磁盘状态为 {item['state']}")
    elif (
      (item["total_bytes"] > 0 and item["available_bytes"] <= 0)
      or (inode_total > 0 and item["free_inodes"] <= 0)
    ):
      health = "critical"
      reasons.append("磁盘空间或 inode 已耗尽，无法保证继续写入")
    elif usage_percent >= critical or inode_usage_percent >= inode_critical:
      health = "critical"
      reasons.append(
        f"容量 {usage_percent:.1f}% / inode {inode_usage_percent:.1f}% 已达到严重阈值"
        f"（剩余 {item['available_bytes']}B，空闲 inode {item['free_inodes']}）"
      )
    elif usage_percent >= warning or inode_usage_percent >= inode_warning:
      health = "warning"
      reasons.append(f"容量 {usage_percent:.1f}% / inode {inode_usage_percent:.1f}% 已达到预警阈值")

    if capacity_skew:
      reasons.append(f"容量显著低于同一 Erasure Set 最大盘 {largest_total}B")
      if health == "healthy":
        health = "warning"

    item.update({
      "health": health,
      "health_reasons": reasons,
      "usage_percent": usage_percent,
      "inode_usage_percent": inode_usage_percent,
      "capacity_skew": capacity_skew,
    })


def parse_cluster_admin_info(
  server: Any,
  payload: dict[str, Any],
  *,
  elapsed_ms: float,
  checked_at: datetime,
) -> dict[str, Any]:
  info = payload.get("info") if isinstance(payload.get("info"), dict) else payload
  backend = info.get("backend") if isinstance(info.get("backend"), dict) else {}
  server_entries = info.get("servers") if isinstance(info.get("servers"), list) else []
  drives: list[dict[str, Any]] = []
  versions: list[str] = []
  uptime = 0
  for entry in server_entries:
    if not isinstance(entry, dict):
      continue
    uptime = max(uptime, _as_int(entry.get("uptime")))
    if entry.get("version"):
      versions.append(str(entry["version"]))
    for drive in entry.get("drives") or []:
      if not isinstance(drive, dict):
        continue
      metrics = drive.get("metrics") if isinstance(drive.get("metrics"), dict) else {}
      drives.append({
        "endpoint": str(drive.get("endpoint") or ""),
        "path": str(drive.get("path") or ""),
        "state": str(drive.get("state") or "unknown"),
        "total_bytes": _as_int(drive.get("totalspace")),
        "used_bytes": _as_int(drive.get("usedspace")),
        "available_bytes": _as_int(drive.get("availspace")),
        "used_inodes": _as_int(drive.get("used_inodes")),
        "free_inodes": _as_int(drive.get("free_inodes")),
        "waiting_operations": _as_int(metrics.get("totalWaiting")),
      })

  _evaluate_drive_health(drives)

  raw_capacity, raw_used, healing_disks = _pool_totals(info.get("pools"))
  if raw_capacity <= 0:
    raw_capacity = sum(item["total_bytes"] for item in drives)
  if raw_used <= 0:
    raw_used = sum(item["used_bytes"] for item in drives)
  online_disks = _as_int(backend.get("onlineDisks"))
  offline_disks = _as_int(backend.get("offlineDisks"))
  if not online_disks and drives:
    online_disks = sum(item["state"].lower() in ("ok", "online") for item in drives)
  if not offline_disks and drives:
    offline_disks = sum(item["state"].lower() not in ("ok", "online") for item in drives)

  mode = str(info.get("mode") or "").lower()
  warning_disks = sum(item["health"] == "warning" for item in drives)
  critical_disks = sum(item["health"] == "critical" for item in drives)
  health_reasons = [reason for item in drives for reason in item["health_reasons"]]
  critical = critical_disks > 0
  degraded = (
    mode != "online"
    or offline_disks > 0
    or healing_disks > 0
    or warning_disks > 0
    or critical_disks > 0
    or any(item["state"].lower() not in ("ok", "online") for item in drives)
  )
  region = getattr(server, "region", None)
  usage = info.get("usage") if isinstance(info.get("usage"), dict) else {}
  buckets = info.get("buckets") if isinstance(info.get("buckets"), dict) else {}
  objects = info.get("objects") if isinstance(info.get("objects"), dict) else {}
  versions_info = info.get("versions") if isinstance(info.get("versions"), dict) else {}
  markers = info.get("deletemarkers") if isinstance(info.get("deletemarkers"), dict) else {}
  return {
    "id": str(server.id),
    "server": server.name,
    "region": str(getattr(region, "name", server.name)),
    "shown_name": str(getattr(region, "shown_name", server.name)),
    "endpoint": f"{server.host}:{server.minio_port}",
    "status": "critical" if critical else ("degraded" if degraded else "online"),
    "reachable": True,
    "error": "",
    "checked_at": checked_at,
    "command_latency_ms": elapsed_ms,
    "version": ", ".join(sorted(set(versions))),
    "uptime_seconds": uptime,
    "bucket_count": _as_int(buckets.get("count")),
    "object_count": _as_int(objects.get("count")),
    "version_count": _as_int(versions_info.get("count")),
    "delete_marker_count": _as_int(markers.get("count")),
    "logical_usage_bytes": _as_int(usage.get("size")),
    "raw_capacity_bytes": raw_capacity,
    "raw_used_bytes": raw_used,
    "online_disks": online_disks,
    "offline_disks": offline_disks,
    "healing_disks": healing_disks,
    "warning_disks": warning_disks,
    "critical_disks": critical_disks,
    "health_reasons": health_reasons,
    "drives": drives,
  }


async def get_cluster_health_overview(*, max_concurrency: int | None = None) -> dict[str, Any]:
  checked_at = utc_now()
  servers = await storage_crud.read_minio_server_list()
  semaphore = asyncio.Semaphore(max(int(max_concurrency or 5), 1))

  async def inspect(server: Any) -> dict[str, Any]:
    async with semaphore:
      success, payload, error, elapsed_ms = await minio_op.get_cluster_admin_info(
        server.name,
        timeout=settings.MINIO_OPERATION_TIMEOUT_SECONDS,
      )
    if success:
      return parse_cluster_admin_info(
        server,
        payload,
        elapsed_ms=elapsed_ms,
        checked_at=checked_at,
      )
    region = getattr(server, "region", None)
    return {
      "id": str(server.id),
      "server": server.name,
      "region": str(getattr(region, "name", server.name)),
      "shown_name": str(getattr(region, "shown_name", server.name)),
      "endpoint": f"{server.host}:{server.minio_port}",
      "status": "offline",
      "reachable": False,
      "error": error,
      "checked_at": checked_at,
      "command_latency_ms": elapsed_ms,
    }

  clusters = await asyncio.gather(*(inspect(server) for server in servers))
  readiness_bundle = await readiness.compute_watermark_readiness(
    [item["server"] for item in clusters],
  )
  overall_readiness = readiness_bundle["overall"]
  region_readiness = {
    row["region"]: row for row in overall_readiness.get("regions") or []
  }
  for cluster in clusters:
    row = region_readiness.get(cluster["server"])
    if row and overall_readiness.get("available"):
      cluster["readiness_percent"] = row["readiness_percent"]
      cluster["readiness_compliant"] = row["compliant"]
      cluster["readiness_object_count"] = row["object_count"]
      cluster["readiness_baseline_count"] = overall_readiness.get("baseline_object_count")
      cluster["readiness_watermark_at"] = overall_readiness.get("watermark_at")
    else:
      cluster["readiness_percent"] = None
      cluster["readiness_compliant"] = None
      cluster["readiness_object_count"] = None
      cluster["readiness_baseline_count"] = None
      cluster["readiness_watermark_at"] = overall_readiness.get("watermark_at")

  online = sum(item["status"] == "online" for item in clusters)
  degraded = sum(item["status"] == "degraded" for item in clusters)
  critical = sum(item["status"] == "critical" for item in clusters)
  offline = sum(item["status"] == "offline" for item in clusters)
  overall = "offline" if not clusters or offline == len(clusters) else (
    "critical" if critical else ("degraded" if offline or degraded else "online")
  )
  summary = {
    "status": overall,
    "cluster_count": len(clusters),
    "online_clusters": online,
    "degraded_clusters": degraded,
    "critical_clusters": critical,
    "offline_clusters": offline,
    "online_disks": sum(_as_int(item.get("online_disks")) for item in clusters),
    "offline_disks": sum(_as_int(item.get("offline_disks")) for item in clusters),
    "healing_disks": sum(_as_int(item.get("healing_disks")) for item in clusters),
    "warning_disks": sum(_as_int(item.get("warning_disks")) for item in clusters),
    "critical_disks": sum(_as_int(item.get("critical_disks")) for item in clusters),
    "raw_capacity_bytes": sum(_as_int(item.get("raw_capacity_bytes")) for item in clusters),
    "raw_used_bytes": sum(_as_int(item.get("raw_used_bytes")) for item in clusters),
    "logical_usage_bytes": sum(_as_int(item.get("logical_usage_bytes")) for item in clusters),
    "object_count": sum(_as_int(item.get("object_count")) for item in clusters),
    "readiness": overall_readiness,
  }
  return {
    "generated_at": checked_at,
    "auto_heal_enabled": settings.AUTO_HEAL_ENABLED,
    "auto_heal_authority_region": settings.SYNC_AUTHORITY_REGION,
    "summary": summary,
    "clusters": clusters,
  }


def _rate_by_arn(replication_stats: dict[str, Any]) -> dict[str, float]:
  result: dict[str, float] = {}
  queue_stats = replication_stats.get("queueStats")
  if not isinstance(queue_stats, dict):
    return result
  for node in queue_stats.get("nodes") or []:
    if not isinstance(node, dict):
      continue
    for arn, rate_info in (node.get("tgtTransferStats") or {}).items():
      if not isinstance(rate_info, dict):
        continue
      total = rate_info.get("Total") if isinstance(rate_info.get("Total"), dict) else {}
      result[str(arn)] = result.get(str(arn), 0.0) + _as_float(total.get("currRate"))
  return result


def parse_replication_resync_status(payload: dict[str, Any]) -> dict[str, dict[str, Any]]:
  """Normalize mc resync status entries and index them by remote ARN."""
  resync_info = payload.get("resyncInfo")
  if not isinstance(resync_info, dict):
    return {}
  targets = resync_info.get("target")
  if isinstance(targets, dict):
    targets = [targets]
  if not isinstance(targets, list):
    return {}

  status_map = {
    "ongoing": "running",
    "running": "running",
    "pending": "running",
    "started": "running",
    "starting": "running",
    "completed": "completed",
    "complete": "completed",
    "failed": "failed",
    "cancelled": "failed",
    "canceled": "failed",
  }
  result: dict[str, dict[str, Any]] = {}
  for item in targets:
    if not isinstance(item, dict):
      continue
    arn = str(item.get("arn") or "")
    if not arn:
      continue
    raw_status = str(item.get("resyncStatus") or "").strip().lower()
    failed_count = _as_int(item.get("failedReplicationCount"))
    failed_bytes = _as_int(
      item.get("failedReplicationSize") or item.get("failedReplicationBytes")
    )
    status = status_map.get(raw_status, "unknown")
    # MinIO reports Completed even when individual objects could not be
    # replicated. Keep that outcome distinct from a fully successful run.
    if status == "completed" and failed_count > 0:
      status = "partial"
    result[arn] = {
      "resync_status": status,
      "resync_reset_id": str(item.get("resetid") or item.get("resetID") or ""),
      "resync_started_at": _safe_datetime(item.get("startTime")),
      "resync_updated_at": _safe_datetime(item.get("endTime")),
      "resync_completed_bytes": _as_int(item.get("completedReplicationSize")),
      "resync_object_count": _as_int(item.get("replicationCount")),
      "resync_failed_count": failed_count,
      "resync_failed_bytes": failed_bytes,
      "resync_current_object": str(item.get("object") or ""),
      "resync_error": str(
        item.get("error") or item.get("errorMessage") or item.get("message") or ""
      ),
    }
  return result


def parse_replication_source(
  source: str,
  payload: dict[str, Any],
  *,
  server_names: list[str],
  endpoints: dict[str, str],
  elapsed_ms: float,
  resync_by_arn: dict[str, dict[str, Any]] | None = None,
  resync_status_known: bool = True,
) -> dict[str, Any]:
  replication_stats = payload.get("replicationstats")
  if not isinstance(replication_stats, dict):
    replication_stats = {}
  current = replication_stats.get("currStats")
  if not isinstance(current, dict):
    current = {}
  queue = current.get("queued") if isinstance(current.get("queued"), dict) else {}
  queue_current = queue.get("curr") if isinstance(queue.get("curr"), dict) else {}
  failed = current.get("failed") if isinstance(current.get("failed"), dict) else {}
  failed_totals = failed.get("totals") if isinstance(failed.get("totals"), dict) else {}
  failed_recent = failed.get("lastHour") if isinstance(failed.get("lastHour"), dict) else {}
  stats_by_arn = current.get("Stats") if isinstance(current.get("Stats"), dict) else {}
  rates = _rate_by_arn(replication_stats)
  resync_by_arn = resync_by_arn or {}

  rate_threshold = max(float(settings.REPLICATION_ACTIVE_RATE_THRESHOLD_BPS), 0.0)
  queued_count = _as_int(queue_current.get("count"))
  source_failed_count = _as_int(failed_totals.get("count"))
  source_recent_failed_count = _as_int(failed_recent.get("count"))

  mrf_failed = 0
  mrf_dropped = 0
  retries_total = 0
  queue_stats = replication_stats.get("queueStats")
  if not isinstance(queue_stats, dict):
    queue_stats = {}
  for node in queue_stats.get("nodes") or []:
    if not isinstance(node, dict):
      continue
    mrf = node.get("mrfStats") if isinstance(node.get("mrfStats"), dict) else {}
    retries = node.get("retries") if isinstance(node.get("retries"), dict) else {}
    mrf_failed += _as_int(mrf.get("failedCount_last5min"))
    mrf_dropped += _as_int(mrf.get("droppedCount_since_uptime"))
    retries_total += _as_int(retries.get("total"))

  targets: list[dict[str, Any]] = []
  found_targets: set[str] = set()
  remote_targets = payload.get("remoteTargets")
  if isinstance(remote_targets, dict):
    remote_targets = [remote_targets]
  if not isinstance(remote_targets, list):
    remote_targets = []
  for target in remote_targets:
    if not isinstance(target, dict):
      continue
    arn = str(target.get("arn") or "")
    endpoint = _endpoint_key(target.get("endpoint") or "")
    target_name = endpoints.get(endpoint, endpoint or "unknown")
    found_targets.add(target_name)
    target_stats = stats_by_arn.get(arn) if isinstance(stats_by_arn.get(arn), dict) else {}
    target_failed = target_stats.get("failed") if isinstance(target_stats.get("failed"), dict) else {}
    target_failed_totals = (
      target_failed.get("totals") if isinstance(target_failed.get("totals"), dict) else {}
    )
    target_failed_recent = (
      target_failed.get("lastHour")
      if isinstance(target_failed.get("lastHour"), dict)
      else {}
    )
    online = _as_bool(target.get("isOnline"))
    failed_count = _as_int(target_failed_totals.get("count"))
    recent_failed_count = _as_int(target_failed_recent.get("count"))
    latency = target.get("latency") if isinstance(target.get("latency"), dict) else {}
    resync = resync_by_arn.get(arn) or {
      "resync_status": "idle" if resync_status_known else "unknown",
    }
    resync_status = str(resync.get("resync_status") or "unknown")
    current_rate = rates.get(arn, 0.0)
    link_transfer_active = (queued_count > 0 and current_rate > 0) or current_rate >= rate_threshold
    target_reasons: list[dict[str, Any]] = []
    if not arn:
      target_reasons.append(_status_reason(
        "replication_rule_missing",
        "目标方向缺少可用的复制规则",
        target_name,
        severity="critical",
      ))
    if not online:
      target_reasons.append(_status_reason(
        "target_offline",
        "复制目标当前不可达",
        target_name,
        severity="critical",
      ))
    if recent_failed_count:
      target_reasons.append(_status_reason(
        "recent_replication_failures",
        "近 1 小时仍有复制失败",
        recent_failed_count,
        severity="degraded",
      ))
    if resync_status == "partial":
      target_reasons.append(_status_reason(
        "resync_partial",
        "最近一次对象补传存在失败对象",
        _as_int(resync.get("resync_failed_count")),
        severity="degraded",
      ))
    elif resync_status == "failed":
      target_reasons.append(_status_reason(
        "resync_failed",
        "最近一次对象补传失败",
        str(resync.get("resync_error") or "") or _as_int(
          resync.get("resync_failed_count")
        ),
        severity="degraded",
      ))
    target_mrf_dropped = mrf_dropped if (mrf_dropped > 0 and failed_count > 0 and resync_status != "completed") else 0
    if target_mrf_dropped > 0:
      target_reasons.append(_status_reason(
        "mrf_objects_dropped",
        "源站 MRF 补偿队列存在被丢弃对象，且尚无完整成功的补传记录",
        target_mrf_dropped,
        severity="degraded",
      ))

    has_real_degradation = bool(
      recent_failed_count
      or resync_status in ("partial", "failed")
      or target_mrf_dropped > 0
    )
    if has_real_degradation:
      historical_failure_state = "active_or_unresolved"
    elif failed_count > 0 and resync_status == "completed":
      historical_failure_state = "verified_by_resync"
      target_reasons.append(_status_reason(
        "historical_failures_verified_by_resync",
        "存在历史复制失败，已有完整成功补传记录作为核验依据",
        failed_count,
        severity="info",
      ))
    elif failed_count > 0:
      historical_failure_state = "historical_only"
      target_reasons.append(_status_reason(
        "historical_failures_unresynced",
        "存在进程周期历史累计失败（近 1 小时无失败且 MRF 未丢弃；可按需执行补传核验）",
        failed_count,
        severity="info",
      ))
    elif resync_status == "completed":
      historical_failure_state = "verified_by_resync"
    else:
      historical_failure_state = "none"

    if resync_status == "running":
      target_reasons.append(_status_reason(
        "resync_running",
        "对象补传任务正在运行",
        _as_int(resync.get("resync_object_count")),
        severity="syncing",
      ))
    if link_transfer_active:
      target_reasons.append(_status_reason(
        "replication_transfer_active",
        "复制链路当前有活跃数据传输",
        current_rate,
        severity="syncing",
      ))
    if not arn or not online:
      status = "critical"
    elif resync_status == "running":
      status = "syncing"
    elif has_real_degradation:
      status = "degraded"
    else:
      status = "syncing" if link_transfer_active else "healthy"
    targets.append({
      "source": source,
      "target": target_name,
      "arn": arn,
      "endpoint": endpoint,
      "status": status,
      "online": online,
      "latency_current_ms": _ns_to_ms(latency.get("curr")),
      "latency_average_ms": _ns_to_ms(latency.get("avg")),
      "latency_maximum_ms": _ns_to_ms(latency.get("max")),
      "total_downtime_seconds": _ns_to_seconds(target.get("totalDowntime")),
      "last_online": _safe_datetime(target.get("lastOnline")),
      "replication_count": _as_int(target_stats.get("replicationCount")),
      "completed_bytes": _as_int(target_stats.get("completedReplicationSize")),
      "failed_count": failed_count,
      "failed_bytes": _as_int(target_failed_totals.get("bytes")),
      "recent_failed_count": recent_failed_count,
      "recent_failed_bytes": _as_int(target_failed_recent.get("bytes")),
      "current_rate_bps": current_rate,
      "historical_failure_state": historical_failure_state,
      "mrf_dropped_count": target_mrf_dropped,
      **resync,
      "status_reasons": target_reasons,
    })

  expected_targets = [name for name in server_names if name != source]
  for missing in expected_targets:
    if missing in found_targets:
      continue
    endpoint = next((key for key, name in endpoints.items() if name == missing), "")
    targets.append({
      "source": source,
      "target": missing,
      "arn": "",
      "endpoint": endpoint,
      "status": "critical",
      "online": False,
      "historical_failure_state": "none",
      "mrf_dropped_count": 0,
      "status_reasons": [_status_reason(
        "replication_rule_missing",
        "目标方向缺少可用的复制规则",
        missing,
        severity="critical",
      )],
    })

  actual_target_count = sum(
    bool(str(item.get("arn") or ""))
    for item in remote_targets
    if isinstance(item, dict)
  )
  failed_count = source_failed_count
  recent_failed_count = source_recent_failed_count
  current_rate = sum(rates.values())
  source_transfer_active = (queued_count > 0 and current_rate > 0) or current_rate >= rate_threshold
  critical_target_count = sum(item["status"] == "critical" for item in targets)
  degraded_target_count = sum(item["status"] == "degraded" for item in targets)
  syncing_target_count = sum(item["status"] == "syncing" for item in targets)
  source_mrf_dropped_unresolved = bool(
    mrf_dropped > 0
    and any(
      item.get("failed_count", 0) > 0 and item.get("resync_status") != "completed"
      for item in targets
    )
  )
  source_reasons: list[dict[str, Any]] = []
  if critical_target_count:
    source_reasons.append(_status_reason(
      "critical_target_links",
      "存在异常复制链路",
      critical_target_count,
      severity="critical",
    ))
  if actual_target_count != len(expected_targets):
    source_reasons.append(_status_reason(
      "target_count_mismatch",
      "实际复制目标数与预期不一致",
      {"actual": actual_target_count, "expected": len(expected_targets)},
      severity="degraded",
    ))
  if recent_failed_count:
    source_reasons.append(_status_reason(
      "recent_replication_failures",
      "源站近 1 小时仍有复制失败",
      recent_failed_count,
      severity="degraded",
    ))
  if degraded_target_count:
    source_reasons.append(_status_reason(
      "degraded_target_links",
      "存在需要关注的复制链路",
      degraded_target_count,
      severity="degraded",
    ))
  if source_mrf_dropped_unresolved:
    source_reasons.append(_status_reason(
      "mrf_objects_dropped",
      "源站 MRF 补偿队列存在被丢弃对象，且尚无完整成功的补传记录",
      mrf_dropped,
      severity="degraded",
    ))
  if queued_count:
    source_reasons.append(_status_reason(
      "replication_queue_pending",
      "源站仍有对象等待复制",
      queued_count,
      severity="syncing",
    ))
  if source_transfer_active:
    source_reasons.append(_status_reason(
      "replication_transfer_active",
      "源站当前有活跃复制流量",
      current_rate,
      severity="syncing",
    ))
  if syncing_target_count:
    source_reasons.append(_status_reason(
      "syncing_target_links",
      "存在正在同步的复制链路",
      syncing_target_count,
      severity="syncing",
    ))
  if mrf_failed:
    source_reasons.append(_status_reason(
      "mrf_recent_backlog_observed",
      "MinIO 报告过 MRF 补偿队列记录；该计数可能粘滞，仅供诊断",
      mrf_failed,
    ))
  if failed_count > 0 and not recent_failed_count and not degraded_target_count and not source_mrf_dropped_unresolved:
    if any(item.get("historical_failure_state") == "historical_only" for item in targets):
      source_reasons.append(_status_reason(
        "historical_failures_unresynced",
        "存在进程周期历史累计失败（近 1 小时无失败，可按需补传核验）",
        failed_count,
        severity="info",
      ))
  if critical_target_count:
    status = "critical"
  elif (
    actual_target_count != len(expected_targets)
    or recent_failed_count
    or degraded_target_count
    or source_mrf_dropped_unresolved
  ):
    status = "degraded"
  elif queued_count or source_transfer_active or syncing_target_count:
    status = "syncing"
  else:
    status = "healthy"
  return {
    "server": source,
    "status": status,
    "reachable": True,
    "command_latency_ms": elapsed_ms,
    "error": "",
    "queued_count": queued_count,
    "queued_bytes": _as_int(queue_current.get("bytes")),
    "failed_count": failed_count,
    "failed_bytes": _as_int(failed_totals.get("bytes")),
    "recent_failed_count": recent_failed_count,
    "recent_failed_bytes": _as_int(failed_recent.get("bytes")),
    "mrf_failed_last_5m": mrf_failed,
    "mrf_dropped_since_uptime": mrf_dropped,
    "retries_total": retries_total,
    "current_rate_bps": current_rate,
    "expected_target_count": len(expected_targets),
    "actual_target_count": actual_target_count,
    "targets": sorted(targets, key=lambda item: item["target"]),
    "status_reasons": source_reasons,
  }


def _worst_replication_status(statuses: list[str]) -> str:
  for status in ("unreachable", "critical", "degraded", "syncing", "healthy"):
    if status in statuses:
      return status
  return "healthy"


def _aggregate_source_status_reasons(
  sources: list[dict[str, Any]],
) -> list[dict[str, Any]]:
  reasons: list[dict[str, Any]] = []
  messages = {
    "unreachable": "存在无法读取复制指标的源站检查",
    "critical": "存在异常源站检查",
    "degraded": "存在需要关注的源站检查",
    "syncing": "存在正在同步的源站检查",
  }
  for status in ("unreachable", "critical", "degraded", "syncing"):
    count = sum(item.get("status") == status for item in sources)
    if count:
      reasons.append(_status_reason(
        f"{status}_sources",
        messages[status],
        count,
        severity=status,
      ))
  mrf_failed = sum(_as_int(item.get("mrf_failed_last_5m")) for item in sources)
  if mrf_failed:
    reasons.append(_status_reason(
      "mrf_recent_backlog_observed",
      "MinIO 报告过 MRF 补偿队列记录；该计数可能粘滞，仅供诊断",
      mrf_failed,
    ))
  return reasons


async def get_replication_overview(
  bucket: str | None = None,
  *,
  max_concurrency: int | None = None,
) -> dict[str, Any]:
  servers = await storage_crud.read_minio_server_list()
  server_names = sorted(server.name for server in servers)
  endpoints = {
    _endpoint_key(f"{server.host}:{server.minio_port}"): server.name
    for server in servers
  }
  applications = await public_crud.read_application_list()
  app_names = {
    app.name: str(getattr(app, "shown_name", "") or "")
    for app in applications
    if getattr(app, "enabled", False)
  }
  if bucket:
    bucket_names = [_validate_bucket(bucket)]
  else:
    bucket_names = sorted(app_names)

  semaphore = asyncio.Semaphore(max(int(max_concurrency or 5), 1))

  async def inspect(bucket_name: str, source: str) -> dict[str, Any]:
    async with semaphore:
      metrics_result, resync_result = await asyncio.gather(
        minio_op.get_bucket_replication_metrics(
          source,
          bucket_name,
          timeout=settings.MINIO_OPERATION_TIMEOUT_SECONDS,
        ),
        minio_op.get_bucket_replication_resync_status(
          source,
          bucket_name,
          timeout=settings.MINIO_OPERATION_TIMEOUT_SECONDS,
        ),
      )
    success, payload, error, elapsed_ms = metrics_result
    if not success:
      return {
        "server": source,
        "status": "unreachable",
        "reachable": False,
        "command_latency_ms": elapsed_ms,
        "error": error,
        "expected_target_count": max(len(server_names) - 1, 0),
        "actual_target_count": 0,
        "targets": [],
        "status_reasons": [_status_reason(
          "metrics_unreachable",
          "无法读取源站的 MinIO 复制指标",
          error,
          severity="unreachable",
        )],
      }
    resync_success, resync_payload, _, _ = resync_result
    return parse_replication_source(
      source,
      payload,
      server_names=server_names,
      endpoints=endpoints,
      elapsed_ms=elapsed_ms,
      resync_by_arn=(
        parse_replication_resync_status(resync_payload)
        if resync_success
        else {}
      ),
      resync_status_known=resync_success,
    )

  all_readiness_buckets = sorted(set(app_names) | set(bucket_names))
  readiness_bundle, convergence_overview = await asyncio.gather(
    readiness.compute_watermark_readiness(
      server_names,
      all_readiness_buckets,
    ),
    convergence.get_replication_convergence_overview(server_names),
  )
  overall_readiness = readiness_bundle["overall"]
  bucket_readiness_map = readiness_bundle["buckets"]

  pair_convergence_map: dict[tuple[str, str], dict[str, Any]] = {}
  windows = (convergence_overview or {}).get("windows") or {}
  for row in windows.get("24h") or []:
    key = (str(row.get("source") or "").lower(), str(row.get("target") or "").lower())
    pair_convergence_map[key] = row
  for row in windows.get("1h") or []:
    if int(row.get("sample_count") or 0) > 0:
      key = (str(row.get("source") or "").lower(), str(row.get("target") or "").lower())
      pair_convergence_map[key] = row

  buckets: list[dict[str, Any]] = []
  all_sources: list[dict[str, Any]] = []
  for bucket_name in bucket_names:
    # Do not create one asyncio Task for every bucket/source pair up front.
    # Large installations can have thousands of applications; processing one
    # bucket row at a time keeps scheduler memory and MinIO control pressure
    # bounded by the configured semaphore and the number of Regions.
    sources = list(await asyncio.gather(*(
      inspect(bucket_name, source) for source in server_names
    )))
    bucket_readiness = bucket_readiness_map.get(bucket_name)
    bucket_region_map = {
      row["region"]: row for row in (bucket_readiness or {}).get("regions") or []
    }
    bucket_baseline = (bucket_readiness or {}).get("baseline_object_count")
    for source_row in sources:
      src_key = str(source_row.get("server") or "").lower()
      for target_row in source_row.get("targets") or []:
        tgt_name = target_row.get("target")
        if bucket_readiness and bucket_readiness.get("available"):
          region_row = bucket_region_map.get(tgt_name)
          if region_row:
            target_row["readiness_percent"] = region_row["readiness_percent"]
            target_row["readiness_compliant"] = region_row["compliant"]
            target_row["readiness_object_count"] = region_row["object_count"]
            target_row["readiness_baseline_count"] = bucket_baseline
        conv_row = pair_convergence_map.get((src_key, str(tgt_name or "").lower()))
        if conv_row is not None:
          target_row["convergence_p90_ms"] = conv_row.get("p90_ms")
          target_row["convergence_p50_ms"] = conv_row.get("p50_ms")
          target_row["convergence_sample_count"] = int(conv_row.get("sample_count") or 0)
          target_row["convergence_success_count"] = int(conv_row.get("success_count") or 0)
          target_row["convergence_timeout_count"] = int(conv_row.get("timeout_count") or 0)
          target_row["convergence_status"] = str(conv_row.get("status") or "unknown")

    all_sources.extend(sources)
    bucket_status = _worst_replication_status([item["status"] for item in sources])
    buckets.append({
      "bucket": bucket_name,
      "shown_name": app_names.get(bucket_name, ""),
      "status": bucket_status,
      "sources": sources,
      "status_reasons": _aggregate_source_status_reasons(sources),
      "readiness": bucket_readiness,
    })

  all_targets = [target for source in all_sources for target in source.get("targets", []) if target.get("arn")]
  expected_links = len(bucket_names) * len(server_names) * max(len(server_names) - 1, 0)
  summary_status = (
    "degraded"
    if not bucket_names or len(server_names) < 2
    else _worst_replication_status([item["status"] for item in all_sources])
  )
  summary_reasons: list[dict[str, Any]] = []
  if not bucket_names:
    summary_reasons.append(_status_reason(
      "no_managed_buckets",
      "当前没有可检查的已启用存储桶",
      0,
      severity="degraded",
    ))
  if len(server_names) < 2:
    summary_reasons.append(_status_reason(
      "insufficient_servers",
      "至少需要两个存储节点才能形成复制链路",
      len(server_names),
      severity="degraded",
    ))
  summary_reasons.extend(_aggregate_source_status_reasons(all_sources))
  summary = {
    "status": summary_status,
    "bucket_count": len(bucket_names),
    "source_count": len(all_sources),
    "reachable_source_count": sum(item.get("reachable", False) for item in all_sources),
    "expected_link_count": expected_links,
    "actual_link_count": sum(_as_int(item.get("actual_target_count")) for item in all_sources),
    "online_link_count": sum(bool(item.get("online")) for item in all_targets),
    "queued_count": sum(_as_int(item.get("queued_count")) for item in all_sources),
    "queued_bytes": sum(_as_int(item.get("queued_bytes")) for item in all_sources),
    "failed_count": sum(_as_int(item.get("failed_count")) for item in all_sources),
    "failed_bytes": sum(_as_int(item.get("failed_bytes")) for item in all_sources),
    "recent_failed_count": sum(
      _as_int(item.get("recent_failed_count")) for item in all_sources
    ),
    "recent_failed_bytes": sum(
      _as_int(item.get("recent_failed_bytes")) for item in all_sources
    ),
    "mrf_failed_last_5m": sum(_as_int(item.get("mrf_failed_last_5m")) for item in all_sources),
    "current_rate_bps": sum(_as_float(item.get("current_rate_bps")) for item in all_sources),
    "status_reasons": summary_reasons,
    "readiness": overall_readiness,
    "convergence": convergence_overview,
  }
  return {
    "generated_at": utc_now(),
    "servers": server_names,
    "summary": summary,
    "buckets": buckets,
  }


async def get_unmanaged_bucket_overview() -> dict[str, Any]:
  """Compare physical buckets with the authoritative application registry."""
  server_names = sorted(set(await storage_crud.read_minio_server_names()))
  try:
    authoritative_apps = await _read_authoritative_application_entries()
    ownership_available = True
    ownership_error = ""
  except Exception as error:
    authoritative_apps = {}
    ownership_available = False
    ownership_error = "应用权威归属暂不可读取，禁止对未知存储桶执行清理"
    logger.warning("未纳管桶归属校验无法读取 Etcd: {}", error)
  archive_bucket = settings.OBJECT_ARCHIVE_BUCKET.strip()
  probe_bucket = settings.REPLICATION_PROBE_BUCKET.strip()
  system_buckets = {name for name in (archive_bucket, probe_bucket) if name}
  semaphore = asyncio.Semaphore(5)

  async def inspect(server: str):
    async with semaphore:
      return server, await minio_op.list_server_buckets(
        server,
        timeout=settings.MINIO_OPERATION_TIMEOUT_SECONDS,
      )

  inspections = await asyncio.gather(*(inspect(server) for server in server_names))
  bucket_servers: dict[str, set[str]] = {}
  errors: dict[str, str] = {}
  for server, (success, buckets, error, _elapsed_ms) in inspections:
    if not success:
      errors[server] = error
      continue
    for bucket_name in buckets:
      if is_virtual_storage_bucket(bucket_name):
        continue
      bucket_servers.setdefault(bucket_name, set()).add(server)

  dispositions = {
    item.bucket: item
    for item in await storage_crud.list_unmanaged_bucket_dispositions()
  }
  unavailable_servers = set(errors)
  rows: list[dict[str, Any]] = []
  for bucket_name, present_on in bucket_servers.items():
    if bucket_name in system_buckets:
      kind = "system"
      app_name = ""
      shown_name = "复制收敛探针" if bucket_name == probe_bucket else "过期对象归档"
      ownership_source = "system"
      ownership_reason = "系统复制收敛探针桶" if bucket_name == probe_bucket else "系统保留归档桶"
    elif not ownership_available:
      kind = "needs_review"
      app_name = ""
      shown_name = ""
      ownership_source = "unavailable"
      ownership_reason = ownership_error
    else:
      app = authoritative_apps.get(bucket_name)
      if not isinstance(app, dict):
        kind = "unmanaged"
        app_name = ""
        shown_name = ""
        ownership_source = "authoritative"
        ownership_reason = "未在应用权威配置中登记"
      elif not bool(app.get("enabled")):
        kind = "disabled_application"
        app_name = bucket_name
        shown_name = str(app.get("shown_name") or "")
        ownership_source = "authoritative"
        ownership_reason = "关联应用已停用"
      else:
        # Enabled applications are managed even when this node's Mongo
        # projection has not converged yet.
        continue
    missing_servers = sorted(set(server_names) - present_on - unavailable_servers)
    unreachable_servers = sorted(set(server_names) & unavailable_servers)
    coverage_status = (
      "unreachable" if unreachable_servers
      else "partial" if missing_servers
      else "complete"
    )
    disposition = "not_applicable"
    disposition_reason = ""
    disposition_updated_at = None
    cleanup_remaining_servers: list[str] = []
    if kind == "unmanaged":
      latest = await storage_crud.read_latest_storage_operation(
        "unmanaged_bucket_delete",
        "all",
        bucket=bucket_name,
      )
      retained = dispositions.get(bucket_name)
      if latest and latest.status in {"queued", "running"}:
        disposition = "deleting"
        disposition_reason = latest.message
        disposition_updated_at = latest.started_at or latest.created_at
      elif retained and retained.status == "retained":
        latest_completed_at = latest.finished_at or latest.created_at if latest else None
        if latest is None or latest.status != "failed" or retained.updated_at >= latest_completed_at:
          disposition = "retained"
          disposition_reason = retained.reason
          disposition_updated_at = retained.updated_at
        else:
          disposition = "delete_failed"
          disposition_reason = latest.message
          disposition_updated_at = latest_completed_at
      elif latest and latest.status == "failed":
        disposition = "delete_failed"
        disposition_reason = latest.message
        disposition_updated_at = latest.finished_at or latest.created_at
        removed_servers = {
          str(item) for item in (getattr(latest, "result", {}) or {}).get("removed_servers") or []
          if item
        }
        if removed_servers:
          cleanup_remaining_servers = sorted(set(present_on))
      else:
        disposition = "unreviewed"
    elif kind == "needs_review":
      disposition = "needs_review"
      disposition_reason = ownership_reason
    rows.append({
      "name": bucket_name,
      "kind": kind,
      "app_name": app_name,
      "app_shown_name": shown_name,
      "servers": sorted(present_on),
      "missing_servers": missing_servers,
      "unreachable_servers": unreachable_servers,
      "coverage_status": coverage_status,
      "disposition": disposition,
      "disposition_reason": disposition_reason,
      "disposition_updated_at": disposition_updated_at,
      "ownership_source": ownership_source,
      "ownership_reason": ownership_reason,
      "cleanup_remaining_servers": cleanup_remaining_servers,
    })

  kind_order = {"unmanaged": 0, "needs_review": 1, "disabled_application": 2, "system": 3}
  rows.sort(key=lambda item: (kind_order[item["kind"]], item["name"]))
  return {
    "generated_at": utc_now(),
    "servers": server_names,
    "summary": {
      "unmanaged_count": sum(item["kind"] == "unmanaged" for item in rows),
      "disabled_application_count": sum(item["kind"] == "disabled_application" for item in rows),
      "system_bucket_count": sum(item["kind"] == "system" for item in rows),
      "needs_review_count": sum(item["kind"] == "needs_review" for item in rows),
      "unavailable_server_count": len(errors),
    },
    "buckets": rows,
    "errors": errors,
  }


async def _read_authoritative_application_entries() -> dict[str, dict[str, Any]]:
  """Return only valid Etcd application entries used for destructive guards."""
  from src.core import etcd_op, sync as sync_module

  entries = await etcd_op.pull_from_etcd_by_key(sync_module.ETCD_KEY_APPLICATIONS)
  if not isinstance(entries, dict):
    raise RuntimeError("应用权威配置格式无效")
  return {
    str(name): dict(entry)
    for name, entry in entries.items()
    if isinstance(name, str) and isinstance(entry, dict)
  }


async def get_orphan_bucket_overview() -> dict[str, Any]:
  """Serialize the modern inventory using the legacy orphan-bucket contract.

  The old route had no mutation entry points, so retaining its vocabulary is
  safe and avoids breaking cached console bundles. Buckets whose authoritative
  ownership cannot be verified are surfaced as legacy ``orphan`` rows; the
  modern route remains the only route that exposes their guarded disposition.
  """
  overview = await get_unmanaged_bucket_overview()
  rows = []
  for item in overview.get("buckets") or []:
    kind = str(item.get("kind") or "unmanaged")
    if kind == "unmanaged" or kind == "needs_review":
      legacy_kind = "orphan"
    elif kind == "disabled_application":
      legacy_kind = "disabled_application"
    else:
      legacy_kind = "system"
    missing = set(str(value) for value in item.get("missing_servers") or [] if value)
    missing.update(str(value) for value in item.get("unreachable_servers") or [] if value)
    rows.append({
      "name": str(item.get("name") or ""),
      "kind": legacy_kind,
      "app_name": str(item.get("app_name") or ""),
      "app_shown_name": str(item.get("app_shown_name") or ""),
      "servers": list(item.get("servers") or []),
      "missing_servers": sorted(missing),
    })
  rows.sort(key=lambda item: ({"orphan": 0, "disabled_application": 1, "system": 2}[item["kind"]], item["name"]))
  return {
    "generated_at": overview.get("generated_at") or utc_now(),
    "servers": list(overview.get("servers") or []),
    "summary": {
      "orphan_count": sum(item["kind"] == "orphan" for item in rows),
      "disabled_application_count": sum(item["kind"] == "disabled_application" for item in rows),
      "system_bucket_count": sum(item["kind"] == "system" for item in rows),
      "unavailable_server_count": int((overview.get("summary") or {}).get("unavailable_server_count") or 0),
    },
    "buckets": rows,
    "errors": dict(overview.get("errors") or {}),
  }


async def _require_unmanaged_bucket(bucket: str) -> dict[str, Any]:
  if is_virtual_storage_bucket(bucket):
    raise CustomException(
      ErrorDesc.OPERATION_NOT_ALLOWED,
      "虚拟存储共享池存储桶受系统保护，禁止作为未纳管存储桶处置",
    )
  overview = await get_unmanaged_bucket_overview()
  item = next((row for row in overview["buckets"] if row["name"] == bucket), None)
  if item is None:
    raise CustomException(ErrorDesc.RES_NOT_FOUND, "未找到该未纳管存储桶")
  if item["kind"] != "unmanaged":
    if item["kind"] == "needs_review":
      raise CustomException(
        ErrorDesc.STATUS_ERR,
        "应用归属尚未完成权威校验，禁止执行保留或清理",
      )
    raise CustomException(ErrorDesc.OPERATION_NOT_ALLOWED, "仅允许处置未关联应用的存储桶")
  return item


def _partial_delete_recovery_targets(
  item: dict[str, Any],
  previous: StorageOperation | None,
) -> tuple[list[str], list[str]] | None:
  """Allow retry only when a prior guarded cleanup proved those sites removed."""
  if previous is None or previous.status != "failed":
    return None
  result = dict(previous.result or {})
  expected = {str(value) for value in result.get("servers") or [] if value}
  removed = {str(value) for value in result.get("removed_servers") or [] if value}
  present = {str(value) for value in item.get("servers") or [] if value}
  missing = {str(value) for value in item.get("missing_servers") or [] if value}
  if (
    not expected
    or not removed
    or set(item.get("unreachable_servers") or [])
    or expected != present | missing
    or not missing
    or not missing.issubset(removed)
    or not present
  ):
    return None
  return sorted(present), sorted(removed)


async def retain_unmanaged_bucket(
  bucket_name: str,
  reason: str,
  actor: str,
) -> dict[str, Any]:
  """Record a reviewed retention decision without assigning application ownership."""
  bucket = _validate_bucket(bucket_name)
  item = await _require_unmanaged_bucket(bucket)
  active = await storage_crud.read_active_storage_operation(
    "unmanaged_bucket_delete",
    "all",
    bucket=bucket,
    target="",
  )
  if active is not None:
    raise CustomException(ErrorDesc.STATUS_ERR, "该存储桶正在清理，完成后才能登记保留")
  disposition = await storage_crud.upsert_unmanaged_bucket_disposition(
    bucket,
    status="retained",
    reason=reason.strip() or "经运维确认保留",
    actor=actor,
    servers=list(item.get("servers") or []),
  )
  audit.audit(
    "unmanaged_bucket.retain",
    actor=actor,
    resource=bucket,
    detail={"reason": disposition.reason, "servers": disposition.servers},
  )
  return {
    "message": "已登记为受控保留",
    "bucket": bucket,
    "disposition": "retained",
  }


async def release_unmanaged_bucket_retention(
  bucket_name: str,
  actor: str,
) -> dict[str, Any]:
  bucket = _validate_bucket(bucket_name)
  await _require_unmanaged_bucket(bucket)
  active = await storage_crud.read_active_storage_operation(
    "unmanaged_bucket_delete",
    "all",
    bucket=bucket,
    target="",
  )
  if active is not None:
    raise CustomException(ErrorDesc.STATUS_ERR, "该存储桶正在清理，完成后才能取消保留")
  if not await storage_crud.delete_unmanaged_bucket_disposition(bucket):
    raise CustomException(ErrorDesc.RES_NOT_FOUND, "该存储桶不存在受控保留登记")
  audit.audit(
    "unmanaged_bucket.retention_release",
    actor=actor,
    resource=bucket,
  )
  return {
    "message": "已取消受控保留",
    "bucket": bucket,
    "disposition": "unreviewed",
  }


async def delete_unmanaged_bucket(
  bucket_name: str,
  confirmation: str,
  actor: str,
) -> dict[str, Any]:
  """Queue a guarded cleanup that only removes empty buckets from every site."""
  bucket = _validate_bucket(bucket_name)
  if confirmation.strip() != bucket:
    raise CustomException(ErrorDesc.INVALID_PARAMS, "请输入完全一致的存储桶名称以确认清理")
  item = await _require_unmanaged_bucket(bucket)
  if item.get("disposition") == "retained":
    raise CustomException(
      ErrorDesc.STATUS_ERR,
      "该存储桶已登记受控保留，取消保留后才能清理",
    )
  previous = await storage_crud.read_latest_storage_operation(
    "unmanaged_bucket_delete",
    "all",
    bucket=bucket,
  )
  recovery = _partial_delete_recovery_targets(item, previous)
  if item.get("unreachable_servers"):
    raise CustomException(
      ErrorDesc.STATUS_ERR,
      "所有 MinIO 站点可达后才能清理或继续清理",
    )
  if item.get("coverage_status") != "complete" and recovery is None:
    raise CustomException(
      ErrorDesc.STATUS_ERR,
      "仅可继续此前已记录的部分清理；当前存储桶未在所有站点完整出现",
    )
  active = await storage_crud.read_active_storage_operation(
    "unmanaged_bucket_delete",
    "all",
    bucket=bucket,
    target="",
  )
  if active is not None:
    return _operation_dict(active) or {}
  operation = await storage_crud.create_storage_operation(
    kind="unmanaged_bucket_delete",
    server="all",
    bucket=bucket,
    target="",
    actor=actor,
  )
  target_servers, removed_servers = recovery or (
    list(item.get("servers") or []),
    [],
  )
  operation.message = (
    "未纳管空存储桶剩余站点清理任务已进入队列"
    if recovery else "未纳管空存储桶清理任务已进入队列"
  )
  operation.result = {
    "servers": sorted(set(target_servers) | set(removed_servers)),
    "target_servers": target_servers,
    "removed_servers": removed_servers,
  }
  await operation.save()
  await _enqueue_storage_operation(
    operation,
    lambda: _run_unmanaged_bucket_delete_operation(operation),
  )
  return _operation_dict(operation) or {}


def _replication_operation_response(operation: StorageOperation) -> dict[str, Any]:
  detail = dict(operation.result or {})
  detail.update({
    "operation_id": str(operation.id),
    "operation_status": operation.status,
  })
  return {
    "message": operation.message,
    "bucket": operation.bucket,
    "accepted": operation.status in {"queued", "running"},
    "operation_id": str(operation.id),
    "operation_status": operation.status,
    "source_server": detail.get("source_server") or (
      operation.server if operation.kind == "replication_resync" else None
    ),
    "target_server": detail.get("target_server") or operation.target or None,
    "detail": detail,
  }


async def _reuse_active_operation(
  kind: str,
  server: str,
  bucket: str,
  target: str,
  *,
  max_age_seconds: float,
) -> StorageOperation | None:
  active = await storage_crud.read_active_storage_operation(
    kind,
    server,
    bucket=bucket,
    target=target,
  )
  if active is None:
    return None
  if (utc_now() - _aware(active.created_at)).total_seconds() <= max_age_seconds:
    return active
  active.status = "failed"
  active.message = "后端重启或任务超时，状态已回收"
  active.finished_at = utc_now()
  await active.save()
  return None


async def _run_replication_reconcile_operation(operation: StorageOperation) -> None:
  from src.core import sync as sync_module

  try:
    async with _distributed_operation_lock(f"replication-reconcile/{operation.bucket}"):
      operation.status = "running"
      operation.started_at = utc_now()
      operation.message = "正在校准存储桶复制规则"
      await operation.save()
      server_names = await storage_crud.read_minio_server_names()
      async with sync_module.application_replication_lock(operation.bucket):
        policy = await sync_module.setup_bucket_replication(operation.bucket, server_names)
  except StorageOperationLockBusy as error:
    operation.status = "failed"
    operation.finished_at = utc_now()
    operation.message = str(error)
    await operation.save()
    return
  except asyncio.CancelledError:
    operation.status = "failed"
    operation.finished_at = utc_now()
    operation.message = "后端停止，复制规则校准任务已回收"
    await operation.save()
    raise
  except Exception as error:
    operation.status = "failed"
    operation.finished_at = utc_now()
    operation.message = str(error)
    await operation.save()
    metrics_mod.incr("replication_reconcile_failures_total")
    audit.audit(
      "replication.reconcile",
      actor=operation.actor,
      resource=operation.bucket,
      detail=str(error),
      success=False,
    )
    return

  operation.status = "succeeded"
  operation.finished_at = utc_now()
  operation.message = "复制规则校准完成"
  operation.result = {**operation.result, "policy": policy}
  await operation.save()
  metrics_mod.incr("replication_reconcile_runs_total")
  audit.audit(
    "replication.reconcile",
    actor=operation.actor,
    resource=operation.bucket,
    detail=policy,
  )


async def reconcile_bucket_replication(bucket: str, actor: str) -> dict[str, Any]:
  bucket_name = _validate_bucket(bucket)
  operation = await _reuse_active_operation(
    "replication_reconcile",
    "all",
    bucket_name,
    "",
    max_age_seconds=max(float(settings.MINIO_OPERATION_TIMEOUT_SECONDS) * 30, 300.0),
  )
  if operation is not None:
    return _replication_operation_response(operation)

  operation = await storage_crud.create_storage_operation(
    kind="replication_reconcile",
    server="all",
    bucket=bucket_name,
    actor=actor,
  )
  operation.message = "复制规则校准任务已进入队列"
  operation.result = {"scope": "full_mesh"}
  await operation.save()
  await _enqueue_storage_operation(operation, lambda: _run_replication_reconcile_operation(operation))
  return _replication_operation_response(operation)


async def _read_running_resync(
  source: str,
  bucket: str,
  remote_arn: str,
) -> dict[str, Any] | None:
  success, payload, _, _ = await minio_op.get_bucket_replication_resync_status(
    source,
    bucket,
    remote_arn,
    timeout=settings.MINIO_OPERATION_TIMEOUT_SECONDS,
  )
  if not success:
    return None
  detail = parse_replication_resync_status(payload).get(remote_arn)
  if not detail or detail.get("resync_status") != "running":
    return None
  return detail


def _running_resync_response(
  bucket: str,
  source: str,
  target: str,
  detail: dict[str, Any],
) -> dict[str, Any]:
  return {
    "message": "对象补传任务正在运行",
    "bucket": bucket,
    "accepted": True,
    "operation_id": None,
    "operation_status": "running",
    "source_server": source,
    "target_server": target,
    "detail": {**detail, "already_running": True},
  }


async def _run_replication_resync_operation(operation: StorageOperation) -> None:
  source = operation.server
  target = operation.target
  remote_arn = str(operation.result.get("remote_arn") or "")
  older_than = operation.result.get("older_than") or None
  detail: dict[str, Any] = {}
  elapsed_ms = 0.0
  try:
    async with _distributed_operation_lock(
      f"replication-resync/{operation.bucket}/{source}/{target}"
    ):
      operation.status = "running"
      operation.started_at = utc_now()
      operation.message = "正在向 MinIO 提交对象补传"
      await operation.save()
      running = await _read_running_resync(source, operation.bucket, remote_arn)
      if running:
        detail = {**running, "already_running": True}
      else:
        success, detail, error, elapsed_ms = await minio_op.start_bucket_replication_resync(
          source,
          operation.bucket,
          remote_arn,
          older_than=older_than,
          timeout=settings.MINIO_OPERATION_TIMEOUT_SECONDS,
        )
        if not success:
          # A concurrent request can become visible just after the first
          # status read. Treat the native task as the authoritative result.
          running = await _read_running_resync(source, operation.bucket, remote_arn)
          if running:
            detail = {**running, "already_running": True}
          else:
            raise RuntimeError(error)
  except StorageOperationLockBusy as error:
    operation.status = "failed"
    operation.finished_at = utc_now()
    operation.message = str(error)
    await operation.save()
    return
  except asyncio.CancelledError:
    operation.status = "failed"
    operation.finished_at = utc_now()
    operation.message = "后端停止，对象补传启动任务已回收"
    await operation.save()
    raise
  except Exception as error:
    operation.status = "failed"
    operation.finished_at = utc_now()
    operation.message = str(error)
    await operation.save()
    metrics_mod.incr("replication_resync_failures_total")
    audit.audit(
      "replication.resync",
      actor=operation.actor,
      resource=f"{operation.bucket}:{source}->{target}",
      detail=str(error),
      success=False,
    )
    return

  operation.status = "succeeded"
  operation.finished_at = utc_now()
  operation.message = (
    "已检测到 MinIO 正在执行对象补传"
    if detail.get("already_running")
    else "对象补传任务已提交 MinIO"
  )
  operation.result = {
    **operation.result,
    "native": detail,
    "elapsed_ms": elapsed_ms,
  }
  await operation.save()
  metrics_mod.incr("replication_resync_runs_total")
  audit.audit(
    "replication.resync",
    actor=operation.actor,
    resource=f"{operation.bucket}:{source}->{target}",
    detail=operation.result,
  )


async def start_replication_resync(
  bucket: str,
  source_server: str,
  target_server: str,
  older_than: str | None,
  actor: str,
) -> dict[str, Any]:
  bucket_name = _validate_bucket(bucket)
  source = _validate_alias(source_server, "source_server")
  target = _validate_alias(target_server, "target_server")
  if source == target:
    raise CustomException(ErrorDesc.INVALID_PARAMS, "源站点与目标站点不能相同")
  if older_than:
    older_than = older_than.strip()
    if not _DURATION_RE.fullmatch(older_than):
      raise CustomException(ErrorDesc.INVALID_PARAMS, "older_than 应为 7d12h 等时长格式")

  servers = await storage_crud.read_minio_server_list()
  server_names = {server.name for server in servers}
  if source not in server_names or target not in server_names:
    raise CustomException(ErrorDesc.RES_NOT_FOUND, "源站点或目标站点不存在")
  endpoint_map = {
    _endpoint_key(f"{server.host}:{server.minio_port}"): server.name
    for server in servers
  }
  success, payload, error, _ = await minio_op.get_bucket_replication_metrics(
    source,
    bucket_name,
    timeout=settings.MINIO_OPERATION_TIMEOUT_SECONDS,
  )
  if not success:
    raise CustomException(ErrorDesc.MINIO_REPLICATE_FAILED, error)
  remote = next((
    item for item in payload.get("remoteTargets") or []
    if endpoint_map.get(_endpoint_key(item.get("endpoint") or "")) == target
  ), None)
  if not remote or not remote.get("arn"):
    raise CustomException(ErrorDesc.RES_NOT_FOUND, "该复制链路不存在，无法启动补传")

  remote_arn = str(remote["arn"])
  running = await _read_running_resync(source, bucket_name, remote_arn)
  if running:
    audit.audit(
      "replication.resync",
      actor=actor,
      resource=f"{bucket_name}:{source}->{target}",
      detail={**running, "already_running": True},
    )
    return _running_resync_response(bucket_name, source, target, running)

  operation = await _reuse_active_operation(
    "replication_resync",
    source,
    bucket_name,
    target,
    max_age_seconds=max(float(settings.MINIO_OPERATION_TIMEOUT_SECONDS) * 30, 300.0),
  )
  if operation is not None:
    return _replication_operation_response(operation)

  operation = await storage_crud.create_storage_operation(
    kind="replication_resync",
    server=source,
    bucket=bucket_name,
    target=target,
    actor=actor,
  )
  operation.message = "对象补传启动任务已进入队列"
  operation.result = {
    "source_server": source,
    "target_server": target,
    "remote_arn": remote_arn,
    "older_than": older_than or "",
  }
  await operation.save()
  await _enqueue_storage_operation(operation, lambda: _run_replication_resync_operation(operation))
  return _replication_operation_response(operation)


async def get_cluster_heal_status(server_name: str) -> dict[str, Any]:
  server = _validate_alias(server_name)
  if server not in set(await storage_crud.read_minio_server_names()):
    raise CustomException(ErrorDesc.RES_NOT_FOUND, "MinioServer")
  success, payload, error, _ = await minio_op.get_cluster_heal_info(
    server,
    timeout=settings.MINIO_OPERATION_TIMEOUT_SECONDS,
  )
  latest = await storage_crud.read_latest_storage_operation("cluster_heal", server)
  if not success:
    return {
      "server": server,
      "reachable": False,
      "status": "unreachable",
      "error": error,
      "checked_at": utc_now(),
      "latest_operation": _operation_dict(latest),
    }
  info = payload.get("HealInfo") if isinstance(payload.get("HealInfo"), dict) else {}
  heal_disks = info.get("HealDisks") if isinstance(info.get("HealDisks"), list) else []
  offline_nodes = info.get("offline_nodes") if isinstance(info.get("offline_nodes"), list) else []
  sets = []
  for item in info.get("sets") or []:
    if not isinstance(item, dict):
      continue
    sets.append({
      "id": str(item.get("id") or ""),
      "pool_index": _as_int(item.get("pool_index")),
      "set_index": _as_int(item.get("set_index")),
      "heal_status": str(item.get("heal_status") or ""),
      "heal_priority": str(item.get("heal_priority") or ""),
      "total_objects": _as_int(item.get("total_objects")),
    })
  return {
    "server": server,
    "reachable": True,
    "status": "healing" if heal_disks else "idle",
    "scanned_items": _as_int(info.get("ScannedItemsCount")),
    "offline_nodes": [str(item) for item in offline_nodes],
    "heal_disks": heal_disks,
    "sets": sets,
    "error": "",
    "checked_at": utc_now(),
    "latest_operation": _operation_dict(latest),
  }


def _spawn(coro: Any) -> None:
  task = asyncio.create_task(coro)
  _background_tasks.add(task)
  task.add_done_callback(_background_tasks.discard)


async def _enqueue_storage_operation(operation: StorageOperation, fallback_factory) -> None:
  """Persist dispatch metadata before publishing a Region-bound task.

  A broker acknowledgement only proves message persistence, not business task
  execution. The watchdog can therefore distinguish a queued operation from a
  worker that actually moved it to ``running``.
  """
  operation.origin_region = str(getattr(operation, "origin_region", "") or _local_region()).strip().lower()
  operation.dispatched_at = utc_now()
  operation.dispatch_attempts = max(int(getattr(operation, "dispatch_attempts", 0) or 0), 0) + 1
  await operation.save()
  try:
    from src.core.celery_client import dispatch_task
    task_id = dispatch_task(
      "storagent.storage.execute_operation",
      str(operation.id),
      origin_region=operation.origin_region,
    )
    if task_id is None:
      _spawn(fallback_factory())
      return
    operation.celery_task_id = task_id
    await operation.save()
  except Exception as error:
    logger.warning("Celery 任务派发失败，回退到本地执行 operation={}: {}", operation.id, error)
    _spawn(fallback_factory())


async def _run_unmanaged_bucket_delete_operation(operation: StorageOperation) -> None:
  """Recheck all sites, then remove only buckets proved empty everywhere."""
  bucket = operation.bucket
  try:
    async with _distributed_operation_lock(f"unmanaged-bucket-delete/{bucket}"):
      operation.status = "running"
      operation.started_at = utc_now()
      operation.message = "正在复核各站点存储桶状态"
      await operation.save()

      item = await _require_unmanaged_bucket(bucket)
      expected_servers = {
        str(value) for value in (operation.result or {}).get("servers") or [] if value
      }
      target_servers = {
        str(value) for value in (operation.result or {}).get("target_servers") or [] if value
      }
      previously_removed = {
        str(value) for value in (operation.result or {}).get("removed_servers") or [] if value
      }
      present_servers = {str(value) for value in item.get("servers") or [] if value}
      missing_servers = {str(value) for value in item.get("missing_servers") or [] if value}
      if item.get("unreachable_servers"):
        raise RuntimeError("存在不可达 MinIO 站点，无法安全清理")
      if not expected_servers:
        expected_servers = set(present_servers)
      if not target_servers:
        target_servers = set(present_servers)
      if (
        target_servers != present_servers
        or expected_servers != present_servers | missing_servers
        or not missing_servers.issubset(previously_removed)
      ):
        raise RuntimeError("存储桶站点覆盖已变化，拒绝继续清理")

      servers = sorted(target_servers)
      summaries: dict[str, dict[str, int]] = {}
      errors: dict[str, str] = {}
      for server in servers:
        success, summary, error, _elapsed_ms = await minio_op.get_bucket_object_summary(
          server,
          bucket,
          timeout=settings.MINIO_OPERATION_TIMEOUT_SECONDS,
        )
        if not success:
          errors[server] = error
          continue
        summaries[server] = summary
        if summary.get("object_count", 0) > 0:
          errors[server] = (
            f"存储桶非空：{summary['object_count']} 个对象，"
            f"{summary.get('total_bytes', 0)} 字节"
          )
      if errors:
        operation.result = {
          "servers": sorted(expected_servers),
          "target_servers": servers,
          "object_summaries": summaries,
          "removed_servers": sorted(previously_removed),
          "failures": errors,
        }
        raise RuntimeError("；".join(f"{server}: {message}" for server, message in errors.items()))

      removed_servers: list[str] = []
      remove_errors: dict[str, str] = {}
      for server in servers:
        success, error, _elapsed_ms = await minio_op.remove_empty_bucket(
          server,
          bucket,
          timeout=settings.MINIO_OPERATION_TIMEOUT_SECONDS,
        )
        if success:
          removed_servers.append(server)
        else:
          remove_errors[server] = error
      if remove_errors:
        all_removed = sorted(previously_removed | set(removed_servers))
        operation.result = {
          "servers": sorted(expected_servers),
          "target_servers": servers,
          "object_summaries": summaries,
          "removed_servers": all_removed,
          "failures": remove_errors,
        }
        raise RuntimeError("；".join(f"{server}: {message}" for server, message in remove_errors.items()))

      await storage_crud.upsert_unmanaged_bucket_disposition(
        bucket,
        status="deleted",
        reason="已按确认完成空存储桶清理",
        actor=operation.actor,
        servers=sorted(expected_servers),
      )
      operation.status = "succeeded"
      operation.message = "未纳管空存储桶清理完成"
      operation.result = {
        "servers": sorted(expected_servers),
        "target_servers": servers,
        "object_summaries": summaries,
        "removed_servers": sorted(previously_removed | set(removed_servers)),
      }
  except StorageOperationLockBusy as error:
    operation.status = "failed"
    operation.message = str(error)
  except asyncio.CancelledError:
    operation.status = "failed"
    operation.finished_at = utc_now()
    operation.message = "后端停止，未纳管存储桶清理任务已回收"
    await operation.save()
    raise
  except Exception as error:
    operation.status = "failed"
    operation.message = str(error)
    metrics_mod.incr("unmanaged_bucket_delete_failures_total")
    audit.audit(
      "unmanaged_bucket.delete",
      actor=operation.actor,
      resource=bucket,
      detail=str(error),
      success=False,
    )
  operation.finished_at = utc_now()
  await operation.save()
  if operation.status == "succeeded":
    metrics_mod.incr("unmanaged_bucket_delete_total")
    audit.audit(
      "unmanaged_bucket.delete",
      actor=operation.actor,
      resource=bucket,
      detail=operation.result,
    )


async def execute_storage_operation(
  operation_id: str,
  *,
  origin_region: str | None = None,
) -> dict[str, Any]:
  """Worker entry point for one persisted storage operation."""
  operation = await StorageOperation.get(operation_id)
  if operation is None:
    raise StorageOperationNotFoundError(
      f"本区 MongoDB 未找到存储运维任务: {operation_id}",
    )
  expected_region = str(origin_region or operation.origin_region or _local_region()).strip().lower()
  local_region = _local_region()
  if expected_region != local_region:
    operation.status = "failed"
    operation.message = (
      f"任务区域不匹配，拒绝执行: origin={expected_region} worker={local_region}"
    )
    operation.finished_at = utc_now()
    operation.result = {**dict(operation.result or {}), "recovery_required": True}
    await operation.save()
    raise StorageOperationRegionMismatchError(operation.message)
  if not operation.origin_region:
    operation.origin_region = local_region
    await operation.save()
  if operation.status in {"succeeded", "failed"}:
    return {"status": "skipped", "reason": "terminal_operation"}
  if operation.status == "running":
    return {"status": "skipped", "reason": "already_running"}

  # Claim the work atomically. A stale-task watchdog can mark a queued row as
  # failed while the worker is starting; a read-then-save transition would let
  # the worker overwrite that safety decision and execute an ambiguous action.
  raw = await StorageOperation.get_motor_collection().find_one_and_update(
    {
      "_id": operation.id,
      "status": "queued",
      "origin_region": {"$in": ["", local_region]},
    },
    {
      "$set": {
        "status": "running",
        "started_at": utc_now(),
      },
    },
    return_document=ReturnDocument.AFTER,
  )
  if raw is None:
    latest = await StorageOperation.get(operation_id)
    if latest is None:
      raise StorageOperationNotFoundError(
        f"本区 Mongo 未找到存储运维任务: {operation_id}",
      )
    return {
      "status": "skipped",
      "reason": "already_running" if latest.status == "running" else "terminal_operation",
    }
  operation = StorageOperation.model_validate(raw)
  if operation.kind == "replication_reconcile":
    await _run_replication_reconcile_operation(operation)
  elif operation.kind == "replication_resync":
    await _run_replication_resync_operation(operation)
  elif operation.kind == "cluster_heal":
    await _run_heal_operation(operation)
  elif operation.kind == "unmanaged_bucket_delete":
    await _run_unmanaged_bucket_delete_operation(operation)
  else:
    raise ValueError(f"不支持的存储运维任务类型: {operation.kind}")
  return {"status": operation.status, "operation_id": str(operation.id)}


async def recover_stale_storage_operations_once() -> dict[str, int]:
  """Surface unacknowledged and ambiguous operations instead of replaying them.

  Replaying a MinIO command after a worker crash can duplicate a resync or
  remove an object after the first attempt already succeeded. A terminal
  ``failed`` state with ``recovery_required`` is safer and lets the operator
  retry only after inspecting the native MinIO state.
  """
  now = utc_now()
  start_cutoff = now - timedelta(
    seconds=max(int(settings.CELERY_OPERATION_START_TIMEOUT_SECONDS), 30),
  )
  running_cutoff = now - timedelta(
    seconds=max(
      int(settings.CELERY_OPERATION_RUNNING_TIMEOUT_SECONDS),
      int(settings.CELERY_OPERATION_START_TIMEOUT_SECONDS),
    ),
  )
  raw_rows = await StorageOperation.get_motor_collection().find({
    "status": {"$in": ["queued", "running"]},
    "origin_region": {"$in": ["", _local_region()]},
    "$or": [
      {
        "status": "queued",
        "$or": [
          {"dispatched_at": {"$lte": start_cutoff}},
          {"dispatched_at": None, "created_at": {"$lte": start_cutoff}},
        ],
      },
      {
        "status": "running",
        "started_at": {"$lte": running_cutoff},
      },
    ],
  }).to_list(length=500)
  result = {"queued_timeout": 0, "running_timeout": 0}
  for raw in raw_rows:
    operation = StorageOperation.model_validate(raw)
    if operation.status == "queued":
      reason = "任务已派发但未由本区 Worker 在超时内确认执行"
      result["queued_timeout"] += 1
    else:
      reason = "任务运行超时，外部副作用状态未知，需要人工复核"
      result["running_timeout"] += 1
    operation.status = "failed"
    operation.finished_at = now
    operation.message = reason
    operation.result = {
      **dict(operation.result or {}),
      "recovery_required": True,
      "recovery_reason": reason,
      "recovered_at": now,
    }
    await operation.save()
    metrics_mod.incr("storage_operation_watchdog_failures_total")
  return result


async def get_storage_operation(operation_id: str) -> dict[str, Any]:
  operation = await StorageOperation.get(operation_id)
  if operation is None:
    raise CustomException(ErrorDesc.RES_NOT_FOUND, "存储运维任务")
  return _operation_dict(operation) or {}


def _heal_result(items: list[dict[str, Any]]) -> dict[str, Any]:
  payload = items[-1] if items else {}
  info = payload.get("HealInfo") if isinstance(payload.get("HealInfo"), dict) else {}
  return {
    "scanned_items": _as_int(info.get("ScannedItemsCount")),
    "offline_nodes": info.get("offline_nodes") or [],
    "heal_disk_count": len(info.get("HealDisks") or []),
    "set_count": len(info.get("sets") or []),
  }


async def _run_heal_operation(operation: StorageOperation) -> None:
  try:
    async with _distributed_operation_lock(f"cluster-heal/{operation.server}"):
      operation.status = "running"
      operation.started_at = utc_now()
      operation.message = "正在采集 MinIO 原生自愈状态"
      await operation.save()
      success, items, error, elapsed_ms = await minio_op.inspect_cluster_heal(
        operation.server,
        timeout=settings.MINIO_HEAL_TIMEOUT_SECONDS,
      )
  except StorageOperationLockBusy as e:
    operation.status = "failed"
    operation.finished_at = utc_now()
    operation.message = str(e)
    await operation.save()
    return
  except asyncio.CancelledError:
    operation.status = "failed"
    operation.finished_at = utc_now()
    operation.message = "后端停止，自愈巡检状态已回收"
    await operation.save()
    raise
  except Exception as e:
    operation.status = "failed"
    operation.finished_at = utc_now()
    operation.message = str(e)
    await operation.save()
    metrics_mod.incr("cluster_heal_failures_total")
    audit.audit(
      "cluster.heal",
      actor=operation.actor,
      resource=operation.server,
      detail=str(e),
      success=False,
    )
    return
  operation.finished_at = utc_now()
  operation.result = {**_heal_result(items), "elapsed_ms": elapsed_ms}
  if success:
    operation.status = "succeeded"
    operation.message = "自愈巡检完成"
  else:
    operation.status = "failed"
    operation.message = error
  await operation.save()
  metrics_mod.incr("cluster_heal_runs_total")
  if not success:
    metrics_mod.incr("cluster_heal_failures_total")
  audit.audit(
    "cluster.heal",
    actor=operation.actor,
    resource=operation.server,
    detail=operation.result if success else error,
    success=success,
  )


def _aware(value: datetime) -> datetime:
  return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


async def start_cluster_heal(server_name: str, actor: str) -> dict[str, Any]:
  server = _validate_alias(server_name)
  if server not in set(await storage_crud.read_minio_server_names()):
    raise CustomException(ErrorDesc.RES_NOT_FOUND, "MinioServer")
  active = await storage_crud.read_active_storage_operation("cluster_heal", server)
  if active:
    max_age = settings.MINIO_HEAL_TIMEOUT_SECONDS + 300
    if (utc_now() - _aware(active.created_at)).total_seconds() <= max_age:
      return _operation_dict(active) or {}
    active.status = "failed"
    active.message = "后端重启或任务超时，状态已回收"
    active.finished_at = utc_now()
    await active.save()
  operation = await storage_crud.create_storage_operation(
    kind="cluster_heal",
    server=server,
    actor=actor,
  )
  operation.message = "自愈巡检任务已进入队列"
  await operation.save()
  await _enqueue_storage_operation(operation, lambda: _run_heal_operation(operation))
  return _operation_dict(operation) or {}


async def list_storage_operations(limit: int = 20) -> dict[str, Any]:
  operations = await storage_crud.list_storage_operations(min(max(limit, 1), 100))
  return {"data": [_operation_dict(item) for item in operations]}


async def monitor_cluster_health_task(single_pass: bool = False) -> None:
  """Authority-only loop that records native MinIO healing when drives need it."""
  if _local_region() != str(settings.SYNC_AUTHORITY_REGION).strip().lower():
    logger.info("非权威区域不执行 MinIO 自动自愈监控")
    return
  if not settings.AUTO_HEAL_ENABLED:
    logger.info("MinIO 自动自愈监控已禁用")
    return
  interval = max(float(settings.CLUSTER_HEALTH_CHECK_INTERVAL_SECONDS), 30.0)
  while True:
    try:
      overview = await get_cluster_health_overview()
      for cluster in overview["clusters"]:
        if (
          not cluster.get("reachable")
          or _as_int(cluster.get("offline_disks")) > 0
          or _as_int(cluster.get("healing_disks")) <= 0
        ):
          continue
        latest = await storage_crud.read_latest_storage_operation(
          "cluster_heal", cluster["server"]
        )
        if latest and (
          utc_now() - _aware(latest.created_at)
        ).total_seconds() < settings.AUTO_HEAL_COOLDOWN_SECONDS:
          continue
        await start_cluster_heal(cluster["server"], "system:auto-heal")
    except asyncio.CancelledError:
      logger.info("MinIO 自动自愈监控已停止")
      raise
    except Exception as e:
      metrics_mod.incr("cluster_health_monitor_failures_total")
      logger.warning(f"MinIO 自动自愈监控失败: {e}")
    if single_pass:
      return
    await asyncio.sleep(interval)


async def shutdown_background_operations() -> None:
  for task in list(_background_tasks):
    task.cancel()
  if _background_tasks:
    await asyncio.gather(*list(_background_tasks), return_exceptions=True)
