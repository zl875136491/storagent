"""Common-watermark replication readiness estimates from synced MinIO inventories."""
from __future__ import annotations

import asyncio
import math
from datetime import datetime, timedelta, timezone
from typing import Any

from src.configs.configs import settings
from src.utils.logger import logger

_READINESS_CACHE_LOCK = asyncio.Lock()
_READINESS_CACHE: dict[str, Any] = {
  "key": None,
  "value": None,
}


def _utc_aware(value: datetime | None) -> datetime | None:
  if value is None:
    return None
  if value.tzinfo is None:
    return value.replace(tzinfo=timezone.utc)
  return value.astimezone(timezone.utc)


def _format_readiness_percent(numerator: int, denominator: int) -> float:
  if denominator <= 0:
    return 100.0
  if numerator >= denominator:
    return 100.0
  raw = (max(numerator, 0) / denominator) * 100.0
  # Keep 100.0% reserved for exact parity when baseline > 0.
  truncated = math.floor(raw * 100.0) / 100.0
  return min(max(truncated, 0.0), 99.99)


def build_watermark_readiness_from_counts(
  region_names: list[str],
  covered_counts: dict[str, int],
  *,
  watermark_at: datetime | None,
  cutoff_buffer_seconds: int,
  target_percent: float = 90.0,
  available: bool = True,
  message: str = "",
) -> dict[str, Any]:
  """Build a common-watermark readiness summary without performing I/O."""
  normalized_regions = sorted({str(name).strip() for name in region_names if str(name).strip()})
  expected_count = len(normalized_regions)
  covered = {
    name: max(int(covered_counts.get(name, 0) or 0), 0)
    for name in normalized_regions
    if name in covered_counts
  }
  covered_count = len(covered)
  target = max(float(target_percent), 0.0)
  buffer_sec = max(int(cutoff_buffer_seconds), 0)

  if not available or covered_count < 2:
    return {
      "available": False,
      "method": "common_watermark_estimate",
      "target_percent": target,
      "watermark_at": _utc_aware(watermark_at),
      "cutoff_buffer_seconds": buffer_sec,
      "baseline_object_count": 0,
      "min_region_object_count": 0,
      "readiness_percent": None,
      "compliant": None,
      "covered_region_count": covered_count,
      "expected_region_count": expected_count,
      "message": message or "需至少两个区域完成文件索引快照后才可按共同水位估算复制就位率",
      "regions": [],
    }

  baseline = max(covered.values(), default=0)
  min_count = min(covered.values(), default=0)
  readiness_pct = _format_readiness_percent(min_count, baseline)
  compliant = readiness_pct >= target

  region_rows = []
  for name in sorted(covered):
    cnt = covered[name]
    pct = _format_readiness_percent(cnt, baseline)
    region_rows.append({
      "region": name,
      "object_count": cnt,
      "readiness_percent": pct,
      "compliant": pct >= target,
    })

  if not message:
    if covered_count < expected_count:
      message = (
        f"已按 {covered_count}/{expected_count} 个已同步区域共同水位估算（其余区域索引未就绪）"
      )
    elif baseline == 0:
      message = "共同水位前暂无受管存量对象，就位率计为 100%"
    elif compliant:
      message = (
        f"按共同水位估算就位率 {readiness_pct:.2f}%（最低区 {min_count:,} / 基准 {baseline:,}），达到 {target:g}% 阈值"
      )
    else:
      message = (
        f"按共同水位估算就位率 {readiness_pct:.2f}%（最低区 {min_count:,} / 基准 {baseline:,}），低于 {target:g}% 阈值"
      )

  return {
    "available": True,
    "method": "common_watermark_estimate",
    "target_percent": target,
    "watermark_at": _utc_aware(watermark_at),
    "cutoff_buffer_seconds": buffer_sec,
    "baseline_object_count": baseline,
    "min_region_object_count": min_count,
    "readiness_percent": readiness_pct,
    "compliant": compliant,
    "covered_region_count": covered_count,
    "expected_region_count": expected_count,
    "message": message,
    "regions": region_rows,
  }


def _empty_readiness_bundle(
  server_names: list[str],
  bucket_names: list[str],
  *,
  target_percent: float,
  buffer_seconds: int,
  message: str,
) -> dict[str, Any]:
  unavailable = build_watermark_readiness_from_counts(
    server_names,
    {},
    watermark_at=None,
    cutoff_buffer_seconds=buffer_seconds,
    target_percent=target_percent,
    available=False,
    message=message,
  )
  return {
    "overall": unavailable,
    "buckets": {name: unavailable for name in bucket_names},
  }


async def compute_watermark_readiness(
  server_names: list[str],
  bucket_names: list[str] | None = None,
  *,
  target_percent: float | None = None,
  buffer_seconds: int | None = None,
) -> dict[str, Any]:
  """Compute common-watermark replication readiness across regions and buckets."""
  target = max(
    float(settings.REPLICATION_READINESS_TARGET_PERCENT if target_percent is None else target_percent),
    0.0,
  )
  buf_sec = max(
    int(settings.REPLICATION_WATERMARK_BUFFER_SECONDS if buffer_seconds is None else buffer_seconds),
    0,
  )
  normalized_servers = sorted({str(name).strip() for name in server_names if str(name).strip()})
  if bucket_names is None:
    try:
      from src.modules.public import crud as public_crud

      applications = await public_crud.read_application_list()
      resolved_buckets = sorted(
        app.name for app in applications if getattr(app, "enabled", False) and getattr(app, "name", "")
      )
    except Exception:
      resolved_buckets = []
  else:
    resolved_buckets = sorted({str(name).strip() for name in bucket_names if str(name).strip()})

  if len(normalized_servers) < 2 or not resolved_buckets:
    reason = (
      "至少需要两个存储节点才能计算复制就位率"
      if len(normalized_servers) < 2
      else "暂无已启用受管桶，无法计算复制就位率"
    )
    return _empty_readiness_bundle(
      normalized_servers,
      resolved_buckets,
      target_percent=target,
      buffer_seconds=buf_sec,
      message=reason,
    )

  try:
    from src.modules.storage.model import MinioServer, ServerFileInventoryMeta, ServerFileNode

    servers = await MinioServer.find_all().to_list()
    metas = await ServerFileInventoryMeta.find_all().to_list()
  except Exception as error:
    logger.debug("读取文件索引元信息以计算复制就位率跳过: %s", error)
    return _empty_readiness_bundle(
      normalized_servers,
      resolved_buckets,
      target_percent=target,
      buffer_seconds=buf_sec,
      message="文件索引快照暂不可读取",
    )

  srv_by_id = {str(item.id): str(item.name).strip() for item in servers if getattr(item, "name", "")}
  meta_by_region: dict[str, Any] = {}
  for meta in metas:
    rname = srv_by_id.get(str(meta.server_id))
    if rname and rname in normalized_servers:
      meta_by_region[rname] = meta

  if len(meta_by_region) < 2:
    return _empty_readiness_bundle(
      normalized_servers,
      resolved_buckets,
      target_percent=target,
      buffer_seconds=buf_sec,
      message="少于两个区域完成文件索引同步，暂无法估算复制就位率",
    )

  fetched_times = [
    t for t in (_utc_aware(getattr(m, "fetched_at", None)) for m in meta_by_region.values())
    if t is not None
  ]
  if len(fetched_times) < 2:
    return _empty_readiness_bundle(
      normalized_servers,
      resolved_buckets,
      target_percent=target,
      buffer_seconds=buf_sec,
      message="文件索引时间戳不完整，暂无法估算复制就位率",
    )

  watermark_at = min(fetched_times) - timedelta(seconds=buf_sec)
  cache_key = (
    tuple(
      (r, str(meta_by_region[r].server_id), str(meta_by_region[r].generation), watermark_at.isoformat())
      for r in sorted(meta_by_region)
    ),
    tuple(resolved_buckets),
    round(target, 4),
    buf_sec,
  )

  async with _READINESS_CACHE_LOCK:
    if _READINESS_CACHE["key"] == cache_key and _READINESS_CACHE["value"] is not None:
      return _READINESS_CACHE["value"]

  bucket_set = set(resolved_buckets)
  col = ServerFileNode.get_motor_collection()

  async def _count_for_region(rname: str) -> tuple[str, int, dict[str, int]]:
    meta = meta_by_region[rname]
    meta_buckets = {
      str(entry.get("name") or ""): int(entry.get("object_count") or 0)
      for entry in (getattr(meta, "buckets", None) or [])
      if isinstance(entry, dict) and entry.get("name")
    }
    base_filter = {
      "server_id": meta.server_id,
      "generation": meta.generation,
      "kind": "file",
      "last_modified": {"$lte": watermark_at},
    }
    total_all = await col.count_documents(base_filter, maxTimeMS=8000)

    non_managed_total = 0
    small_managed_sum = 0
    large_managed: list[str] = []
    bucket_counts: dict[str, int] = {}

    for bname, meta_cnt in meta_buckets.items():
      if bname in bucket_set and meta_cnt > 20_000:
        large_managed.append(bname)
        continue
      cnt = await col.count_documents({**base_filter, "bucket": bname}, maxTimeMS=8000)
      if bname in bucket_set:
        bucket_counts[bname] = cnt
        small_managed_sum += cnt
      else:
        non_managed_total += cnt

    for bname in resolved_buckets:
      bucket_counts.setdefault(bname, 0)

    managed_total = max(total_all - non_managed_total, 0)
    if len(large_managed) == 1:
      bucket_counts[large_managed[0]] = max(managed_total - small_managed_sum, 0)
    elif len(large_managed) > 1:
      for bname in large_managed:
        bucket_counts[bname] = await col.count_documents(
          {**base_filter, "bucket": bname},
          maxTimeMS=15000,
        )
      managed_total = sum(bucket_counts.values())

    return rname, managed_total, bucket_counts

  try:
    region_results = await asyncio.gather(*(_count_for_region(r) for r in sorted(meta_by_region)))
  except Exception as error:
    logger.warning("按共同水位统计文件复制就位率失败: %s", error)
    return _empty_readiness_bundle(
      normalized_servers,
      resolved_buckets,
      target_percent=target,
      buffer_seconds=buf_sec,
      message="文件索引水位查询超时或暂不可用",
    )

  overall_covered = {rname: total for rname, total, _ in region_results}
  per_bucket_covered: dict[str, dict[str, int]] = {bname: {} for bname in resolved_buckets}
  for rname, _total, bmap in region_results:
    for bname, cnt in bmap.items():
      if bname in per_bucket_covered:
        per_bucket_covered[bname][rname] = cnt

  result = {
    "overall": build_watermark_readiness_from_counts(
      normalized_servers,
      overall_covered,
      watermark_at=watermark_at,
      cutoff_buffer_seconds=buf_sec,
      target_percent=target,
    ),
    "buckets": {
      bname: build_watermark_readiness_from_counts(
        normalized_servers,
        per_bucket_covered[bname],
        watermark_at=watermark_at,
        cutoff_buffer_seconds=buf_sec,
        target_percent=target,
      )
      for bname in resolved_buckets
    },
  }

  async with _READINESS_CACHE_LOCK:
    _READINESS_CACHE["key"] = cache_key
    _READINESS_CACHE["value"] = result

  return result
