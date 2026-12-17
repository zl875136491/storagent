"""Cross-region multipart upload quota reservations backed by Etcd."""
from __future__ import annotations

import asyncio
import contextvars
import json
import logging
import random
import secrets
import weakref
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, AsyncIterator, Awaitable, Callable

from aetcd import exceptions as aetcd_exceptions
import grpc

from src.configs.configs import settings
from src.core import etcd_op
from src.core.exception import CustomException, ErrorDesc
from src.utils.helpers import utc_now


logger = logging.getLogger(__name__)

_LOCK_FAILURES = weakref.WeakKeyDictionary()
_ACTIVE_QUOTA_CLIENT: contextvars.ContextVar[Any | None] = contextvars.ContextVar(
  "active_quota_client",
  default=None,
)
_ETCD_TIMEOUT_OVERRIDE: contextvars.ContextVar[float | None] = contextvars.ContextVar(
  "quota_etcd_timeout_override",
  default=None,
)

_STATE_VERSION = 1
_STATE_PREFIX = "quota/apps"
_ADMISSION_STATE_VERSION = 1
_ADMISSION_STATE_PREFIX = "quota/admission/apps"
_SESSION_PREFIX = "quota/uploads"
_LOCK_PREFIX = "/storagent/locks/quota"
_QUOTA_EXCEEDED_REASON = "APP 存储超出限额，请联系管理员处理"
_COMPACT_QUOTA_GENERATION = 2
_APPLICATION_FALLBACK_GENERATION = 3
_QUOTA_AGGREGATE_NOT_READY_REASON = "应用配额聚合尚未初始化，请稍后重试"
_FALLBACK_SESSIONS: dict[str, dict[str, Any]] = {}
_fallback_lock: asyncio.Lock | None = None
_fallback_lock_loop: asyncio.AbstractEventLoop | None = None
_cleanup_locks: dict[tuple[int, str], asyncio.Lock] = {}


class EtcdAdmissionUnavailable(Exception):
  """Compact Etcd admission did not complete within the request budget."""


def _etcd_error_types() -> tuple[type[BaseException], ...]:
  types: list[type[BaseException]] = [grpc.RpcError]
  for attr_name in ("ClientError", "EtcdException"):
    exc_type = getattr(aetcd_exceptions, attr_name, None)
    if isinstance(exc_type, type) and issubclass(exc_type, BaseException):
      types.append(exc_type)
  return tuple(types)


def _session_etcd_error(
  error: BaseException,
  message: str = "跨节点上传会话状态同步暂不可用，请稍后重试",
) -> CustomException:
  return CustomException(ErrorDesc.SYNC_FAILED, message)


class _LocalLease:
  def __init__(self, ttl: int = 60):
    self.ttl = ttl

  async def revoke(self) -> None:
    return None


class _NullEtcdClient:
  """Stand-in when the pooled Etcd client itself cannot be obtained in time."""

  async def get(self, _key: bytes):
    return None

  async def delete(self, _key: bytes):
    return None

  async def lease(self, ttl: int):
    return _LocalLease(ttl)

  async def close(self) -> None:
    return None


@asynccontextmanager
async def fallback_session_client() -> AsyncIterator[_NullEtcdClient]:
  """Provide a no-op Etcd client for uploads initiated under local fallback."""
  yield _NullEtcdClient()


def has_fallback_session(app_name: str, object_key: str) -> bool:
  return _session_key(app_name, object_key) in _FALLBACK_SESSIONS


def _etcd_admission_timeout_seconds() -> float:
  return max(float(settings.QUOTA_ETCD_ADMISSION_TIMEOUT_SECONDS), 0.05)


def _etcd_operation_timeout_seconds() -> float:
  return max(float(settings.QUOTA_ETCD_ADMISSION_TIMEOUT_SECONDS), 5.0)


def _fallback_session_lock() -> asyncio.Lock:
  global _fallback_lock, _fallback_lock_loop
  loop = asyncio.get_running_loop()
  if _fallback_lock is None or _fallback_lock_loop is not loop:
    _fallback_lock = asyncio.Lock()
    _fallback_lock_loop = loop
  return _fallback_lock


def _cleanup_app_lock(app_name: str) -> asyncio.Lock:
  loop_id = id(asyncio.get_running_loop())
  key = (loop_id, app_name)
  lock = _cleanup_locks.get(key)
  if lock is None:
    lock = asyncio.Lock()
    _cleanup_locks[key] = lock
  return lock


def reset_application_fallback_sessions() -> None:
  _FALLBACK_SESSIONS.clear()


@contextmanager
def _etcd_timeout_scope(seconds: float):
  token = _ETCD_TIMEOUT_OVERRIDE.set(max(float(seconds), 0.01))
  try:
    yield
  finally:
    _ETCD_TIMEOUT_OVERRIDE.reset(token)


async def _await_etcd(awaitable, *, timeout: float | None = None):
  effective_timeout = timeout if timeout is not None else _ETCD_TIMEOUT_OVERRIDE.get()
  budget = (
    _etcd_admission_timeout_seconds()
    if effective_timeout is None
    else max(float(effective_timeout), 0.01)
  )
  try:
    return await asyncio.wait_for(awaitable, timeout=budget)
  except asyncio.TimeoutError as error:
    raise EtcdAdmissionUnavailable("etcd operation timed out") from error


def _should_use_application_quota_fallback(error: BaseException) -> bool:
  if isinstance(error, (EtcdAdmissionUnavailable, TimeoutError, *_etcd_error_types())):
    return True
  if not isinstance(error, CustomException):
    return False
  if error.code != ErrorDesc.SYNC_FAILED.code:
    return False
  return _QUOTA_AGGREGATE_NOT_READY_REASON in str(error.reason or "")


@dataclass(frozen=True)
class UploadReservation:
  app_name: str
  api_key_id: str
  object_key: str
  upload_id: str
  source_server: str
  declared_size_bytes: int
  expires_at: datetime
  content_type: str = "application/octet-stream"
  status: str = "active"
  quota_generation: int = 1
  admission_usage_bytes: int = 0


@dataclass(frozen=True)
class PreparedPart:
  reservation: UploadReservation
  operation_id: str
  previous: dict[str, Any] | None


@dataclass(frozen=True)
class PreparedCompletion:
  reservation: UploadReservation
  already_completed: bool
  recovering: bool = False
  result: dict[str, Any] | None = None


@dataclass(frozen=True)
class PreparedAbort:
  reservation: UploadReservation
  already_aborted: bool
  recovering: bool


class QuotaLockLostCancellation(asyncio.CancelledError):
  pass


def raise_if_quota_lock_lost() -> None:
  task = asyncio.current_task()
  error = _LOCK_FAILURES.get(task) if task is not None else None
  if error is not None:
    raise QuotaLockLostCancellation() from error


def _state_key(app_name: str) -> str:
  return f"{_STATE_PREFIX}/{app_name}"


def _admission_state_key(app_name: str) -> str:
  return f"{_ADMISSION_STATE_PREFIX}/{app_name}"


def _session_key(app_name: str, object_key: str) -> str:
  return f"{_SESSION_PREFIX}/{app_name}/{object_key}"


def _full_key(key: str) -> bytes:
  return f"{etcd_op.ETCD_PREFIX}{key}".encode()


def _parse_datetime(value: Any) -> datetime | None:
  if not value:
    return None
  try:
    parsed = datetime.fromisoformat(str(value))
  except (TypeError, ValueError):
    return None
  if parsed.tzinfo is None:
    return parsed.replace(tzinfo=timezone.utc)
  return parsed.astimezone(timezone.utc)


def _new_expiry(now: datetime | None = None) -> datetime:
  now = now or utc_now()
  ttl = max(int(settings.APPLICATION_QUOTA_RESERVATION_TTL_SECONDS), 60)
  return now + timedelta(seconds=ttl)


def _terminal_ttl_seconds() -> int:
  active_ttl = max(int(settings.APPLICATION_QUOTA_RESERVATION_TTL_SECONDS), 60)
  terminal_ttl = max(
    int(getattr(settings, "APPLICATION_QUOTA_TERMINAL_SESSION_TTL_SECONDS", 3600)),
    60,
  )
  return min(terminal_ttl, active_ttl)


def _terminal_expiry(now: datetime | None = None) -> datetime:
  now = now or utc_now()
  return now + timedelta(seconds=_terminal_ttl_seconds())


def _normalize_state(raw: dict | None) -> dict:
  state = dict(raw or {})
  reservations = state.get("reservations")
  if not isinstance(reservations, dict):
    reservations = {}
  state.update({
    "version": _STATE_VERSION,
    "observed_usage_bytes": max(int(state.get("observed_usage_bytes") or 0), 0),
    "active_usage_bytes": max(int(state.get("active_usage_bytes") or 0), 0),
    "deleted_retained_bytes": max(int(state.get("deleted_retained_bytes") or 0), 0),
    "logical_usage_initialized": bool(state.get("logical_usage_initialized", False)),
    "observed_usage_updated_at": state.get("observed_usage_updated_at"),
    "reservations": reservations,
  })
  return state


def _normalize_admission_state(raw: dict | None) -> dict:
  """Normalize the compact request-time quota document.

  ``quota/apps/<app>`` is intentionally not normalized here: it can contain
  hundreds of multipart records and remains a compatibility ledger for old
  sessions. New admission decisions use this small counter document instead.
  """
  raw_state = dict(raw or {})
  state = dict(raw_state)
  state.update({
    "version": _ADMISSION_STATE_VERSION,
    "quota_bytes": max(int(state.get("quota_bytes") or 0), 0),
    "observed_usage_bytes": max(int(state.get("observed_usage_bytes") or 0), 0),
    "active_usage_bytes": max(int(state.get("active_usage_bytes") or 0), 0),
    "deleted_retained_bytes": max(int(state.get("deleted_retained_bytes") or 0), 0),
    "logical_usage_initialized": bool(state.get("logical_usage_initialized", False)),
    "observed_usage_updated_at": state.get("observed_usage_updated_at"),
    "reserved_bytes": max(int(state.get("reserved_bytes") or 0), 0),
    "reservation_count": max(int(state.get("reservation_count") or 0), 0),
    "legacy_reserved_bytes": max(int(state.get("legacy_reserved_bytes") or 0), 0),
    "legacy_reservation_count": max(int(state.get("legacy_reservation_count") or 0), 0),
    "compact_reserved_bytes": max(int(state.get("compact_reserved_bytes") or 0), 0),
    "compact_reservation_count": max(int(state.get("compact_reservation_count") or 0), 0),
    "legacy_snapshot_at": state.get("legacy_snapshot_at"),
  })
  # Keep the aggregate fields deterministic even if a hand-edited/old key
  # contains only the component counters.
  if any(
    key in raw_state
    for key in (
      "legacy_reserved_bytes",
      "compact_reserved_bytes",
      "legacy_reservation_count",
      "compact_reservation_count",
    )
  ):
    state["reserved_bytes"] = (
      int(state["legacy_reserved_bytes"]) + int(state["compact_reserved_bytes"])
    )
    state["reservation_count"] = (
      int(state["legacy_reservation_count"]) + int(state["compact_reservation_count"])
    )
  else:
    state["reserved_bytes"] = max(int(state.get("reserved_bytes") or 0), 0)
    state["reservation_count"] = max(int(state.get("reservation_count") or 0), 0)
  return state


def _legacy_reserved_totals(state: dict, now: datetime | None = None) -> tuple[int, int]:
  now = now or utc_now()
  reservations = state.get("reservations")
  if not isinstance(reservations, dict):
    return 0, 0
  values = [
    value for value in reservations.values()
    if isinstance(value, dict) and _reservation_counts_toward_quota(value, now)
  ]
  return (
    sum(max(int(value.get("declared_size_bytes") or 0), 0) for value in values),
    len(values),
  )


def _admission_from_legacy(
  legacy: dict,
  *,
  quota_bytes: int = 0,
  now: datetime | None = None,
) -> dict:
  legacy = _normalize_state(legacy)
  reserved_bytes, reservation_count = _legacy_reserved_totals(legacy, now)
  return _normalize_admission_state({
    "quota_bytes": max(int(quota_bytes), 0),
    "observed_usage_bytes": legacy.get("observed_usage_bytes"),
    "active_usage_bytes": legacy.get("active_usage_bytes"),
    "deleted_retained_bytes": legacy.get("deleted_retained_bytes"),
    "logical_usage_initialized": legacy.get("logical_usage_initialized"),
    "observed_usage_updated_at": legacy.get("observed_usage_updated_at"),
    "reserved_bytes": reserved_bytes,
    "reservation_count": reservation_count,
    "legacy_reserved_bytes": reserved_bytes,
    "legacy_reservation_count": reservation_count,
    "legacy_snapshot_at": (now or utc_now()).isoformat(),
  })


def _reservation_from_dict(app_name: str, data: dict) -> UploadReservation:
  expiry = _parse_datetime(data.get("expires_at")) or utc_now()
  return UploadReservation(
    app_name=app_name,
    api_key_id=str(data.get("api_key_id") or ""),
    object_key=str(data.get("object_key") or ""),
    upload_id=str(data.get("upload_id") or ""),
    source_server=str(data.get("source_server") or ""),
    declared_size_bytes=max(int(data.get("declared_size_bytes") or 0), 0),
    expires_at=expiry,
    content_type=str(data.get("content_type") or "application/octet-stream"),
    status=str(data.get("status") or "active"),
    quota_generation=max(int(data.get("quota_generation") or 1), 1),
    admission_usage_bytes=max(int(data.get("admission_usage_bytes") or 0), 0),
  )


def _reservation_expired(data: dict, now: datetime) -> bool:
  expires_at = _parse_datetime(data.get("expires_at"))
  return expires_at is None or expires_at <= now


def _reservation_needs_cleanup(data: dict, now: datetime) -> bool:
  return (
    str(data.get("status") or "") == "cleanup_pending"
    or _reservation_expired(data, now)
  )


def _reservation_counts_toward_quota(data: dict, now: datetime) -> bool:
  # Failed cleanup must fail closed even though the original lease expired.
  return (
    str(data.get("status") or "") == "cleanup_pending"
    or not _reservation_expired(data, now)
  )


def _usage_is_fresh(state: dict, now: datetime) -> bool:
  updated_at = _parse_datetime(state.get("observed_usage_updated_at"))
  if updated_at is None:
    return False
  max_age = max(float(settings.APPLICATION_QUOTA_USAGE_CACHE_SECONDS), 0.0)
  return (now - updated_at).total_seconds() <= max_age


def _validate_identity(
  data: dict,
  *,
  api_key_id: str,
  object_key: str,
  upload_id: str,
) -> None:
  if (
    str(data.get("object_key") or "") != object_key
    or str(data.get("upload_id") or "") != upload_id
  ):
    raise CustomException(ErrorDesc.INVALID_PARAMS, "上传会话不存在或已过期")
  if str(data.get("api_key_id") or "") != api_key_id:
    raise CustomException(
      ErrorDesc.INSUFFICIENT_PERMISSIONS,
      "上传会话不属于当前 API-KEY",
    )


@asynccontextmanager
async def _distributed_lock(lock_name: str) -> AsyncIterator[Any]:
  try:
    client = await _await_etcd(
      etcd_op.get_etcd_client(),
      timeout=_etcd_operation_timeout_seconds(),
    )
  except (EtcdAdmissionUnavailable, TimeoutError, *_etcd_error_types()) as error:
    raise _session_etcd_error(error, "跨节点配额锁暂不可用，请稍后重试") from error
  ttl = max(int(settings.REPLICATION_LOCK_TTL_SECONDS), 30)
  timeout = max(int(settings.REPLICATION_LOCK_TIMEOUT_SECONDS), 1)
  lock = client.lock(f"{_LOCK_PREFIX}/{lock_name}".encode(), ttl=ttl)
  acquired = False
  refresh_task = None
  owner_task = asyncio.current_task()
  refresh_error: BaseException | None = None

  async def refresh_lock():
    nonlocal refresh_error
    while True:
      await asyncio.sleep(max(ttl / 3, 5))
      try:
        await lock.refresh()
        if not await lock.is_acquired():
          raise RuntimeError("Etcd lock ownership was lost")
      except asyncio.CancelledError:
        raise
      except BaseException as error:
        refresh_error = error
        if owner_task is not None:
          _LOCK_FAILURES[owner_task] = error
          owner_task.cancel()
        return

  try:
    try:
      acquired = await lock.acquire(timeout=timeout)
    except (TimeoutError, *_etcd_error_types()) as error:
      raise _session_etcd_error(error, "跨节点配额锁暂不可用，请稍后重试") from error
    if not acquired:
      raise CustomException(ErrorDesc.STATUS_ERR, "应用配额正在由其他请求更新，请稍后重试")
    refresh_task = asyncio.create_task(refresh_lock())
    try:
      yield client
      if refresh_error is not None:
        raise CustomException(
          ErrorDesc.SYNC_FAILED,
          "应用配额锁续租失败，本次操作已安全中止",
        ) from refresh_error
    except asyncio.CancelledError as cancellation:
      if refresh_error is not None:
        raise CustomException(
          ErrorDesc.SYNC_FAILED,
          "应用配额锁续租失败，本次操作已安全中止",
        ) from refresh_error
      raise cancellation
  finally:
    if refresh_task is not None:
      refresh_task.cancel()
      try:
        await refresh_task
      except asyncio.CancelledError:
        pass
      except Exception as error:
        logger.warning("Quota lock refresh failed lock=%s: %s", lock_name, error)
    if acquired:
      try:
        await lock.release()
      except Exception as error:
        logger.warning("Quota lock release failed lock=%s: %s", lock_name, error)
    if owner_task is not None:
      _LOCK_FAILURES.pop(owner_task, None)
    await client.close()


@asynccontextmanager
async def application_quota_lock(app_name: str) -> AsyncIterator[Any]:
  async with _distributed_lock(f"application/{app_name}") as client:
    yield client


@asynccontextmanager
async def upload_part_lock(
  app_name: str,
  object_key: str,
  part_number: int,
) -> AsyncIterator[Any]:
  async with _distributed_lock(
    f"part/{app_name}/{object_key}/{part_number}"
  ) as client:
    yield client


@asynccontextmanager
async def quota_request_client() -> AsyncIterator[Any]:
  """Keep multipart init's compact admission on one Etcd connection.

  The request-path client is pooled; close() is a no-op so this context
  still owns the caller's use without forcing Authenticate on the next init.
  If the pool itself cannot be obtained in time, yield a null client so
  compact admission can fall back to the application quota fields.
  """
  try:
    client = await _await_etcd(etcd_op.get_etcd_client())
  except EtcdAdmissionUnavailable:
    logger.warning("Etcd 客户端获取超时，上传准入将使用应用配额字段")
    client = _NullEtcdClient()
  try:
    yield client
  finally:
    await client.close()


async def _read_dict(key: str, client: Any) -> dict:
  fallback = _FALLBACK_SESSIONS.get(key)
  if fallback is not None:
    return dict(fallback)
  return await _await_etcd(etcd_op.pull_from_etcd_by_key(key, client=client))


async def _read_session_dict(key: str, client: Any) -> dict:
  """Read an upload session without masking Etcd outages as missing sessions."""
  fallback = _FALLBACK_SESSIONS.get(key)
  if fallback is not None:
    return dict(fallback)
  try:
    with _etcd_timeout_scope(_etcd_operation_timeout_seconds()):
      return await _read_dict(key, client)
  except (EtcdAdmissionUnavailable, TimeoutError, *_etcd_error_types()) as error:
    raise _session_etcd_error(error) from error


async def _read_dict_with_rev(key: str, client: Any) -> tuple[dict, int | None]:
  fallback = _FALLBACK_SESSIONS.get(key)
  if fallback is not None:
    return dict(fallback), 1
  return await _await_etcd(etcd_op.pull_from_etcd_by_key_with_rev(key, client=client))


async def _cas_put_many(
  client: Any,
  writes: list[tuple[str, dict, int | None, Any]],
) -> bool:
  """Atomically compare and write a small set of JSON Etcd keys."""
  compares = []
  operations = []
  for key, value, revision, lease in writes:
    full_key = _full_key(key)
    if revision is None:
      compares.append(client.transactions.create(full_key) == 0)
    else:
      compares.append(client.transactions.mod(full_key) == revision)
    payload = json.dumps(value, separators=(",", ":")).encode()
    if lease is None or isinstance(lease, _LocalLease):
      operations.append(client.transactions.put(full_key, payload))
    else:
      operations.append(client.transactions.put(full_key, payload, lease=lease))
  status, _ = await _await_etcd(
    client.transaction(
      compare=compares,
      success=operations,
      failure=[],
    )
  )
  return bool(status)


async def _merge_quota_session(
  key: str,
  mutator: Callable[[dict], dict],
  *,
  client: Any = None,
  lease: Any = None,
) -> dict:
  async with _fallback_session_lock():
    if key in _FALLBACK_SESSIONS:
      updated = mutator(dict(_FALLBACK_SESSIONS[key]))
      _FALLBACK_SESSIONS[key] = updated
      return updated
  effective_lease = None if isinstance(lease, _LocalLease) else lease
  try:
    return await _await_etcd(
      etcd_op.merge_update_etcd_key(
        key,
        mutator,
        client=client,
        lease=effective_lease,
      ),
      timeout=_etcd_operation_timeout_seconds(),
    )
  except CustomException:
    raise
  except (EtcdAdmissionUnavailable, TimeoutError, RuntimeError, *_etcd_error_types()) as error:
    raise _session_etcd_error(error, "跨节点上传会话状态写入失败，请稍后重试") from error


async def _finalize_application_fallback(
  reservation: UploadReservation,
  *,
  completed: bool,
) -> None:
  key = _session_key(reservation.app_name, reservation.object_key)
  async with _fallback_session_lock():
    session = _FALLBACK_SESSIONS.get(key)
    if isinstance(session, dict):
      session["quota_finalized"] = True
      session["status"] = "completed" if completed else "aborted"
      session["expires_at"] = _terminal_expiry().isoformat()
  if completed:
    await _bump_application_quota_usage(
      reservation.app_name,
      reservation.declared_size_bytes,
    )


async def _read_admission_state(
  app_name: str,
  client: Any,
) -> tuple[dict | None, int | None]:
  raw, revision = await _read_dict_with_rev(_admission_state_key(app_name), client)
  if revision is None:
    return None, None
  return _normalize_admission_state(raw), revision


def _admission_reservation_bytes(state: dict) -> int:
  return max(int(state.get("reserved_bytes") or 0), 0)


def _admission_reservation_count(state: dict) -> int:
  return max(int(state.get("reservation_count") or 0), 0)


async def _update_admission_state(
  app_name: str,
  client: Any,
  mutator: Callable[[dict], dict],
) -> dict:
  """CAS-update a compact state; fail if migration has not initialized it."""
  key = _admission_state_key(app_name)
  for attempt in range(etcd_op.CAS_MAX_RETRIES):
    state, revision = await _read_admission_state(app_name, client)
    if state is None or revision is None:
      raise CustomException(ErrorDesc.SYNC_FAILED, _QUOTA_AGGREGATE_NOT_READY_REASON)
    updated = _normalize_admission_state(mutator(dict(state)))
    if await _cas_put_many(client, [(key, updated, revision, None)]):
      return updated
    await asyncio.sleep(0.05 * (attempt + 1))
  raise RuntimeError(f"无法更新应用配额准入状态 app={app_name}")


async def _update_admission_state_if_present(
  app_name: str,
  client: Any,
  mutator: Callable[[dict], dict],
) -> dict | None:
  """CAS-update compact state when an application has been migrated."""
  key = _admission_state_key(app_name)
  for attempt in range(etcd_op.CAS_MAX_RETRIES):
    state, revision = await _read_admission_state(app_name, client)
    if state is None or revision is None:
      return None
    updated = _normalize_admission_state(mutator(dict(state)))
    if await _cas_put_many(client, [(key, updated, revision, None)]):
      return updated
    await asyncio.sleep(0.05 * (attempt + 1))
  raise RuntimeError(f"无法更新应用配额准入状态 app={app_name}")


async def get_observed_usage_bytes(app_name: str, client: Any = None) -> int:
  """Read the monotonic cross-region logical usage tracked in Etcd."""
  own_client = client is None
  if own_client:
    client = await etcd_op.get_etcd_client()
  try:
    state, _ = await _read_admission_state(app_name, client)
    if state is None:
      state = _normalize_state(await _read_dict(_state_key(app_name), client))
    return max(int(state.get("observed_usage_bytes") or 0), 0)
  finally:
    if own_client:
      await client.close()


async def get_usage_aggregate(app_name: str, client: Any = None) -> dict[str, Any]:
  """Read the replicated logical-usage aggregate without contacting MinIO."""
  own_client = client is None
  if own_client:
    client = await etcd_op.get_etcd_client()
  try:
    state, _ = await _read_admission_state(app_name, client)
    if state is None:
      state = _normalize_state(await _read_dict(_state_key(app_name), client))
    active = max(int(state.get("active_usage_bytes") or 0), 0)
    observed = max(int(state.get("observed_usage_bytes") or 0), 0)
    initialized = bool(state.get("logical_usage_initialized"))
    return {
      "quota_bytes": max(int(state.get("quota_bytes") or 0), 0),
      "usage_bytes": active if initialized else observed,
      "active_usage_bytes": active,
      "observed_usage_bytes": observed,
      "deleted_retained_bytes": max(int(state.get("deleted_retained_bytes") or 0), 0),
      "updated_at": _parse_datetime(state.get("observed_usage_updated_at")),
      "initialized": initialized,
      "admission_ready": initialized,
    }
  finally:
    if own_client:
      await client.close()


async def set_admission_quota(
  app_name: str,
  quota_bytes: int,
  *,
  client: Any = None,
) -> None:
  """Publish a quota-limit change to the compact admission document."""
  if client is None:
    client = _ACTIVE_QUOTA_CLIENT.get()
  if client is None:
    # Test doubles and legacy maintenance callers may not hold the quota
    # guard. They will be reconciled by the next authority sweep.
    return
  await _update_admission_state_if_present(
    app_name,
    client,
    lambda state: {**state, "quota_bytes": max(int(quota_bytes), 1)},
  )


async def reconcile_usage_aggregate(
  app_name: str,
  observed_usage: int,
  *,
  quota_bytes: int | None = None,
) -> dict[str, Any]:
  """Seed or reconcile the logical quota aggregate from a worker observation.

  This function deliberately does not discover usage itself. The caller is a
  scheduled authority worker that has already completed a full MinIO scan, so
  request-time diagnostics can remain aggregate-only.
  """
  async with application_quota_lock(app_name) as client:
    with _etcd_timeout_scope(max(_etcd_operation_timeout_seconds(), 10.0)):
      # The compact admission record must contain the authoritative limit before
      # request traffic is allowed to use it. Resolve that limit in the
      # background authority pass, where reading the (potentially large)
      # applications document is acceptable; multipart/init never performs this
      # fallback read.
      if quota_bytes is None or int(quota_bytes) <= 0:
        applications = await _read_dict("applications", client)
        entry = applications.get(app_name)
        if not isinstance(entry, dict):
          raise CustomException(ErrorDesc.SYNC_FAILED, "应用未写入跨节点配置")
        try:
          quota_bytes = int(entry.get("quota_bytes") or 0)
        except (TypeError, ValueError) as error:
          raise CustomException(ErrorDesc.SYNC_FAILED, "应用配额不是正整数") from error
        if quota_bytes <= 0:
          raise CustomException(ErrorDesc.SYNC_FAILED, "应用配额不是正整数")

      legacy_state, cleaned = await _reconcile_state_locked(
        app_name,
        client,
        observed_usage=max(int(observed_usage), 0),
      )
      legacy_reserved_bytes, legacy_reservation_count = _legacy_reserved_totals(
        legacy_state
      )
      compact_drift: dict[str, int] = {}
      compact_cleaned = await _cleanup_expired_compact_sessions_locked(
        app_name,
        client,
        max_reclaim=None,
        cleanup_finalized_orphans=True,
        drift_out=compact_drift,
      )
      drift_bytes = int(compact_drift.get("bytes", 0))
      drift_count = int(compact_drift.get("count", 0))
      key = _admission_state_key(app_name)
      for attempt in range(etcd_op.CAS_MAX_RETRIES):
        state, revision = await _read_admission_state(app_name, client)
        if state is None:
          updated = _admission_from_legacy(
            legacy_state,
            quota_bytes=max(int(quota_bytes), 1),
          )
        else:
          updated = dict(state)
          updated["quota_bytes"] = max(int(quota_bytes), 1)
          updated["observed_usage_bytes"] = max(
            int(updated.get("observed_usage_bytes") or 0),
            int(legacy_state.get("observed_usage_bytes") or 0),
          )
          updated["active_usage_bytes"] = max(
            int(updated.get("active_usage_bytes") or 0),
            int(legacy_state.get("active_usage_bytes") or 0),
          )
          updated["logical_usage_initialized"] = (
            bool(updated.get("logical_usage_initialized"))
            or bool(legacy_state.get("logical_usage_initialized"))
          )
          updated["observed_usage_updated_at"] = (
            legacy_state.get("observed_usage_updated_at")
            or updated.get("observed_usage_updated_at")
          )
          updated["legacy_reserved_bytes"] = legacy_reserved_bytes
          updated["legacy_reservation_count"] = legacy_reservation_count
          reconciled_compact_bytes = max(
            int(updated.get("compact_reserved_bytes") or 0) - drift_bytes,
            0,
          )
          reconciled_compact_count = max(
            int(updated.get("compact_reservation_count") or 0) - drift_count,
            0,
          )
          updated["compact_reserved_bytes"] = reconciled_compact_bytes
          updated["compact_reservation_count"] = reconciled_compact_count
          updated["reserved_bytes"] = legacy_reserved_bytes + reconciled_compact_bytes
          updated["reservation_count"] = legacy_reservation_count + reconciled_compact_count
          updated["legacy_snapshot_at"] = utc_now().isoformat()
        updated = _normalize_admission_state(updated)
        if await _cas_put_many(client, [(key, updated, revision, None)]):
          state = updated
          break
        await asyncio.sleep(0.05 * (attempt + 1))
      else:
        raise RuntimeError("无法刷新应用配额准入聚合")
  active = max(int(state.get("active_usage_bytes") or 0), 0)
  observed = max(int(state.get("observed_usage_bytes") or 0), 0)
  initialized = bool(state.get("logical_usage_initialized"))
  return {
    "usage_bytes": active if initialized else observed,
    "initialized": initialized,
    "cleaned_reservation_count": len(cleaned) + compact_cleaned,
  }


async def _delete_key(key: str, client: Any) -> None:
  if key in _FALLBACK_SESSIONS:
    _FALLBACK_SESSIONS.pop(key, None)
    return
  try:
    await _await_etcd(client.delete(_full_key(key)))
  except EtcdAdmissionUnavailable:
    return


async def _new_session_lease(client: Any, *, ttl_seconds: int | None = None):
  ttl = max(
    int(
      settings.APPLICATION_QUOTA_RESERVATION_TTL_SECONDS
      if ttl_seconds is None
      else ttl_seconds
    ),
    60,
  )
  if isinstance(client, _NullEtcdClient):
    return _LocalLease(ttl)
  try:
    return await _await_etcd(
      client.lease(ttl),
      timeout=_etcd_operation_timeout_seconds(),
    )
  except (EtcdAdmissionUnavailable, AttributeError, TimeoutError, *_etcd_error_types()):
    return _LocalLease(ttl)


def _is_no_such_upload_error(error: Exception) -> bool:
  values = [
    getattr(error, "code", ""),
    getattr(error, "message", ""),
    str(error),
  ]
  normalized = " ".join(str(value) for value in values if value).lower()
  return "nosuchupload" in normalized or "no such upload" in normalized


def _same_reservation_identity(current: dict, expected: dict) -> bool:
  return all(
    str(current.get(field) or "") == str(expected.get(field) or "")
    for field in ("api_key_id", "object_key", "upload_id")
  )


async def _cleanup_minio_reservations(
  app_name: str,
  reservations: list[dict],
) -> list[dict]:
  """Return only reservations whose MPU is absent or was aborted."""
  if not reservations:
    return []
  from src.core.minio_op import get_minio_client
  from src.modules.storage import crud as storage_crud

  abort_semaphore = asyncio.Semaphore(10)

  async def abort_one(data: dict) -> bool:
    async with abort_semaphore:
      upload_id = str(data.get("upload_id") or "")
      object_key = str(data.get("object_key") or "")
      source_server = str(data.get("source_server") or "")
      # A process may stop before MinIO returned an upload ID. No addressable
      # multipart upload exists in that state, so the reservation can be removed.
      if not upload_id:
        return True
      if not object_key or not source_server:
        logger.warning(
          "Expired multipart cleanup retained incomplete reservation app=%s "
          "object=%s source=%s",
          app_name,
          object_key,
          source_server,
        )
        return False
      try:
        server = await storage_crud.read_minio_server_by_region_name(source_server)
        if not server:
          logger.warning(
            "Expired multipart cleanup retained reservation because source is "
            "unknown app=%s object=%s source=%s",
            app_name,
            object_key,
            source_server,
          )
          return False
        access_key, secret_key = storage_crud.plain_minio_credentials(server)
        minio_client = get_minio_client(
          server.host,
          server.minio_port,
          access_key,
          secret_key,
        )
        await asyncio.to_thread(
          minio_client._abort_multipart_upload,
          app_name,
          object_key,
          upload_id,
        )
        return True
      except Exception as error:
        if _is_no_such_upload_error(error):
          return True
        logger.warning(
          "Expired multipart abort failed app=%s object=%s source=%s: %s",
          app_name,
          object_key,
          source_server,
          error,
        )
        return False

  results = await asyncio.gather(*(abort_one(data) for data in reservations))
  return [data for data, success in zip(reservations, results) if success]


async def _delete_finalized_orphan_keys(
  client: Any,
  orphans: list[tuple[str, int]],
) -> int:
  """Delete expired finalized session keys that lacked an active Etcd lease."""
  if not orphans or isinstance(client, _NullEtcdClient):
    return 0
  deleted = 0
  batch_size = 25
  with _etcd_timeout_scope(_etcd_operation_timeout_seconds()):
    for offset in range(0, len(orphans), batch_size):
      chunk = orphans[offset:offset + batch_size]
      compares = []
      operations = []
      for full_key_str, mod_rev in chunk:
        if mod_rev <= 0:
          continue
        raw_key = full_key_str.encode()
        compares.append(client.transactions.mod(raw_key) == mod_rev)
        operations.append(client.transactions.delete(raw_key))
      if compares and operations:
        try:
          status, _ = await _await_etcd(
            client.transaction(compare=compares, success=operations, failure=[]),
          )
          if status:
            deleted += len(operations)
            continue
        except Exception:
          pass
      for full_key_str, _mod_rev in chunk:
        short_key = full_key_str.removeprefix(etcd_op.ETCD_PREFIX)
        try:
          current, rev = await _read_dict_with_rev(short_key, client)
          if rev is None:
            continue
          if isinstance(current, dict) and bool(current.get("quota_finalized")) and _reservation_expired(current, utc_now()):
            raw_key = _full_key(short_key)
            ok, _ = await _await_etcd(
              client.transaction(
                compare=[client.transactions.mod(raw_key) == rev],
                success=[client.transactions.delete(raw_key)],
                failure=[],
              ),
            )
            if ok:
              deleted += 1
        except Exception:
          continue
  return deleted


def _decrement_admission_counts(
  admission: dict,
  *,
  release_bytes: int,
  release_count: int,
) -> dict:
  updated = dict(admission)
  updated["compact_reserved_bytes"] = max(
    int(updated.get("compact_reserved_bytes") or 0) - max(int(release_bytes), 0),
    0,
  )
  updated["compact_reservation_count"] = max(
    int(updated.get("compact_reservation_count") or 0) - max(int(release_count), 0),
    0,
  )
  updated["reserved_bytes"] = max(
    int(updated.get("legacy_reserved_bytes") or 0)
    + int(updated["compact_reserved_bytes"]),
    0,
  )
  updated["reservation_count"] = max(
    int(updated.get("legacy_reservation_count") or 0)
    + int(updated["compact_reservation_count"]),
    0,
  )
  return _normalize_admission_state(updated)


async def _delete_single_expired_compact_reservation(
  client: Any,
  app_name: str,
  data: dict,
) -> bool:
  reservation = _reservation_from_dict(app_name, data)
  state_key = _admission_state_key(app_name)
  session_key = _session_key(app_name, reservation.object_key)
  with _etcd_timeout_scope(_etcd_operation_timeout_seconds()):
    for attempt in range(min(int(etcd_op.CAS_MAX_RETRIES), 4)):
      admission, admission_revision = await _read_dict_with_rev(state_key, client)
      if admission_revision is None or not isinstance(admission, dict):
        return False
      admission = _normalize_admission_state(admission)
      session, session_revision = await _read_dict_with_rev(session_key, client)
      if session_revision is None or not isinstance(session, dict):
        return False
      if int(session.get("quota_generation") or 1) != _COMPACT_QUOTA_GENERATION:
        return False
      if bool(session.get("quota_finalized")):
        return False
      try:
        _validate_identity(
          session,
          api_key_id=reservation.api_key_id,
          object_key=reservation.object_key,
          upload_id=reservation.upload_id,
        )
      except CustomException:
        return False
      updated_admission = _decrement_admission_counts(
        admission,
        release_bytes=reservation.declared_size_bytes,
        release_count=1,
      )
      adm_full = _full_key(state_key)
      sess_full = _full_key(session_key)
      status, _ = await _await_etcd(
        client.transaction(
          compare=[
            client.transactions.mod(adm_full) == admission_revision,
            client.transactions.mod(sess_full) == session_revision,
          ],
          success=[
            client.transactions.put(
              adm_full,
              json.dumps(updated_admission, separators=(",", ":")).encode(),
            ),
            client.transactions.delete(sess_full),
          ],
          failure=[],
        ),
      )
      if status:
        return True
      await asyncio.sleep(0.05 * (attempt + 1))
  return False


async def _delete_expired_compact_batch(
  client: Any,
  app_name: str,
  aborted_items: list[dict],
) -> int:
  """Release expired compact reservations and delete their keys atomically in batches."""
  if not aborted_items:
    return 0
  state_key = _admission_state_key(app_name)
  adm_full = _full_key(state_key)
  cleaned = 0
  batch_size = 25
  with _etcd_timeout_scope(_etcd_operation_timeout_seconds()):
    for offset in range(0, len(aborted_items), batch_size):
      chunk = aborted_items[offset:offset + batch_size]
      try:
        admission, admission_revision = await _read_dict_with_rev(state_key, client)
        if admission_revision is None or not isinstance(admission, dict):
          break
        admission = _normalize_admission_state(admission)
        compares = [client.transactions.mod(adm_full) == admission_revision]
        deletes = []
        matched: list[dict] = []
        release_bytes = 0
        for item in chunk:
          reservation = _reservation_from_dict(app_name, item)
          session_key = _session_key(app_name, reservation.object_key)
          session, session_revision = await _read_dict_with_rev(session_key, client)
          if session_revision is None or not isinstance(session, dict):
            continue
          if int(session.get("quota_generation") or 1) != _COMPACT_QUOTA_GENERATION:
            continue
          if bool(session.get("quota_finalized")):
            continue
          try:
            _validate_identity(
              session,
              api_key_id=reservation.api_key_id,
              object_key=reservation.object_key,
              upload_id=reservation.upload_id,
            )
          except CustomException:
            continue
          sess_full = _full_key(session_key)
          compares.append(client.transactions.mod(sess_full) == session_revision)
          deletes.append(client.transactions.delete(sess_full))
          matched.append(item)
          release_bytes += reservation.declared_size_bytes

        if not matched:
          continue
        updated_admission = _decrement_admission_counts(
          admission,
          release_bytes=release_bytes,
          release_count=len(matched),
        )
        operations = [
          client.transactions.put(
            adm_full,
            json.dumps(updated_admission, separators=(",", ":")).encode(),
          ),
          *deletes,
        ]
        status, _ = await _await_etcd(
          client.transaction(compare=compares, success=operations, failure=[]),
        )
        if status:
          cleaned += len(matched)
          continue
      except Exception as error:
        logger.warning(
          "Expired compact batch cleanup retry individually app=%s count=%s: %s",
          app_name,
          len(chunk),
          error,
        )
        matched = chunk

      for item in matched:
        try:
          if await _delete_single_expired_compact_reservation(client, app_name, item):
            cleaned += 1
        except Exception as error:
          logger.warning(
            "Expired compact quota cleanup state update failed app=%s object=%s: %s",
            app_name,
            item.get("object_key"),
            error,
          )
  return cleaned


async def _cleanup_expired_compact_sessions_locked(
  app_name: str,
  client: Any,
  *,
  max_reclaim: int | None = None,
  cleanup_finalized_orphans: bool = True,
  drift_out: dict[str, int] | None = None,
) -> int:
  """Abort and remove expired compact sessions via bounded Etcd range pages.

  Multipart/init does not list sessions on the hot path. Request-time reclaim
  only runs when the active reservation counter is at the cap, uses a bounded
  page scan + ``max_reclaim`` budget so it never exceeds gRPC message limits or
  stalls HTTP callers, while background reconciliation sweeps the full prefix
  including expired finalized orphans that lacked an Etcd lease and measures
  snapshot drift caused by expired session leases.
  """
  measure_drift = max_reclaim is None and drift_out is not None
  snapshot_rev: int | None = None
  if measure_drift:
    raw_adm, adm_rev, snapshot_rev = await _await_etcd(
      etcd_op.pull_from_etcd_by_key_snapshot(
        _admission_state_key(app_name),
        client=client,
      )
    )
    if adm_rev is None:
      return 0
    baseline_adm = _normalize_admission_state(raw_adm)
  else:
    baseline_adm, _ = await _read_admission_state(app_name, client)
    if baseline_adm is None:
      return 0

  baseline_bytes = max(int(baseline_adm.get("compact_reserved_bytes") or 0), 0)
  baseline_count = max(int(baseline_adm.get("compact_reservation_count") or 0), 0)
  prefix = f"{_SESSION_PREFIX}/{app_name}/"
  now = utc_now()

  async def _scan_prefix(*, use_snapshot: bool) -> tuple[list[dict], list[tuple[str, int]], int, int]:
    expired_items: list[dict] = []
    orphan_items: list[tuple[str, int]] = []
    scanned_bytes = 0
    scanned_count = 0
    rev = (snapshot_rev or 0) if use_snapshot else 0
    page_iter = (
      etcd_op.iter_etcd_prefix_pages(
        prefix,
        client=client,
        page_size=200,
        ignore_invalid_json=True,
        revision=rev,
      )
      if rev > 0
      else etcd_op.iter_etcd_prefix_pages(
        prefix,
        client=client,
        page_size=200,
        ignore_invalid_json=True,
      )
    )
    async for page in page_iter:
      for full_key, raw, lease_id, mod_revision in page:
        if not isinstance(raw, dict):
          continue
        if int(raw.get("quota_generation") or 1) != _COMPACT_QUOTA_GENERATION:
          continue
        is_finalized = bool(raw.get("quota_finalized"))
        if not is_finalized:
          scanned_bytes += max(int(raw.get("declared_size_bytes") or 0), 0)
          scanned_count += 1
        if not _reservation_expired(raw, now):
          continue
        if is_finalized:
          if cleanup_finalized_orphans and lease_id == 0:
            orphan_items.append((str(full_key), mod_revision))
          continue
        item = dict(raw)
        item.setdefault("object_key", str(full_key).rsplit("/", 1)[-1])
        expired_items.append(item)
        if max_reclaim is not None and len(expired_items) >= max_reclaim:
          break
      if max_reclaim is not None and len(expired_items) >= max_reclaim:
        break
    return expired_items, orphan_items, scanned_bytes, scanned_count

  compacted_err = getattr(aetcd_exceptions, "RevisionCompactedError", None)
  drift_measured = measure_drift
  try:
    expired, finalized_orphans, scanned_unfinalized_bytes, scanned_unfinalized_count = await _scan_prefix(
      use_snapshot=bool(measure_drift and snapshot_rev),
    )
  except Exception as error:
    if (
      measure_drift
      and snapshot_rev
      and isinstance(compacted_err, type)
      and isinstance(error, compacted_err)
    ):
      logger.warning("Etcd 紧凑配额快照版本已压缩，跳过本轮计数漂移修正 app=%s rev=%s", app_name, snapshot_rev)
      drift_measured = False
      expired, finalized_orphans, scanned_unfinalized_bytes, scanned_unfinalized_count = await _scan_prefix(
        use_snapshot=False,
      )
    else:
      raise

  if drift_out is not None:
    if drift_measured:
      drift_out["bytes"] = baseline_bytes - scanned_unfinalized_bytes
      drift_out["count"] = baseline_count - scanned_unfinalized_count
    else:
      drift_out["bytes"] = 0
      drift_out["count"] = 0

  if finalized_orphans:
    await _delete_finalized_orphan_keys(client, finalized_orphans)
  if not expired:
    return 0

  aborted = await _cleanup_minio_reservations(app_name, expired)
  return await _delete_expired_compact_batch(client, app_name, aborted)


async def _delete_session_if_matches(
  app_name: str,
  reservation: dict,
  client: Any,
) -> bool:
  """CAS-delete an expired session without deleting a concurrently changed key."""
  object_key = str(reservation.get("object_key") or "")
  if not object_key:
    return False
  key = _session_key(app_name, object_key)
  full_key = _full_key(key)
  try:
    for attempt in range(etcd_op.CAS_MAX_RETRIES):
      session, mod_revision = await etcd_op.pull_from_etcd_by_key_with_rev(
        key,
        client=client,
      )
      if mod_revision is None:
        return True
      if not isinstance(session, dict) or not _same_reservation_identity(
        session,
        reservation,
      ):
        logger.warning(
          "Expired quota session identity changed; retaining reservation "
          "app=%s object=%s",
          app_name,
          object_key,
        )
        return False
      status, _ = await client.transaction(
        compare=[client.transactions.mod(full_key) == mod_revision],
        success=[client.transactions.delete(full_key)],
        failure=[],
      )
      if status:
        return True
      await asyncio.sleep(0.05 * (attempt + 1))
  except Exception as error:
    logger.warning(
      "Expired quota session cleanup failed app=%s object=%s: %s",
      app_name,
      object_key,
      error,
    )
    return False
  return False


async def _reconcile_state_locked(
  app_name: str,
  client: Any,
  *,
  usage_loader: Callable[[], Awaitable[int]] | None = None,
  observed_usage: int | None = None,
  skip_usage_refresh: bool = False,
) -> tuple[dict, list[dict]]:
  now = utc_now()
  current = _normalize_state(await _read_dict(_state_key(app_name), client))
  cleanup_now = [
    value for value in current["reservations"].values()
    if isinstance(value, dict) and _reservation_needs_cleanup(value, now)
  ]
  # Expired multipart sessions can be cleaned up by aborting their known
  # upload IDs; that cleanup does not require a full bucket scan. Callers that
  # still provide a legacy usage loader may use it as a cleanup barrier, while
  # multipart/init passes no loader and therefore never scans MinIO here.
  # Quota expansions pass skip_usage_refresh=True so they never trigger a live
  # MinIO scan or prematurely mark logical_usage_initialized from cached data.
  must_refresh = (
    not skip_usage_refresh
    and (
      (
        not current["logical_usage_initialized"]
        and not _usage_is_fresh(current, now)
      )
      or (bool(cleanup_now) and usage_loader is not None)
    )
  )
  refreshed_usage = observed_usage
  if must_refresh and refreshed_usage is None:
    if usage_loader is None:
      raise CustomException(
        ErrorDesc.MINIO_ACCESS_FAILED,
        _QUOTA_AGGREGATE_NOT_READY_REASON,
      )
    refreshed_usage = max(int(await usage_loader()), 0)

  cleanup_attempt_id = secrets.token_urlsafe(18)
  pending: dict[str, dict] = {}

  def mutator(raw: dict) -> dict:
    # merge_update_etcd_key may retry the mutator after a failed CAS. Only
    # clean up reservations marked by the successful attempt; a concurrent
    # part upload may have renewed one between attempts.
    pending.clear()
    state = _normalize_state(raw)
    if refreshed_usage is not None:
      # There is no object-deletion API today, so confirmed logical usage can
      # only grow. During replication lag, max(per-region scan) may temporarily
      # be lower than the already confirmed cross-region total.
      state["observed_usage_bytes"] = max(
        int(state.get("observed_usage_bytes") or 0),
        int(refreshed_usage),
        0,
      )
      state["observed_usage_updated_at"] = now.isoformat()
      if not state["logical_usage_initialized"]:
        # Seed the active logical counter from the reconciled high-water mark.
        # A regional MinIO scan can lag replication and report less than Etcd
        # already confirmed, so initializing from `refreshed_usage` here could
        # temporarily admit an upload beyond the application's hard quota.
        state["active_usage_bytes"] = max(
          int(state.get("active_usage_bytes") or 0),
          int(state["observed_usage_bytes"]),
        )
        state["logical_usage_initialized"] = True
    for reservation_id, data in list(state["reservations"].items()):
      if not isinstance(data, dict):
        state["reservations"].pop(reservation_id, None)
        continue
      if not _reservation_needs_cleanup(data, now):
        continue
      data.update({
        "status": "cleanup_pending",
        "cleanup_attempt_id": cleanup_attempt_id,
        "cleanup_attempted_at": now.isoformat(),
      })
      pending[reservation_id] = dict(data)
    return state

  state = await etcd_op.merge_update_etcd_key(
    _state_key(app_name),
    mutator,
    client=client,
  )
  pending_values = list(pending.values())
  if not pending_values:
    return _normalize_state(state), []

  aborted = await _cleanup_minio_reservations(app_name, pending_values)
  session_cleaned = []
  for data in aborted:
    if await _delete_session_if_matches(app_name, data, client):
      session_cleaned.append(data)
  if not session_cleaned:
    return _normalize_state(state), []

  cleaned: dict[str, dict] = {}

  def remove_mutator(raw: dict) -> dict:
    cleaned.clear()
    current_state = _normalize_state(raw)
    for expected in session_cleaned:
      reservation_id = str(expected.get("object_key") or "")
      stored = current_state["reservations"].get(reservation_id)
      if (
        isinstance(stored, dict)
        and stored.get("status") == "cleanup_pending"
        and stored.get("cleanup_attempt_id") == cleanup_attempt_id
        and _same_reservation_identity(stored, expected)
      ):
        cleaned[reservation_id] = dict(stored)
        current_state["reservations"].pop(reservation_id, None)
    return current_state

  state = await etcd_op.merge_update_etcd_key(
    _state_key(app_name),
    remove_mutator,
    client=client,
  )
  return _normalize_state(state), list(cleaned.values())


async def _reserve_upload_compact(
  *,
  app_name: str,
  api_key_id: str,
  object_key: str,
  source_server: str,
  declared_size_bytes: int,
  content_type: str,
  quota_loader: Callable[[Any], Awaitable[int]] | None,
  usage_loader: Callable[[], Awaitable[int]] | None,
  block_percent: int,
  client: Any,
) -> UploadReservation:
  """Reserve an upload using only the compact admission document.

  The Etcd CAS is the concurrency primitive here.  No distributed lock is
  needed: the transaction compares the admission revision and the session's
  create revision in one round trip, so concurrent regions cannot oversell.
  """
  now = utc_now()
  expires_at = _new_expiry(now)
  admission_key = _admission_state_key(app_name)
  session_key = _session_key(app_name, object_key)

  compact_retries = max(int(etcd_op.CAS_MAX_RETRIES), 24)
  reclaimed = False
  for attempt in range(compact_retries):
    admission, admission_revision = await _read_admission_state(app_name, client)
    if admission is None:
      # Never migrate the large legacy APP document in a request. The
      # authority worker creates this compact record during its scheduled
      # reconciliation pass; until then fail closed and ask the caller to
      # retry after the aggregate is ready.
      raise CustomException(
        ErrorDesc.SYNC_FAILED,
        _QUOTA_AGGREGATE_NOT_READY_REASON,
      )

    # The authority worker and quota-update path publish this limit alongside
    # the compact counters. A missing/invalid limit means the migration has
    # not completed; do not read the large applications document here.
    quota_bytes = max(int(admission.get("quota_bytes") or 0), 0)
    if quota_bytes <= 0:
      raise CustomException(
        ErrorDesc.SYNC_FAILED,
        _QUOTA_AGGREGATE_NOT_READY_REASON,
      )
    if not admission.get("logical_usage_initialized"):
      # A sampled usage value is only safe after the authority worker has
      # initialized the logical counter. Request traffic must not invoke a
      # MinIO loader as a migration shortcut.
      raise CustomException(
        ErrorDesc.SYNC_FAILED,
        _QUOTA_AGGREGATE_NOT_READY_REASON,
      )

    # The global block threshold is still authoritative. It is a bounded
    # policy lookup performed by the caller, not a quota-usage scan, so it
    # must be applied to the compact Etcd decision as well.
    if not 1 <= int(block_percent) <= 100:
      raise CustomException(ErrorDesc.SYNC_FAILED, "全局配额阻断规则无效")
    admission_limit = max(int(quota_bytes * int(block_percent) / 100), 1)

    reserved_bytes = _admission_reservation_bytes(admission)
    reservation_count = _admission_reservation_count(admission)
    if reservation_count >= max(
      int(settings.APPLICATION_QUOTA_MAX_ACTIVE_RESERVATIONS),
      1,
    ):
      # Compact init never lists sessions on the hot path. If the counter is
      # already at the cap, reclaim a bounded batch of expired compact sessions
      # once under a per-app singleflight lock so leaked reservations do not
      # block callers or stampede Etcd/MinIO.
      if not reclaimed:
        reclaimed = True
        async with _cleanup_app_lock(app_name):
          latest_admission, _ = await _read_admission_state(app_name, client)
          if (
            latest_admission is not None
            and _admission_reservation_count(latest_admission)
            < max(int(settings.APPLICATION_QUOTA_MAX_ACTIVE_RESERVATIONS), 1)
          ):
            continue
          cleaned = await _cleanup_expired_compact_sessions_locked(
            app_name,
            client,
            max_reclaim=25,
            cleanup_finalized_orphans=False,
          )
        if cleaned:
          continue
      raise CustomException(
        ErrorDesc.STATUS_ERR,
        "当前 APP 的活动上传任务过多，请稍后重试",
      )
    usage_bytes = max(int(admission.get("active_usage_bytes") or 0), 0)
    if usage_bytes + reserved_bytes + declared_size_bytes > admission_limit:
      raise CustomException(
        ErrorDesc.APP_STORAGE_QUOTA_EXCEEDED,
        _QUOTA_EXCEEDED_REASON,
      )

    created = {
      "version": _STATE_VERSION,
      "quota_generation": _COMPACT_QUOTA_GENERATION,
      "app_name": app_name,
      "api_key_id": api_key_id,
      "object_key": object_key,
      "upload_id": "",
      "source_server": source_server,
      "declared_size_bytes": int(declared_size_bytes),
      "content_type": content_type or "application/octet-stream",
      "status": "initializing",
      "parts": {},
      "quota_finalized": False,
      "created_at": now.isoformat(),
      "expires_at": expires_at.isoformat(),
    }
    updated_admission = dict(admission)
    updated_admission["compact_reserved_bytes"] = (
      max(int(updated_admission.get("compact_reserved_bytes") or 0), 0)
      + declared_size_bytes
    )
    updated_admission["compact_reservation_count"] = (
      max(int(updated_admission.get("compact_reservation_count") or 0), 0)
      + 1
    )
    updated_admission["reserved_bytes"] = reserved_bytes + declared_size_bytes
    updated_admission["reservation_count"] = reservation_count + 1
    updated_admission = _normalize_admission_state(updated_admission)

    if await _cas_put_many(
      client,
      [
        (admission_key, updated_admission, admission_revision, None),
        (session_key, created, None, None),
      ],
    ):
      return UploadReservation(
        **{
          **_reservation_from_dict(app_name, created).__dict__,
          "admission_usage_bytes": usage_bytes,
        }
      )

    # A failed compare normally means another region admitted an upload. A
    # UUID collision is extraordinarily unlikely, but report it accurately if
    # it did occur rather than spinning through every retry.
    existing, existing_revision = await _read_dict_with_rev(session_key, client)
    if existing_revision is not None and isinstance(existing, dict):
      raise CustomException(ErrorDesc.RES_ALREADY_EXISTS, "上传预留已存在")
    await asyncio.sleep(0.02 * (attempt + 1) + random.random() * 0.04)
  raise CustomException(
    ErrorDesc.RATE_LIMITED,
    "上传预留竞争过多，请稍后重试",
  )


def _fallback_reserved_bytes(app_name: str) -> tuple[int, int]:
  reserved = 0
  count = 0
  for session in _FALLBACK_SESSIONS.values():
    if str(session.get("app_name") or "") != app_name:
      continue
    if bool(session.get("quota_finalized")):
      continue
    if str(session.get("status") or "") in {"cancelled", "aborted", "completed"}:
      continue
    reserved += max(int(session.get("declared_size_bytes") or 0), 0)
    count += 1
  return reserved, count


async def _application_quota_fields(app_name: str) -> tuple[int, int]:
  from src.modules.public import crud as public_crud

  try:
    application = await public_crud.read_application_by_name(app_name)
  except CustomException:
    raise
  except Exception as error:
    raise CustomException(
      ErrorDesc.SYNC_FAILED,
      _QUOTA_AGGREGATE_NOT_READY_REASON,
    ) from error
  if application is None:
    raise CustomException(
      ErrorDesc.SYNC_FAILED,
      _QUOTA_AGGREGATE_NOT_READY_REASON,
    )
  quota_bytes = max(int(getattr(application, "quota_bytes", 0) or 0), 0)
  usage_bytes = max(int(getattr(application, "quota_usage_bytes", 0) or 0), 0)
  if quota_bytes <= 0:
    raise CustomException(
      ErrorDesc.SYNC_FAILED,
      _QUOTA_AGGREGATE_NOT_READY_REASON,
    )
  return quota_bytes, usage_bytes


async def _bump_application_quota_usage(app_name: str, size_bytes: int) -> None:
  from beanie.exceptions import CollectionWasNotInitialized
  from src.modules.public import crud as public_crud

  try:
    application = await public_crud.read_application_by_name(app_name)
  except (CollectionWasNotInitialized, Exception) as error:
    logger.warning("降级完成上传后未能回写应用用量 app=%s: %s", app_name, error)
    return
  if application is None:
    return
  application.quota_usage_bytes = (
    max(int(getattr(application, "quota_usage_bytes", 0) or 0), 0)
    + max(int(size_bytes), 0)
  )
  application.quota_usage_updated_at = utc_now()
  await application.save()


async def _reserve_upload_from_application(
  *,
  app_name: str,
  api_key_id: str,
  object_key: str,
  source_server: str,
  declared_size_bytes: int,
  content_type: str,
  block_percent: int,
) -> UploadReservation:
  if not 1 <= int(block_percent) <= 100:
    raise CustomException(ErrorDesc.SYNC_FAILED, "全局配额阻断规则无效")
  quota_bytes, usage_bytes = await _application_quota_fields(app_name)
  admission_limit = max(int(quota_bytes * int(block_percent) / 100), 1)
  now = utc_now()
  expires_at = _new_expiry(now)
  session_key = _session_key(app_name, object_key)
  async with _fallback_session_lock():
    reserved_bytes, reservation_count = _fallback_reserved_bytes(app_name)
    if reservation_count >= max(
      int(settings.APPLICATION_QUOTA_MAX_ACTIVE_RESERVATIONS),
      1,
    ):
      raise CustomException(
        ErrorDesc.STATUS_ERR,
        "当前 APP 的活动上传任务过多，请稍后重试",
      )
    if usage_bytes + reserved_bytes + declared_size_bytes > admission_limit:
      raise CustomException(
        ErrorDesc.APP_STORAGE_QUOTA_EXCEEDED,
        _QUOTA_EXCEEDED_REASON,
      )
    if session_key in _FALLBACK_SESSIONS:
      raise CustomException(ErrorDesc.RES_ALREADY_EXISTS, "上传预留已存在")
    created = {
      "version": _STATE_VERSION,
      "quota_generation": _APPLICATION_FALLBACK_GENERATION,
      "app_name": app_name,
      "api_key_id": api_key_id,
      "object_key": object_key,
      "upload_id": "",
      "source_server": source_server,
      "declared_size_bytes": int(declared_size_bytes),
      "content_type": content_type or "application/octet-stream",
      "status": "initializing",
      "parts": {},
      "quota_finalized": False,
      "admission_usage_bytes": usage_bytes,
      "created_at": now.isoformat(),
      "expires_at": expires_at.isoformat(),
    }
    _FALLBACK_SESSIONS[session_key] = created
  from src.core import metrics as metrics_mod
  metrics_mod.incr("multipart_init_application_quota_fallback_total")
  logger.warning(
    "Etcd 准入不可用，已使用应用配额字段降级预留 app=%s usage=%s quota=%s size=%s",
    app_name,
    usage_bytes,
    quota_bytes,
    declared_size_bytes,
  )
  return UploadReservation(
    **{
      **_reservation_from_dict(app_name, created).__dict__,
      "admission_usage_bytes": usage_bytes,
    }
  )


async def reserve_upload(
  *,
  app_name: str,
  api_key_id: str,
  object_key: str,
  source_server: str,
  declared_size_bytes: int,
  content_type: str = "application/octet-stream",
  quota_loader: Callable[[Any], Awaitable[int]] | None = None,
  usage_loader: Callable[[], Awaitable[int]] | None = None,
  block_percent: int = 100,
  use_compact_admission: bool = False,
  client: Any = None,
) -> UploadReservation:
  if declared_size_bytes <= 0:
    raise CustomException(ErrorDesc.INVALID_PARAMS, "size_bytes 必须大于 0")
  if not api_key_id:
    raise CustomException(ErrorDesc.API_KEY_INVALID, "API-KEY 缺少稳定标识")
  if use_compact_admission:
    own_client = client is None
    if own_client:
      try:
        client = await _await_etcd(etcd_op.get_etcd_client())
      except EtcdAdmissionUnavailable:
        logger.warning("Etcd 客户端获取超时，上传准入将使用应用配额字段")
        return await _reserve_upload_from_application(
          app_name=app_name,
          api_key_id=api_key_id,
          object_key=object_key,
          source_server=source_server,
          declared_size_bytes=declared_size_bytes,
          content_type=content_type,
          block_percent=block_percent,
        )
    try:
      return await _reserve_upload_compact(
        app_name=app_name,
        api_key_id=api_key_id,
        object_key=object_key,
        source_server=source_server,
        declared_size_bytes=declared_size_bytes,
        content_type=content_type,
        quota_loader=quota_loader,
        usage_loader=usage_loader,
        block_percent=block_percent,
        client=client,
      )
    except (EtcdAdmissionUnavailable, CustomException, TimeoutError, *_etcd_error_types()) as error:
      if isinstance(error, CustomException) and not _should_use_application_quota_fallback(error):
        raise
      if not _should_use_application_quota_fallback(error):
        raise
      logger.warning(
        "Etcd 紧凑准入不可用，回退到应用配额字段预留 app=%s error=%s",
        app_name,
        type(error).__name__,
      )
      return await _reserve_upload_from_application(
        app_name=app_name,
        api_key_id=api_key_id,
        object_key=object_key,
        source_server=source_server,
        declared_size_bytes=declared_size_bytes,
        content_type=content_type,
        block_percent=block_percent,
      )
    finally:
      if own_client:
        await client.close()

  if quota_loader is None:
    raise CustomException(
      ErrorDesc.SYNC_FAILED,
      "应用配额读取器未配置",
    )
  now = utc_now()
  expires_at = _new_expiry(now)
  reservation_id = object_key

  async with application_quota_lock(app_name) as client:
    state, _ = await _reconcile_state_locked(
      app_name,
      client,
      usage_loader=usage_loader,
    )
    # Read the authoritative quota while holding the same global APP lock as
    # quota updates. A remote node's Mongo watch may still lag behind Etcd.
    quota_bytes = max(int(await quota_loader(client)), 1)
    created: dict[str, Any] = {}

    def mutator(raw: dict) -> dict:
      current = _normalize_state(raw)
      reservations = current["reservations"]
      if reservation_id in reservations:
        raise CustomException(ErrorDesc.RES_ALREADY_EXISTS, "上传预留已存在")
      max_active = max(
        int(settings.APPLICATION_QUOTA_MAX_ACTIVE_RESERVATIONS),
        1,
      )
      if len(reservations) >= max_active:
        raise CustomException(
          ErrorDesc.STATUS_ERR,
          "当前 APP 的活动上传任务过多，请稍后重试",
        )
      active_reserved = sum(
        max(int(item.get("declared_size_bytes") or 0), 0)
        for item in reservations.values()
        if isinstance(item, dict) and _reservation_counts_toward_quota(item, now)
      )
      observed = max(int(current.get("observed_usage_bytes") or 0), 0)
      active_usage = max(int(current.get("active_usage_bytes") or 0), 0)
      usage_for_quota = active_usage if current["logical_usage_initialized"] else observed
      if usage_for_quota + active_reserved + declared_size_bytes > quota_bytes:
        raise CustomException(
          ErrorDesc.APP_STORAGE_QUOTA_EXCEEDED,
          _QUOTA_EXCEEDED_REASON,
        )
      created.update({
        "api_key_id": api_key_id,
        "object_key": object_key,
        "upload_id": "",
        "source_server": source_server,
        "declared_size_bytes": int(declared_size_bytes),
        "content_type": content_type or "application/octet-stream",
        "status": "initializing",
        "created_at": now.isoformat(),
        "expires_at": expires_at.isoformat(),
      })
      reservations[reservation_id] = dict(created)
      return current

    await etcd_op.merge_update_etcd_key(
      _state_key(app_name),
      mutator,
      client=client,
    )
  return _reservation_from_dict(app_name, created)


async def activate_reservation(
  reservation: UploadReservation,
  upload_id: str,
  *,
  client: Any = None,
) -> UploadReservation:
  now = utc_now()
  expires_at = _new_expiry(now)
  app_name = reservation.app_name
  if reservation.quota_generation == _APPLICATION_FALLBACK_GENERATION:
    key = _session_key(app_name, reservation.object_key)
    async with _fallback_session_lock():
      session = _FALLBACK_SESSIONS.get(key)
      if not isinstance(session, dict):
        raise CustomException(ErrorDesc.STATUS_ERR, "上传预留不存在或已过期")
      if (
        str(session.get("api_key_id") or "") != reservation.api_key_id
        or str(session.get("object_key") or "") != reservation.object_key
      ):
        raise CustomException(ErrorDesc.STATUS_ERR, "上传预留不存在或已过期")
      status = str(session.get("status") or "")
      current_upload_id = str(session.get("upload_id") or "")
      if status == "active" and current_upload_id == upload_id:
        return UploadReservation(
          **{
            **reservation.__dict__,
            "upload_id": upload_id,
            "expires_at": _parse_datetime(session.get("expires_at")) or expires_at,
            "status": "active",
          }
        )
      if status != "initializing" or current_upload_id:
        raise CustomException(ErrorDesc.STATUS_ERR, "上传预留当前状态不允许激活")
      session["upload_id"] = upload_id
      session["status"] = "active"
      session["expires_at"] = expires_at.isoformat()
    return UploadReservation(
      **{
        **reservation.__dict__,
        "upload_id": upload_id,
        "expires_at": expires_at,
        "status": "active",
      }
    )
  if reservation.quota_generation == _COMPACT_QUOTA_GENERATION:
    own_client = client is None
    try:
      with _etcd_timeout_scope(_etcd_operation_timeout_seconds()):
        if own_client:
          client = await _await_etcd(etcd_op.get_etcd_client())
        key = _session_key(app_name, reservation.object_key)
        for attempt in range(etcd_op.CAS_MAX_RETRIES):
          session, revision = await _read_dict_with_rev(key, client)
          if revision is None or not isinstance(session, dict):
            raise CustomException(ErrorDesc.STATUS_ERR, "上传预留不存在或已过期")
          if (
            str(session.get("app_name") or "") != app_name
            or str(session.get("api_key_id") or "") != reservation.api_key_id
            or str(session.get("object_key") or "") != reservation.object_key
            or int(session.get("quota_generation") or 1) != _COMPACT_QUOTA_GENERATION
          ):
            raise CustomException(ErrorDesc.STATUS_ERR, "上传预留不存在或已过期")
          status = str(session.get("status") or "")
          current_upload_id = str(session.get("upload_id") or "")
          if status == "active" and current_upload_id == upload_id:
            return UploadReservation(
              **{
                **reservation.__dict__,
                "upload_id": upload_id,
                "expires_at": _parse_datetime(session.get("expires_at")) or expires_at,
                "status": "active",
              }
            )
          if status != "initializing" or current_upload_id:
            raise CustomException(ErrorDesc.STATUS_ERR, "上传预留当前状态不允许激活")
          updated = dict(session)
          updated.update({
            "upload_id": upload_id,
            "status": "active",
            "expires_at": expires_at.isoformat(),
          })
          if await _cas_put_many(client, [(key, updated, revision, None)]):
            return UploadReservation(
              **{
                **reservation.__dict__,
                "upload_id": upload_id,
                "expires_at": expires_at,
                "status": "active",
              }
            )
          await asyncio.sleep(0.05 * (attempt + 1))
        raise RuntimeError("无法激活上传配额预留")
    except CustomException:
      raise
    except (EtcdAdmissionUnavailable, TimeoutError, RuntimeError, *_etcd_error_types()) as error:
      raise _session_etcd_error(error, "跨节点上传会话激活失败，请稍后重试") from error
    finally:
      if own_client and client is not None:
        await client.close()

  session = {
    "version": _STATE_VERSION,
    "app_name": app_name,
    "api_key_id": reservation.api_key_id,
    "object_key": reservation.object_key,
    "upload_id": upload_id,
    "source_server": reservation.source_server,
    "declared_size_bytes": reservation.declared_size_bytes,
    "content_type": reservation.content_type,
    "status": "active",
    "parts": {},
    "created_at": now.isoformat(),
    "expires_at": expires_at.isoformat(),
  }
  async with application_quota_lock(app_name) as client:
    try:
      await _merge_quota_session(
        _session_key(app_name, reservation.object_key),
        lambda current: session if not current else current,
        client=client,
      )

      def mutator(raw: dict) -> dict:
        state = _normalize_state(raw)
        stored = state["reservations"].get(reservation.object_key)
        if not isinstance(stored, dict):
          raise CustomException(ErrorDesc.STATUS_ERR, "上传预留不存在或已过期")
        _validate_identity(
          {**stored, "upload_id": upload_id},
          api_key_id=reservation.api_key_id,
          object_key=reservation.object_key,
          upload_id=upload_id,
        )
        stored.update({
          "upload_id": upload_id,
          "status": "active",
          "expires_at": expires_at.isoformat(),
        })
        return state

      await _await_etcd(
        etcd_op.merge_update_etcd_key(
          _state_key(app_name),
          mutator,
          client=client,
        ),
        timeout=_etcd_operation_timeout_seconds(),
      )
    except (EtcdAdmissionUnavailable, TimeoutError, RuntimeError, *_etcd_error_types()) as error:
      try:
        await _delete_key(_session_key(app_name, reservation.object_key), client)
      except Exception:
        pass
      raise _session_etcd_error(error, "跨节点上传会话激活失败，请稍后重试") from error
    except Exception:
      try:
        await _delete_key(_session_key(app_name, reservation.object_key), client)
      except Exception:
        pass
      raise
  return UploadReservation(
    **{
      **reservation.__dict__,
      "upload_id": upload_id,
      "expires_at": expires_at,
      "status": "active",
    }
  )


async def cancel_reservation(
  reservation: UploadReservation,
  *,
  client: Any = None,
) -> None:
  if reservation.quota_generation == _APPLICATION_FALLBACK_GENERATION:
    async with _fallback_session_lock():
      _FALLBACK_SESSIONS.pop(
        _session_key(reservation.app_name, reservation.object_key),
        None,
      )
    return
  if reservation.quota_generation == _COMPACT_QUOTA_GENERATION:
    own_client = client is None
    try:
      with _etcd_timeout_scope(_etcd_operation_timeout_seconds()):
        if own_client:
          client = await _await_etcd(etcd_op.get_etcd_client())
        state_key = _admission_state_key(reservation.app_name)
        session_key = _session_key(reservation.app_name, reservation.object_key)
        for attempt in range(etcd_op.CAS_MAX_RETRIES):
          admission, admission_revision = await _read_admission_state(
            reservation.app_name,
            client,
          )
          session, session_revision = await _read_dict_with_rev(session_key, client)
          if admission is None or admission_revision is None:
            return
          if session_revision is None or not isinstance(session, dict):
            return
          if (
            str(session.get("api_key_id") or "") != reservation.api_key_id
            or str(session.get("object_key") or "") != reservation.object_key
            or int(session.get("quota_generation") or 1) != _COMPACT_QUOTA_GENERATION
          ):
            return
          if bool(session.get("quota_finalized")):
            return
          updated_admission = dict(admission)
          updated_admission["compact_reserved_bytes"] = max(
            int(updated_admission.get("compact_reserved_bytes") or 0)
            - reservation.declared_size_bytes,
            0,
          )
          updated_admission["compact_reservation_count"] = max(
            int(updated_admission.get("compact_reservation_count") or 0) - 1,
            0,
          )
          updated_admission["reserved_bytes"] = max(
            int(updated_admission.get("legacy_reserved_bytes") or 0)
            + int(updated_admission["compact_reserved_bytes"]),
            0,
          )
          updated_admission["reservation_count"] = max(
            int(updated_admission.get("legacy_reservation_count") or 0)
            + int(updated_admission["compact_reservation_count"]),
            0,
          )
          terminal = dict(session)
          terminal.update({
            "status": "cancelled",
            "quota_finalized": True,
            "expires_at": _terminal_expiry().isoformat(),
          })
          lease = await _new_session_lease(client, ttl_seconds=_terminal_ttl_seconds())
          if await _cas_put_many(
            client,
            [
              (state_key, updated_admission, admission_revision, None),
              (session_key, terminal, session_revision, lease),
            ],
          ):
            return
          await asyncio.sleep(0.05 * (attempt + 1))
        raise RuntimeError("无法释放上传配额预留")
    except CustomException:
      raise
    except (EtcdAdmissionUnavailable, TimeoutError, RuntimeError, *_etcd_error_types()) as error:
      raise _session_etcd_error(error, "跨节点上传配额释放失败，请稍后重试") from error
    finally:
      if own_client and client is not None:
        await client.close()

  async with application_quota_lock(reservation.app_name) as client:
    def mutator(raw: dict) -> dict:
      state = _normalize_state(raw)
      stored = state["reservations"].get(reservation.object_key)
      if isinstance(stored, dict) and stored.get("api_key_id") == reservation.api_key_id:
        state["reservations"].pop(reservation.object_key, None)
      return state

    await etcd_op.merge_update_etcd_key(
      _state_key(reservation.app_name),
      mutator,
      client=client,
    )
    await _delete_key(
      _session_key(reservation.app_name, reservation.object_key),
      client,
    )


def _validate_session(
  raw: dict,
  *,
  app_name: str,
  api_key_id: str,
  object_key: str,
  upload_id: str,
  allowed_statuses: set[str],
) -> dict:
  if not raw or raw.get("app_name") != app_name:
    raise CustomException(ErrorDesc.INVALID_PARAMS, "上传会话不存在或已过期")
  _validate_identity(
    raw,
    api_key_id=api_key_id,
    object_key=object_key,
    upload_id=upload_id,
  )
  if _reservation_expired(raw, utc_now()):
    raise CustomException(ErrorDesc.STATUS_ERR, "上传会话已过期")
  if str(raw.get("status") or "") not in allowed_statuses:
    raise CustomException(ErrorDesc.STATUS_ERR, "上传会话当前状态不允许此操作")
  parts = raw.get("parts")
  raw["parts"] = parts if isinstance(parts, dict) else {}
  return raw


async def get_upload_session(
  client: Any,
  *,
  app_name: str,
  api_key_id: str,
  object_key: str,
  upload_id: str,
) -> UploadReservation:
  """Read an active upload session after validating its full ownership."""
  session = _validate_session(
    dict(await _read_session_dict(_session_key(app_name, object_key), client)),
    app_name=app_name,
    api_key_id=api_key_id,
    object_key=object_key,
    upload_id=upload_id,
    allowed_statuses={"active"},
  )
  return _reservation_from_dict(app_name, session)


async def _touch_state_reservation(
  client: Any,
  reservation: UploadReservation,
  expires_at: datetime,
) -> None:
  if reservation.quota_generation == _APPLICATION_FALLBACK_GENERATION:
    key = _session_key(reservation.app_name, reservation.object_key)
    async with _fallback_session_lock():
      session = _FALLBACK_SESSIONS.get(key)
      if not isinstance(session, dict):
        raise CustomException(ErrorDesc.STATUS_ERR, "上传预留不存在或已过期")
      _validate_identity(
        session,
        api_key_id=reservation.api_key_id,
        object_key=reservation.object_key,
        upload_id=reservation.upload_id,
      )
      session["expires_at"] = expires_at.isoformat()
    return
  if reservation.quota_generation == _COMPACT_QUOTA_GENERATION:
    key = _session_key(reservation.app_name, reservation.object_key)
    try:
      with _etcd_timeout_scope(_etcd_operation_timeout_seconds()):
        for attempt in range(etcd_op.CAS_MAX_RETRIES):
          session, revision = await _read_dict_with_rev(key, client)
          if revision is None or not isinstance(session, dict):
            raise CustomException(ErrorDesc.STATUS_ERR, "上传预留不存在或已过期")
          _validate_identity(
            session,
            api_key_id=reservation.api_key_id,
            object_key=reservation.object_key,
            upload_id=reservation.upload_id,
          )
          if str(session.get("status") or "") == "cleanup_pending":
            raise CustomException(
              ErrorDesc.STATUS_ERR,
              "上传预留已进入过期清理，不能继续上传",
            )
          session["expires_at"] = expires_at.isoformat()
          if await _cas_put_many(client, [(key, session, revision, None)]):
            return
          await asyncio.sleep(0.05 * (attempt + 1))
      raise RuntimeError("无法续期上传会话")
    except CustomException:
      raise
    except (EtcdAdmissionUnavailable, TimeoutError, RuntimeError, *_etcd_error_types()) as error:
      raise _session_etcd_error(error, "跨节点上传会话续期失败，请稍后重试") from error

  def mutator(raw: dict) -> dict:
    state = _normalize_state(raw)
    stored = state["reservations"].get(reservation.object_key)
    if not isinstance(stored, dict):
      raise CustomException(ErrorDesc.STATUS_ERR, "上传预留不存在或已过期")
    _validate_identity(
      stored,
      api_key_id=reservation.api_key_id,
      object_key=reservation.object_key,
      upload_id=reservation.upload_id,
    )
    if str(stored.get("status") or "") == "cleanup_pending":
      raise CustomException(
        ErrorDesc.STATUS_ERR,
        "上传预留已进入过期清理，不能继续上传",
      )
    stored["expires_at"] = expires_at.isoformat()
    return state

  try:
    await _await_etcd(
      etcd_op.merge_update_etcd_key(
        _state_key(reservation.app_name),
        mutator,
        client=client,
      ),
      timeout=_etcd_operation_timeout_seconds(),
    )
  except CustomException:
    raise
  except (EtcdAdmissionUnavailable, TimeoutError, RuntimeError, *_etcd_error_types()) as error:
    raise _session_etcd_error(error, "跨节点上传会话续期失败，请稍后重试") from error


async def prepare_part(
  client: Any,
  *,
  app_name: str,
  api_key_id: str,
  object_key: str,
  upload_id: str,
  part_number: int,
  size_bytes: int,
) -> PreparedPart:
  operation_id = secrets.token_urlsafe(18)
  expires_at = _new_expiry()
  previous: dict[str, Any] | None = None
  stored_session: dict[str, Any] = {}

  def mutator(raw: dict) -> dict:
    nonlocal previous
    session = _validate_session(
      dict(raw),
      app_name=app_name,
      api_key_id=api_key_id,
      object_key=object_key,
      upload_id=upload_id,
      allowed_statuses={"active"},
    )
    key = str(part_number)
    existing = session["parts"].get(key)
    previous = dict(existing) if isinstance(existing, dict) else None
    total = sum(
      max(int(item.get("size_bytes") or 0), 0)
      for number, item in session["parts"].items()
      if number != key and isinstance(item, dict)
    ) + size_bytes
    declared = max(int(session.get("declared_size_bytes") or 0), 0)
    if total > declared:
      raise CustomException(
        ErrorDesc.INVALID_PARAMS,
        "上传分片累计大小超过初始化声明的 size_bytes",
      )
    session["parts"][key] = {
      "size_bytes": int(size_bytes),
      "etag": "",
      "status": "uploading",
      "operation_id": operation_id,
    }
    session["expires_at"] = expires_at.isoformat()
    stored_session.clear()
    stored_session.update(session)
    return session

  await _merge_quota_session(
    _session_key(app_name, object_key),
    mutator,
    client=client,
  )
  reservation = _reservation_from_dict(app_name, stored_session)
  await _touch_state_reservation(client, reservation, expires_at)
  return PreparedPart(reservation, operation_id, previous)


async def commit_part(
  client: Any,
  prepared: PreparedPart,
  part_number: int,
  etag: str,
) -> None:
  reservation = prepared.reservation
  expires_at = _new_expiry()

  def mutator(raw: dict) -> dict:
    session = _validate_session(
      dict(raw),
      app_name=reservation.app_name,
      api_key_id=reservation.api_key_id,
      object_key=reservation.object_key,
      upload_id=reservation.upload_id,
      allowed_statuses={"active"},
    )
    part = session["parts"].get(str(part_number))
    if not isinstance(part, dict) or part.get("operation_id") != prepared.operation_id:
      raise CustomException(ErrorDesc.STATUS_ERR, "上传分片状态已变化，请重试")
    part.update({"etag": etag, "status": "uploaded"})
    session["expires_at"] = expires_at.isoformat()
    return session

  await _merge_quota_session(
    _session_key(reservation.app_name, reservation.object_key),
    mutator,
    client=client,
  )
  await _touch_state_reservation(client, reservation, expires_at)


async def rollback_part(
  client: Any,
  prepared: PreparedPart,
  part_number: int,
) -> None:
  reservation = prepared.reservation
  try:
    with _etcd_timeout_scope(_etcd_operation_timeout_seconds()):
      current = await _read_dict(
        _session_key(reservation.app_name, reservation.object_key),
        client,
      )
  except (EtcdAdmissionUnavailable, TimeoutError, *_etcd_error_types()):
    return
  if not current:
    return

  def mutator(raw: dict) -> dict:
    session = _validate_session(
      dict(raw),
      app_name=reservation.app_name,
      api_key_id=reservation.api_key_id,
      object_key=reservation.object_key,
      upload_id=reservation.upload_id,
      allowed_statuses={"active"},
    )
    key = str(part_number)
    part = session["parts"].get(key)
    if isinstance(part, dict) and part.get("operation_id") == prepared.operation_id:
      if prepared.previous is None:
        session["parts"].pop(key, None)
      else:
        session["parts"][key] = dict(prepared.previous)
    return session

  try:
    await _merge_quota_session(
      _session_key(reservation.app_name, reservation.object_key),
      mutator,
      client=client,
    )
  except CustomException:
    return


async def prepare_completion(
  client: Any,
  *,
  app_name: str,
  api_key_id: str,
  object_key: str,
  upload_id: str,
  parts: list[tuple[int, str]],
) -> PreparedCompletion:
  submitted = {str(number): etag.strip('"') for number, etag in parts}
  if len(submitted) != len(parts):
    raise CustomException(ErrorDesc.INVALID_PARAMS, "完成上传的分片编号不能重复")
  expires_at = _new_expiry()
  prepared: dict[str, Any] = {}
  completed_result: dict[str, Any] | None = None
  recovering = False
  current = await _read_session_dict(_session_key(app_name, object_key), client)
  validated = _validate_session(
    dict(current),
    app_name=app_name,
    api_key_id=api_key_id,
    object_key=object_key,
    upload_id=upload_id,
    allowed_statuses={"active", "completing", "completed"},
  )
  already_completed = validated["status"] == "completed"
  terminal_lease = (
    await _new_session_lease(client, ttl_seconds=_terminal_ttl_seconds())
    if already_completed
    else None
  )

  def validate_parts(session: dict) -> None:
    if any(
      not isinstance(item, dict) or item.get("status") != "uploaded"
      for item in session["parts"].values()
    ):
      raise CustomException(ErrorDesc.STATUS_ERR, "仍有分片正在上传，请稍后重试")
    stored_etags = {
      number: str(item.get("etag") or "").strip('"')
      for number, item in session["parts"].items()
      if isinstance(item, dict)
    }
    if stored_etags != submitted:
      raise CustomException(ErrorDesc.INVALID_PARAMS, "完成上传的分片与已上传记录不一致")
    total = sum(
      max(int(item.get("size_bytes") or 0), 0)
      for item in session["parts"].values()
      if isinstance(item, dict)
    )
    if total != int(session.get("declared_size_bytes") or 0):
      raise CustomException(
        ErrorDesc.INVALID_PARAMS,
        "上传分片总大小与初始化声明的 size_bytes 不一致",
      )

  if not already_completed:
    validate_parts(validated)
    # Renew the authoritative APP reservation before making the session
    # eligible for a MinIO complete side effect.
    await _touch_state_reservation(
      client,
      _reservation_from_dict(app_name, validated),
      expires_at,
    )

  def mutator(raw: dict) -> dict:
    nonlocal completed_result, recovering
    session = _validate_session(
      dict(raw),
      app_name=app_name,
      api_key_id=api_key_id,
      object_key=object_key,
      upload_id=upload_id,
      allowed_statuses={"active", "completing", "completed"},
    )
    if session["status"] == "completed":
      session["expires_at"] = _terminal_expiry().isoformat()
      completed_result = dict(session.get("result") or {})
      prepared.clear()
      prepared.update(session)
      return session
    recovering = session["status"] == "completing"
    validate_parts(session)
    session["status"] = "completing"
    session["expires_at"] = expires_at.isoformat()
    prepared.clear()
    prepared.update(session)
    return session

  await _merge_quota_session(
    _session_key(app_name, object_key),
    mutator,
    client=client,
    lease=terminal_lease,
  )
  return PreparedCompletion(
    reservation=_reservation_from_dict(app_name, prepared),
    already_completed=completed_result is not None,
    recovering=recovering,
    result=completed_result,
  )


async def restore_active_session(client: Any, reservation: UploadReservation) -> None:
  def mutator(raw: dict) -> dict:
    session = dict(raw)
    if session and session.get("status") == "completing":
      session["status"] = "active"
    return session

  await _merge_quota_session(
    _session_key(reservation.app_name, reservation.object_key),
    mutator,
    client=client,
  )


async def record_completed_session(
  client: Any,
  reservation: UploadReservation,
  result: dict[str, Any],
) -> None:
  lease = await _new_session_lease(client, ttl_seconds=_terminal_ttl_seconds())

  def mutator(raw: dict) -> dict:
    session = _validate_session(
      dict(raw),
      app_name=reservation.app_name,
      api_key_id=reservation.api_key_id,
      object_key=reservation.object_key,
      upload_id=reservation.upload_id,
      allowed_statuses={"completing", "completed"},
    )
    session["status"] = "completed"
    session["result"] = dict(result)
    session["expires_at"] = _terminal_expiry().isoformat()
    return session

  await _merge_quota_session(
    _session_key(reservation.app_name, reservation.object_key),
    mutator,
    client=client,
    lease=lease,
  )


async def _finalize_compact_reservation(
  client: Any,
  reservation: UploadReservation,
  *,
  completed: bool,
) -> None:
  """Release a compact reservation and account committed bytes exactly once."""
  state_key = _admission_state_key(reservation.app_name)
  session_key = _session_key(reservation.app_name, reservation.object_key)
  now = utc_now()
  try:
    with _etcd_timeout_scope(_etcd_operation_timeout_seconds()):
      for attempt in range(etcd_op.CAS_MAX_RETRIES):
        admission, admission_revision = await _read_admission_state(
          reservation.app_name,
          client,
        )
        session, session_revision = await _read_dict_with_rev(session_key, client)
        if admission is None or admission_revision is None:
          raise CustomException(ErrorDesc.SYNC_FAILED, _QUOTA_AGGREGATE_NOT_READY_REASON)
        if session_revision is None or not isinstance(session, dict):
          raise CustomException(ErrorDesc.STATUS_ERR, "上传会话不存在或已过期")
        _validate_identity(
          session,
          api_key_id=reservation.api_key_id,
          object_key=reservation.object_key,
          upload_id=reservation.upload_id,
        )
        if int(session.get("quota_generation") or 1) != _COMPACT_QUOTA_GENERATION:
          raise CustomException(ErrorDesc.STATUS_ERR, "上传会话不存在或已过期")
        if bool(session.get("quota_finalized")):
          return

        updated_admission = dict(admission)
        updated_admission["compact_reserved_bytes"] = max(
          int(updated_admission.get("compact_reserved_bytes") or 0)
          - reservation.declared_size_bytes,
          0,
        )
        updated_admission["compact_reservation_count"] = max(
          int(updated_admission.get("compact_reservation_count") or 0) - 1,
          0,
        )
        updated_admission["reserved_bytes"] = (
          int(updated_admission.get("legacy_reserved_bytes") or 0)
          + int(updated_admission["compact_reserved_bytes"])
        )
        updated_admission["reservation_count"] = (
          int(updated_admission.get("legacy_reservation_count") or 0)
          + int(updated_admission["compact_reservation_count"])
        )
        if completed:
          updated_admission["observed_usage_bytes"] = (
            max(int(updated_admission.get("observed_usage_bytes") or 0), 0)
            + reservation.declared_size_bytes
          )
          updated_admission["active_usage_bytes"] = (
            max(int(updated_admission.get("active_usage_bytes") or 0), 0)
            + reservation.declared_size_bytes
          )
          updated_admission["logical_usage_initialized"] = True
          updated_admission["observed_usage_updated_at"] = now.isoformat()
        terminal = dict(session)
        if not completed:
          terminal["status"] = "aborted"
        terminal["quota_finalized"] = True
        terminal["expires_at"] = _terminal_expiry(now).isoformat()
        lease = await _new_session_lease(client, ttl_seconds=_terminal_ttl_seconds())
        if await _cas_put_many(
          client,
          [
            (state_key, _normalize_admission_state(updated_admission), admission_revision, None),
            (session_key, terminal, session_revision, lease),
          ],
        ):
          return
        await asyncio.sleep(0.05 * (attempt + 1))
    raise RuntimeError("无法完成上传配额状态提交")
  except CustomException:
    raise
  except (EtcdAdmissionUnavailable, TimeoutError, RuntimeError, *_etcd_error_types()) as error:
    raise _session_etcd_error(error, "跨节点上传配额状态提交失败，请稍后重试") from error


async def finalize_completed_session(
  client: Any,
  reservation: UploadReservation,
) -> None:
  if reservation.quota_generation == _APPLICATION_FALLBACK_GENERATION:
    await _finalize_application_fallback(reservation, completed=True)
    return
  if reservation.quota_generation == _COMPACT_QUOTA_GENERATION:
    await _finalize_compact_reservation(client, reservation, completed=True)
    return

  now = utc_now()

  def mutator(raw: dict) -> dict:
    state = _normalize_state(raw)
    stored = state["reservations"].get(reservation.object_key)
    if not isinstance(stored, dict):
      return state
    _validate_identity(
      stored,
      api_key_id=reservation.api_key_id,
      object_key=reservation.object_key,
      upload_id=reservation.upload_id,
    )
    state["observed_usage_bytes"] = (
      max(int(state.get("observed_usage_bytes") or 0), 0)
      + reservation.declared_size_bytes
    )
    state["active_usage_bytes"] = (
      max(int(state.get("active_usage_bytes") or 0), 0)
      + reservation.declared_size_bytes
    )
    state["logical_usage_initialized"] = True
    state["observed_usage_updated_at"] = now.isoformat()
    state["reservations"].pop(reservation.object_key, None)
    return state

  await etcd_op.merge_update_etcd_key(
    _state_key(reservation.app_name),
    mutator,
    client=client,
  )


async def mark_object_deleted(app_name: str, size_bytes: int) -> None:
  """Release logical quota without physically deleting the MinIO object."""
  size = max(int(size_bytes), 0)
  async with application_quota_lock(app_name) as client:
    await mark_object_deleted_locked(app_name, size, client)


async def mark_object_deleted_locked(app_name: str, size_bytes: int, client: Any) -> None:
  """Release logical quota while a caller already owns the App lock."""
  size = max(int(size_bytes), 0)

  def admission_mutator(state: dict) -> dict:
    active = max(int(state.get("active_usage_bytes") or 0), 0)
    if not state.get("logical_usage_initialized"):
      active = max(int(state.get("observed_usage_bytes") or 0), 0)
      state["logical_usage_initialized"] = True
    state["active_usage_bytes"] = max(active - size, 0)
    state["deleted_retained_bytes"] = (
      max(int(state.get("deleted_retained_bytes") or 0), 0) + size
    )
    return state

  await _update_admission_state_if_present(app_name, client, admission_mutator)

  def mutator(raw: dict) -> dict:
    state = _normalize_state(raw)
    active = max(int(state.get("active_usage_bytes") or 0), 0)
    if not state["logical_usage_initialized"]:
      active = max(int(state.get("observed_usage_bytes") or 0), 0)
      state["logical_usage_initialized"] = True
    state["active_usage_bytes"] = max(active - size, 0)
    state["deleted_retained_bytes"] = max(int(state.get("deleted_retained_bytes") or 0), 0) + size
    return state

  await etcd_op.merge_update_etcd_key(_state_key(app_name), mutator, client=client)


async def restore_deleted_object(app_name: str, size_bytes: int, quota_bytes: int) -> None:
  """Restore logical quota under the same lock as upload reservations."""
  size = max(int(size_bytes), 0)
  now = utc_now()
  async with application_quota_lock(app_name) as client:
    await restore_deleted_object_locked(app_name, size, quota_bytes, client, now=now)


async def restore_deleted_object_locked(
  app_name: str,
  size_bytes: int,
  quota_bytes: int,
  client: Any,
  *,
  now: datetime | None = None,
) -> None:
  """Reclaim logical quota while a caller already owns the App lock."""
  size = max(int(size_bytes), 0)
  now = now or utc_now()

  compact_state, _ = await _read_admission_state(app_name, client)
  if compact_state is not None:
    def admission_mutator(state: dict) -> dict:
      active = max(int(state.get("active_usage_bytes") or 0), 0)
      if not state.get("logical_usage_initialized"):
        active = max(int(state.get("observed_usage_bytes") or 0), 0)
        state["logical_usage_initialized"] = True
      if active + _admission_reservation_bytes(state) + size > max(int(quota_bytes), 1):
        raise CustomException(ErrorDesc.QUOTA_RESTORE_EXCEEDED)
      state["active_usage_bytes"] = active + size
      state["deleted_retained_bytes"] = max(
        int(state.get("deleted_retained_bytes") or 0) - size,
        0,
      )
      return state

    await _update_admission_state_if_present(app_name, client, admission_mutator)

  def mutator(raw: dict) -> dict:
    state = _normalize_state(raw)
    active = max(int(state.get("active_usage_bytes") or 0), 0)
    if not state["logical_usage_initialized"]:
      active = max(int(state.get("observed_usage_bytes") or 0), 0)
      state["logical_usage_initialized"] = True
    reserved = sum(
      max(int(entry.get("declared_size_bytes") or 0), 0)
      for entry in state["reservations"].values()
      if isinstance(entry, dict) and _reservation_counts_toward_quota(entry, now)
    )
    if active + reserved + size > max(int(quota_bytes), 1):
      raise CustomException(ErrorDesc.QUOTA_RESTORE_EXCEEDED)
    state["active_usage_bytes"] = active + size
    state["deleted_retained_bytes"] = max(int(state.get("deleted_retained_bytes") or 0) - size, 0)
    return state

  await etcd_op.merge_update_etcd_key(_state_key(app_name), mutator, client=client)
async def prepare_abort(
  client: Any,
  *,
  app_name: str,
  api_key_id: str,
  object_key: str,
  upload_id: str,
) -> PreparedAbort:
  expires_at = _new_expiry()
  prepared: dict[str, Any] = {}
  already_aborted = False
  recovering = False
  current = await _read_session_dict(_session_key(app_name, object_key), client)
  validated = _validate_session(
    dict(current),
    app_name=app_name,
    api_key_id=api_key_id,
    object_key=object_key,
    upload_id=upload_id,
    allowed_statuses={"active", "aborting", "aborted"},
  )
  initially_aborted = validated["status"] == "aborted"
  initially_recovering = validated["status"] == "aborting"
  if not initially_aborted and not initially_recovering and any(
    isinstance(part, dict) and part.get("status") == "uploading"
    for part in validated["parts"].values()
  ):
    raise CustomException(
      ErrorDesc.STATUS_ERR,
      "仍有分片正在上传，请稍后再中止上传",
    )
  terminal_lease = (
    await _new_session_lease(client, ttl_seconds=_terminal_ttl_seconds())
    if initially_aborted
    else None
  )
  if not initially_aborted:
    # Keep the APP-level reservation authoritative until abort reaches MinIO
    # and its terminal state is durably recorded.
    await _touch_state_reservation(
      client,
      _reservation_from_dict(app_name, validated),
      expires_at,
    )

  def mutator(raw: dict) -> dict:
    nonlocal already_aborted, recovering
    session = _validate_session(
      dict(raw),
      app_name=app_name,
      api_key_id=api_key_id,
      object_key=object_key,
      upload_id=upload_id,
      allowed_statuses={"active", "aborting", "aborted"},
    )
    already_aborted = session["status"] == "aborted"
    recovering = session["status"] == "aborting"
    session["expires_at"] = (
      _terminal_expiry() if already_aborted else expires_at
    ).isoformat()
    if already_aborted:
      prepared.clear()
      prepared.update(session)
      return session
    if not recovering and any(
      isinstance(part, dict) and part.get("status") == "uploading"
      for part in session["parts"].values()
    ):
      raise CustomException(
        ErrorDesc.STATUS_ERR,
        "仍有分片正在上传，请稍后再中止上传",
      )
    session["status"] = "aborting"
    prepared.clear()
    prepared.update(session)
    return session

  await _merge_quota_session(
    _session_key(app_name, object_key),
    mutator,
    client=client,
    lease=terminal_lease,
  )
  return PreparedAbort(
    reservation=_reservation_from_dict(app_name, prepared),
    already_aborted=already_aborted,
    recovering=recovering,
  )


async def restore_aborted_session(client: Any, reservation: UploadReservation) -> None:
  def mutator(raw: dict) -> dict:
    session = dict(raw)
    if session and session.get("status") == "aborting":
      session["status"] = "active"
    return session

  await _merge_quota_session(
    _session_key(reservation.app_name, reservation.object_key),
    mutator,
    client=client,
  )


async def record_aborted_session(client: Any, reservation: UploadReservation) -> None:
  lease = await _new_session_lease(client, ttl_seconds=_terminal_ttl_seconds())

  def mutator(raw: dict) -> dict:
    session = _validate_session(
      dict(raw),
      app_name=reservation.app_name,
      api_key_id=reservation.api_key_id,
      object_key=reservation.object_key,
      upload_id=reservation.upload_id,
      allowed_statuses={"active", "completing", "aborting", "aborted"},
    )
    session["status"] = "aborted"
    session["expires_at"] = _terminal_expiry().isoformat()
    return session

  await _merge_quota_session(
    _session_key(reservation.app_name, reservation.object_key),
    mutator,
    client=client,
    lease=lease,
  )


async def finalize_aborted_session(client: Any, reservation: UploadReservation) -> None:
  if reservation.quota_generation == _APPLICATION_FALLBACK_GENERATION:
    await _finalize_application_fallback(reservation, completed=False)
    return
  if reservation.quota_generation == _COMPACT_QUOTA_GENERATION:
    await _finalize_compact_reservation(client, reservation, completed=False)
    return

  def mutator(raw: dict) -> dict:
    state = _normalize_state(raw)
    stored = state["reservations"].get(reservation.object_key)
    if isinstance(stored, dict):
      _validate_identity(
        stored,
        api_key_id=reservation.api_key_id,
        object_key=reservation.object_key,
        upload_id=reservation.upload_id,
      )
      state["reservations"].pop(reservation.object_key, None)
    return state

  await etcd_op.merge_update_etcd_key(
    _state_key(reservation.app_name),
    mutator,
    client=client,
  )
@asynccontextmanager
async def quota_update_guard(
  app_name: str,
  observed_usage_bytes: int | None = None,
  *,
  usage_loader: Callable[[], Awaitable[int]] | None = None,
  skip_usage_refresh: bool = False,
  fallback_usage_bytes: int = 0,
) -> AsyncIterator[tuple[int, int]]:
  """Serialize quota changes with admission and include all active reservations."""
  async with application_quota_lock(app_name) as client:
    token = _ACTIVE_QUOTA_CLIENT.set(client)
    try:
      if observed_usage_bytes is None and not skip_usage_refresh:
        if usage_loader is None:
          raise CustomException(
            ErrorDesc.MINIO_ACCESS_FAILED,
            "存储用量尚未刷新，无法安全更新配额",
          )
        observed_usage_bytes = max(int(await usage_loader()), 0)
      state, _ = await _reconcile_state_locked(
        app_name,
        client,
        observed_usage=(
          max(int(observed_usage_bytes), 0)
          if observed_usage_bytes is not None else None
        ),
        skip_usage_refresh=skip_usage_refresh,
      )
      floor_usage = max(int(fallback_usage_bytes or 0), 0)
      compact_state, _ = await _read_admission_state(app_name, client)
      if compact_state is not None:
        # The compact counter includes both migrated legacy reservations and
        # v2 reservations. Use it for quota changes so an administrator cannot
        # lower the limit underneath a live v2 upload.
        compact_state = await _update_admission_state_if_present(
          app_name,
          client,
          lambda current: {
            **current,
            "observed_usage_bytes": max(
              int(current.get("observed_usage_bytes") or 0),
              int(state.get("observed_usage_bytes") or 0),
            ),
            "active_usage_bytes": max(
              int(current.get("active_usage_bytes") or 0),
              int(state.get("active_usage_bytes") or 0),
            ),
            "logical_usage_initialized": (
              bool(current.get("logical_usage_initialized"))
              or bool(state.get("logical_usage_initialized"))
            ),
          },
        ) or compact_state
        yield (
          max(
            int(compact_state.get("active_usage_bytes") or 0),
            int(compact_state.get("observed_usage_bytes") or 0),
            floor_usage,
          ),
          _admission_reservation_bytes(compact_state),
        )
        return
      now = utc_now()
      active_reserved = sum(
        max(int(item.get("declared_size_bytes") or 0), 0)
        for item in state["reservations"].values()
        if isinstance(item, dict) and _reservation_counts_toward_quota(item, now)
      )
      # Reconciliation is intentionally monotonic: a lagging regional scan may
      # report less data than Etcd has already confirmed. Admission must use the
      # reconciled state, not the stale loader value that initiated this refresh.
      yield (
        max(int(state.get("observed_usage_bytes") or 0), floor_usage),
        active_reserved,
      )
    finally:
      _ACTIVE_QUOTA_CLIENT.reset(token)
