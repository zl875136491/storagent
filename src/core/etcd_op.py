import aetcd
import asyncio
import inspect
import time
from copy import deepcopy
from typing import Any, AsyncIterator, Callable
from loguru import logger
from src.configs.configs import settings
from fastapi import Request
from json import loads as json_loads
from json import dumps as json_dumps
from json import JSONDecodeError
from src.core import sync as sync_module
from src.core import metrics

ETCD_PREFIX = "/storagent/"
CAS_MAX_RETRIES = 8
_WATCH_IGNORED_PREFIXES = (
  f"{ETCD_PREFIX}locks/",
  f"{ETCD_PREFIX}quota/",
  f"{ETCD_PREFIX}capacity_planning",
  f"{ETCD_PREFIX}object_archive_policy",
  f"{ETCD_PREFIX}replication_convergence/",
)
_WATCH_CHECK_INTERVAL = 10.0
_WATCH_OPERATION_TIMEOUT = 45.0
_APPLICATION_KEYS = {sync_module.ETCD_KEY_APPLICATIONS, sync_module.ETCD_KEY_API_KEYS}

_pool_lock: asyncio.Lock | None = None
_pool_lock_loop: asyncio.AbstractEventLoop | None = None
_shared_inner: aetcd.Client | None = None
_shared_wrapper: "_PooledEtcdClient | None" = None
_shared_loop: asyncio.AbstractEventLoop | None = None


def is_stale_etcd_auth_error(error: BaseException) -> bool:
  """True when a pooled channel's auth token was invalidated (rolling restart)."""
  text = " ".join(str(error).split()).lower()
  return "invalid auth token" in text


def is_recoverable_etcd_pool_error(error: BaseException) -> bool:
  """True when replacing the pooled channel is likely to restore Etcd access."""
  if is_stale_etcd_auth_error(error):
    return True
  text = " ".join(str(error).split()).lower()
  markers = (
    "connection refused",
    "connection reset",
    "failed to connect",
    "socket closed",
    "unavailable",
    "statuscode.unavailable",
    "deadline exceeded",
    "statuscode.deadline_exceeded",
    "channel closed",
    "stream terminated",
    "rst_stream",
    "broken pipe",
    "connecterror",
    "goaway",
  )
  return any(item in text for item in markers)


class _PooledEtcdClient:
  """Share one authenticated gRPC channel across request-path Etcd calls.

  Callers historically create-and-close a client per request. Closing the
  pooled inner client would force every subsequent upload to Authenticate
  again, which on a loaded WAN cluster costs seconds.

  After a rolling Etcd restart the cached token becomes ``invalid auth token``.
  Unary RPCs retry once on a freshly authenticated inner client.
  """

  def __init__(self, inner: aetcd.Client):
    self._inner = inner

  def __getattr__(self, name: str):
    attr = getattr(self._inner, name)
    if inspect.isasyncgenfunction(attr):
      return attr
    if not inspect.iscoroutinefunction(attr):
      return attr

    async def _wrapped(*args, **kwargs):
      try:
        return await getattr(self._inner, name)(*args, **kwargs)
      except Exception as error:
        if not is_recoverable_etcd_pool_error(error):
          raise
        logger.warning("etcd 连接池失效，重建请求路径连接: {}", error)
        await refresh_shared_etcd_client()
        return await getattr(self._inner, name)(*args, **kwargs)

    return _wrapped

  async def close(self) -> None:
    return None


def _is_runtime_etcd_key(key: str) -> bool:
  """Return whether a key is ephemeral runtime state, not control-plane data."""
  return key.startswith(_WATCH_IGNORED_PREFIXES)


_ETCD_GRPC_OPTIONS: dict[str, int] = {
  "grpc.max_receive_message_length": 64 * 1024 * 1024,
  "grpc.keepalive_time_ms": 30000,
  "grpc.keepalive_timeout_ms": 10000,
  "grpc.keepalive_permit_without_calls": 1,
}


def _etcd_client_options() -> dict[str, Any]:
  options: dict[str, Any] = {
    "host": settings.ETCD_HOST,
    "port": settings.ETCD_PORT,
    "options": dict(_ETCD_GRPC_OPTIONS),
  }
  username = str(getattr(settings, "ETCD_USERNAME", "") or "")
  password = str(getattr(settings, "ETCD_PASSWORD", "") or "")
  if username or password:
    options.update(username=username, password=password)
  return options


def _current_pool_lock() -> asyncio.Lock:
  global _pool_lock, _pool_lock_loop
  loop = asyncio.get_running_loop()
  if _pool_lock is None or _pool_lock_loop is not loop:
    _pool_lock = asyncio.Lock()
    _pool_lock_loop = loop
  return _pool_lock


async def close_shared_etcd_client() -> None:
  """Drop the request-path pool. Watch connections are owned separately."""
  global _shared_inner, _shared_wrapper, _shared_loop
  async with _current_pool_lock():
    inner = _shared_inner
    _shared_inner = None
    _shared_wrapper = None
    _shared_loop = None
  if inner is None:
    return
  try:
    await inner.close()
  except Exception:
    pass


async def refresh_shared_etcd_client() -> "_PooledEtcdClient":
  """Replace the pooled inner client and keep existing wrapper references."""
  global _shared_inner, _shared_wrapper, _shared_loop
  async with _current_pool_lock():
    stale = _shared_inner
    _shared_inner = aetcd.Client(**_etcd_client_options())
    _shared_loop = asyncio.get_running_loop()
    if _shared_wrapper is None:
      _shared_wrapper = _PooledEtcdClient(_shared_inner)
    else:
      _shared_wrapper._inner = _shared_inner
  if stale is not None:
    try:
      await stale.close()
    except Exception:
      pass
  return _shared_wrapper


async def get_etcd_client(*, dedicated: bool = False) -> aetcd.Client:
  """Return an Etcd client.

  Request traffic reuses one authenticated connection. Pass dedicated=True
  for the watch loop so a reconnect can close that stream without dropping
  in-flight compact admission CAS.
  """
  if dedicated:
    return aetcd.Client(**_etcd_client_options())

  loop = asyncio.get_running_loop()
  async with _current_pool_lock():
    global _shared_inner, _shared_wrapper, _shared_loop
    if (
      _shared_inner is not None
      and _shared_wrapper is not None
      and _shared_loop is loop
    ):
      return _shared_wrapper
    stale = _shared_inner
    _shared_inner = aetcd.Client(**_etcd_client_options())
    _shared_wrapper = _PooledEtcdClient(_shared_inner)
    _shared_loop = loop
  if stale is not None:
    try:
      await stale.close()
    except Exception:
      pass
  return _shared_wrapper


async def _handle_etcd_put(key: str, value: str):
  """
  处理 Etcd PUT 事件
  """
  short_key = key.replace(ETCD_PREFIX, "")
  if not value:
    return
  try:
    data = json_loads(value)
  except (JSONDecodeError, TypeError):
    logger.warning(f"Etcd 事件值解析失败: key={key}")
    return

  if short_key == sync_module.ETCD_KEY_ROLES:
    await sync_module.sync_roles_to_mongo(data)
  elif short_key == sync_module.ETCD_KEY_USERS:
    await sync_module.sync_users_to_mongo(data)
  elif short_key == sync_module.ETCD_KEY_REGION:
    await sync_module.sync_region_to_mongo(data)
  elif short_key == sync_module.ETCD_KEY_SERVERS:
    await sync_module.sync_servers_to_mongo(data)
  elif short_key == sync_module.ETCD_KEY_REVOKED_TOKENS:
    await sync_module.sync_revoked_tokens_to_mongo(data)
  elif short_key == sync_module.ETCD_KEY_AI_CONFIG:
    await sync_module.sync_ai_config_to_mongo(data)
  elif short_key == sync_module.ETCD_KEY_TOPOLOGY_LAYOUT:
    await sync_module.sync_topology_layout_to_mongo(data)


async def _handle_etcd_delete(key: str):
  """
  处理 Etcd DELETE：整 key 被删时，按空 map 收敛拓扑；应用/密钥仅告警不批量清空
  """
  short_key = key.replace(ETCD_PREFIX, "")
  logger.warning(f"Etcd key 已删除: {short_key}")
  if short_key == sync_module.ETCD_KEY_REGION:
    await sync_module.sync_region_to_mongo({})
  elif short_key == sync_module.ETCD_KEY_SERVERS:
    await sync_module.sync_servers_to_mongo({})
  elif short_key in (
    sync_module.ETCD_KEY_ROLES,
    sync_module.ETCD_KEY_USERS,
    sync_module.ETCD_KEY_APPLICATIONS,
    sync_module.ETCD_KEY_API_KEYS,
    sync_module.ETCD_KEY_TOPOLOGY_LAYOUT,
  ):
    logger.warning(f"跳过对 {short_key} 的批量清空，等待显式 PUT 收敛")
  else:
    logger.info(f"未处理的 Etcd DELETE: {short_key}")


class _BucketRepairs:
  """One background consumer per backend for MinIO reconciliation."""

  def __init__(self):
    self.pending: set[str] = set()
    self.aliases_pending = False
    self.ready = asyncio.Event()

  def schedule(self, names):
    self.pending.update(names)
    if self.pending:
      self.ready.set()

  def refresh_aliases(self):
    self.aliases_pending = True
    self.ready.set()

  async def run(self):
    while True:
      await self.ready.wait()
      names = sorted(self.pending)
      self.pending.clear()
      self.ready.clear()
      if self.aliases_pending:
        self.aliases_pending = False
        await sync_module.refresh_local_aliases()
      for index in range(0, len(names), 4):
        batch = names[index:index + 4]
        metrics.set_gauge("sync_bucket_repair_active", len(batch))
        try:
          await asyncio.gather(*(sync_module.repair_local_bucket(name) for name in batch))
        finally:
          metrics.set_gauge("sync_bucket_repair_active", 0)


async def watch_etcd_task(client: aetcd.Client | None = None):
  """Project the current Etcd state and use the watch as change notification."""
  backoff = 1.0
  projection = None
  repairs = _BucketRepairs()
  repair_job = asyncio.create_task(repairs.run())

  def applied(current):
    nonlocal projection
    previous = projection.enabled if projection is not None else {}
    repairs.schedule(
      name for name, quota_bytes in current.enabled.items()
      if name not in previous or previous[name] != quota_bytes
    )
    projection = current
    metrics.set_gauge("etcd_watch_applied_revision", current.revision)
    metrics.set_gauge("etcd_watch_head_revision", current.revision)
    metrics.set_gauge("etcd_watch_projection_lag", 0)
    metrics.set_gauge("etcd_watch_last_progress_timestamp_seconds", time.time())

  try:
    while True:
      event_task = None
      try:
        metrics.set_gauge("etcd_watch_processing_since_seconds", time.monotonic())
        async with asyncio.timeout(_WATCH_OPERATION_TIMEOUT):
          if client is None:
            client = await get_etcd_client(dedicated=True)
          floor, _, _ = await sync_module.read_application_projection(client, keys_only=True)
          current = await sync_module.pull_all_and_sync(
            client=client,
            minimum_revision=projection.revision if projection is not None else 0,
          )
          applied(current)
          repairs.refresh_aliases()
          watch = await client.watch_prefix(
            ETCD_PREFIX.encode(), start_revision=floor + 1,
          )
        metrics.set_gauge("etcd_watch_processing_since_seconds", 0)
        metrics.set_gauge("etcd_watch_connected", 1)
        backoff = 1.0
        next_check = time.monotonic() + _WATCH_CHECK_INTERVAL
        iterator = aiter(watch)
        event_task = asyncio.create_task(anext(iterator))
        while True:
          remaining = max(0, next_check - time.monotonic())
          done, _ = await asyncio.wait({event_task}, timeout=remaining)
          if time.monotonic() >= next_check:
            metrics.set_gauge("etcd_watch_processing_since_seconds", time.monotonic())
            async with asyncio.timeout(_WATCH_OPERATION_TIMEOUT):
              head, revisions, _ = await sync_module.read_application_projection(client, keys_only=True)
              metrics.set_gauge("etcd_watch_head_revision", head)
              if head < projection.revision or revisions != projection.key_revisions:
                metrics.set_gauge("etcd_watch_projection_lag", 1)
                applied(await sync_module.pull_application_projection(client, minimum_revision=projection.revision))
            metrics.set_gauge("etcd_watch_last_progress_timestamp_seconds", time.time())
            metrics.set_gauge("etcd_watch_processing_since_seconds", 0)
            next_check = time.monotonic() + _WATCH_CHECK_INTERVAL
          if not done:
            continue
          event = event_task.result()
          event_task = asyncio.create_task(anext(iterator))
          key = event.kv.key.decode("utf-8")
          if _is_runtime_etcd_key(key):
            continue
          metrics.set_gauge("etcd_watch_processing_since_seconds", time.monotonic())
          async with asyncio.timeout(_WATCH_OPERATION_TIMEOUT):
            if key.removeprefix(ETCD_PREFIX) in _APPLICATION_KEYS:
              if event.kv.mod_revision > projection.revision:
                metrics.set_gauge("etcd_watch_projection_lag", 1)
                applied(await sync_module.pull_application_projection(client, minimum_revision=projection.revision))
            else:
              entry = await client.get(event.kv.key)
              kind = "PUT" if entry else "DELETE"
              if kind == "DELETE":
                await _handle_etcd_delete(key)
              else:
                await _handle_etcd_put(key, entry.value.decode("utf-8"))
                if key == ETCD_PREFIX + sync_module.ETCD_KEY_SERVERS:
                  repairs.refresh_aliases()
          metrics.set_gauge("etcd_watch_processing_since_seconds", 0)
      except asyncio.CancelledError:
        raise
      except Exception as error:
        logger.warning("Etcd watch 异常，{}s 后重新读取控制面: {}", backoff, error)
        metrics.incr("etcd_watch_reconnects_total")
      finally:
        metrics.set_gauge("etcd_watch_connected", 0)
        metrics.set_gauge("etcd_watch_processing_since_seconds", 0)
        if event_task is not None:
          event_task.cancel()
          await asyncio.gather(event_task, return_exceptions=True)
        if client is not None:
          try:
            await asyncio.wait_for(client.close(), timeout=3)
          except Exception as error:
            logger.warning("Etcd watch 关闭失败: {}", error)
          client = None
      await asyncio.sleep(backoff)
      backoff = min(backoff * 2, 30.0)
  finally:
    repair_job.cancel()
    await asyncio.gather(repair_job, return_exceptions=True)


def _reconcile_lock_key() -> bytes:
  region = str(settings.REGION).strip().lower() or "unknown"
  return f"/storagent/locks/etcd-reconcile/{region}".encode()


def _reconcile_state_collection():
  from src.core.database import get_motor_client

  mongo = get_motor_client()
  return mongo[settings.MONGO_DB_NAME]["etcd_reconcile_state"] if mongo is not None else None


async def read_reconcile_state() -> dict:
  collection = _reconcile_state_collection()
  if collection is None:
    return {}
  try:
    async with asyncio.timeout(2):
      return await collection.find_one({"_id": settings.REGION}) or {}
  except Exception as error:
    logger.warning("读取 Etcd 周期校准状态失败: {}", error)
    return {}


async def _record_reconcile_state(fields: dict, *, increment: str | None = None) -> None:
  collection = _reconcile_state_collection()
  if collection is None:
    return
  update = {"$set": fields}
  if increment is not None:
    update["$inc"] = {increment: 1}
  try:
    async with asyncio.timeout(2):
      await collection.update_one({"_id": settings.REGION}, update, upsert=True)
  except Exception as error:
    logger.warning("记录 Etcd 周期校准状态失败: {}", error)


async def reconcile_etcd_once() -> dict[str, str]:
  """Run one bounded Etcd-to-Mongo reconciliation pass."""
  client = None
  lock = None
  acquired = False
  projection = None
  batch: list[str] = []
  try:
    ttl = max(int(settings.SYNC_RECONCILE_LOCK_TTL_SECONDS or 180), 5)
    async with asyncio.timeout(5):
      client = await get_etcd_client()
      lock = client.lock(_reconcile_lock_key(), ttl=ttl)
      acquired = await lock.acquire(timeout=0)
      if not acquired:
        metrics.incr("sync_reconcile_skipped_total")
        return {"status": "skipped", "reason": "already-running"}
    async with asyncio.timeout(min(45, ttl - 2)):
      await _record_reconcile_state({"started": time.time(), "status": "running"})
      if sync_module.is_sync_authority_region():
        await sync_module.publish_roles(client=client)
        await sync_module.publish_local_users(client=client)
        await sync_module.bootstrap_topology_layout(client=client)
        await sync_module.backfill_application_quotas(client=client)
      projection = await sync_module.pull_all_and_sync(client=client, user_lock_timeout=0)
      if projection is not None and projection.enabled:
        state = await read_reconcile_state()
        cursor = str(state.get("bucket_cursor", ""))
        names = sorted(projection.enabled)
        batch = ([name for name in names if name > cursor] + [name for name in names if name <= cursor])[:4]
        await _record_reconcile_state({"bucket_cursor": batch[-1]})
      now = time.time()
      metrics.incr("sync_reconcile_runs_total")
      metrics.set_gauge("sync_last_success_timestamp_seconds", now)
      await _record_reconcile_state({"success": now, "status": "succeeded"}, increment="runs")
  except Exception as e:
    now = time.time()
    metrics.incr("sync_reconcile_failures_total")
    metrics.set_gauge("sync_last_failure_timestamp_seconds", now)
    if acquired:
      await _record_reconcile_state({"failure": now, "status": "failed"}, increment="failures")
    logger.warning(f"Etcd 周期全量校准失败: {e}")
    raise
  finally:
    if acquired and lock is not None:
      try:
        await asyncio.wait_for(lock.release(), timeout=3)
      except Exception:
        pass
    if client is not None:
      try:
        await asyncio.wait_for(client.close(), timeout=3)
      except Exception:
        pass
  if projection is not None:
    await sync_module.refresh_local_aliases()
  if batch:
    results = await asyncio.gather(*(sync_module.repair_local_bucket(name) for name in batch))
    await _record_reconcile_state({
      "bucket_checked": time.time(),
      "bucket_failures": sum(not success for success in results),
    })
  return {"status": "succeeded"}


async def reconcile_etcd_task():
  """Legacy in-process loop; retained for deployments without Celery."""
  interval = max(float(settings.SYNC_RECONCILE_INTERVAL_SECONDS), 5.0)
  while True:
    try:
      await reconcile_etcd_once()
    except asyncio.CancelledError:
      logger.info("Etcd 周期全量校准已停止")
      raise
    except Exception:
      pass
    await asyncio.sleep(interval)


async def get_etcd(request: Request) -> aetcd.Client:
  return await get_etcd_client()


async def push_to_etcd(
  key: str,
  value: dict,
  client: aetcd.Client | None = None):
  """
  无条件覆盖写入（启动注册等场景可用；业务更新请用 merge_update_etcd_key）
  """
  if client is None:
    client = await get_etcd_client()
    should_close = True
  else:
    should_close = False
  try:
    plain_value = json_dumps(value)
    await client.put(f"{ETCD_PREFIX}{key}".encode(), plain_value.encode())
  finally:
    if should_close:
      await client.close()


async def _range_request(client: Any, request: Any):
  """Execute one raw kvstub.Range RPC with pooled channel recovery."""
  from aetcd import exceptions as aetcd_exceptions
  from aetcd import rpc as aetcd_rpc

  async def _call_once():
    raw = getattr(client, "_inner", client)
    await raw.connect()
    try:
      return await raw.kvstub.Range(
        request,
        timeout=getattr(raw, "_timeout", None),
        metadata=getattr(raw, "metadata", None),
      )
    except aetcd_rpc.AioRpcError as error:
      aetcd_exceptions._handle_exception(error)

  try:
    return await _call_once()
  except Exception as error:
    if isinstance(client, _PooledEtcdClient) and is_recoverable_etcd_pool_error(error):
      logger.warning("etcd 分页读取连接异常，重建请求路径连接: {}", error)
      await refresh_shared_etcd_client()
      return await _call_once()
    raise


async def pull_from_etcd_by_key_snapshot(
  key: str,
  client: Any = None,
) -> tuple[dict, int | None, int | None]:
  """Read a JSON key together with its mod_revision and cluster snapshot revision."""
  if client is None:
    client = await get_etcd_client()
    should_close = True
  else:
    should_close = False

  try:
    raw = getattr(client, "_inner", client)
    if hasattr(raw, "kvstub") and hasattr(raw, "connect"):
      from aetcd import rpc as aetcd_rpc

      request = aetcd_rpc.RangeRequest(key=f"{ETCD_PREFIX}{key}".encode(), limit=1)
      response = await _range_request(client, request)
      header = getattr(response, "header", None)
      raw_rev = getattr(header, "revision", 0) or 0
      cluster_rev = int(raw_rev) if int(raw_rev) > 0 else None
      kvs = list(getattr(response, "kvs", None) or ())
      if not kvs:
        return {}, None, cluster_rev
      kv = kvs[0]
      parsed = json_loads(kv.value.decode("utf-8"))
      return (
        parsed if isinstance(parsed, dict) else {},
        int(getattr(kv, "mod_revision", 0) or 0),
        cluster_rev,
      )
    value, mod_rev = await pull_from_etcd_by_key_with_rev(key, client=client)
    return value, mod_rev, None
  finally:
    if should_close:
      await client.close()


async def _range_prefix_page(
  client: Any,
  cursor: bytes,
  range_end: bytes,
  *,
  limit: int,
  revision: int = 0,
):
  """Fetch a bounded lexicographical page from Etcd without hitting 4 MiB limits."""
  from aetcd import rpc as aetcd_rpc

  request = aetcd_rpc.RangeRequest(
    key=cursor,
    range_end=range_end,
    limit=max(int(limit), 1),
    revision=max(int(revision), 0),
    sort_order=aetcd_rpc.RangeRequest.ASCEND,
    sort_target=aetcd_rpc.RangeRequest.KEY,
  )
  return await _range_request(client, request)


async def iter_etcd_prefix_pages(
  prefix: str,
  client: aetcd.Client | None = None,
  *,
  page_size: int = 250,
  ignore_invalid_json: bool = False,
  revision: int = 0,
) -> AsyncIterator[list[tuple[str, Any, int, int]]]:
  """Yield bounded pages of ``(full_key, parsed_value, lease_id, mod_revision)``."""
  if client is None:
    client = await get_etcd_client()
    should_close = True
  else:
    should_close = False

  batch_limit = max(int(page_size), 1)
  full_prefix = f"{ETCD_PREFIX}{prefix}".encode()
  try:
    raw_client = getattr(client, "_inner", client)
    if hasattr(raw_client, "kvstub") and hasattr(raw_client, "connect"):
      from aetcd import utils as aetcd_utils

      range_end = aetcd_utils.prefix_range_end(full_prefix)
      cursor = full_prefix
      while True:
        response = await _range_prefix_page(
          client,
          cursor,
          range_end,
          limit=batch_limit,
          revision=revision,
        )
        kvs = list(getattr(response, "kvs", None) or ())
        if not kvs:
          break
        page: list[tuple[str, Any, int, int]] = []
        for kv in kvs:
          key_str = kv.key.decode("utf-8")
          try:
            parsed = json_loads(kv.value.decode("utf-8"))
          except (UnicodeDecodeError, JSONDecodeError, TypeError) as error:
            if not ignore_invalid_json:
              raise
            logger.warning(f"Etcd 前缀扫描跳过非法 JSON key={key_str}: {error}")
            continue
          page.append((
            key_str,
            parsed,
            int(getattr(kv, "lease", 0) or 0),
            int(getattr(kv, "mod_revision", 0) or 0),
          ))
        if page:
          yield page
        if not bool(getattr(response, "more", False)):
          break
        cursor = kvs[-1].key + b"\x00"
      return

    # Test doubles implement `get_prefix(prefix)` returning `.kvs`.
    response = await client.get_prefix(full_prefix)
    items: list[tuple[str, Any, int, int]] = []
    for kv in getattr(response, "kvs", None) or ():
      key_str = kv.key.decode("utf-8")
      raw_bytes = kv.value.decode("utf-8") if isinstance(kv.value, bytes) else str(kv.value)
      try:
        parsed = json_loads(raw_bytes)
      except (UnicodeDecodeError, JSONDecodeError, TypeError) as error:
        if not ignore_invalid_json:
          raise
        logger.warning(f"Etcd 前缀扫描跳过非法 JSON key={key_str}: {error}")
        continue
      items.append((
        key_str,
        parsed,
        int(getattr(kv, "lease", 0) or 0),
        int(getattr(kv, "mod_revision", 0) or 0),
      ))
    for offset in range(0, len(items), batch_limit):
      yield items[offset:offset + batch_limit]
  finally:
    if should_close:
      await client.close()


async def pull_from_etcd_by_prefix(
  prefix: str,
  client: aetcd.Client | None = None,
  *,
  page_size: int = 250,
):
  data = {}
  async for page in iter_etcd_prefix_pages(
    prefix,
    client=client,
    page_size=page_size,
  ):
    for key_str, json_value, _lease_id, _mod_rev in page:
      data[key_str] = json_value
  return data


async def pull_from_etcd_by_key(
  key: str,
  client: aetcd.Client | None = None) -> dict:
  if client is None:
    client = await get_etcd_client()
    should_close = True
  else:
    should_close = False
  try:
    response = await client.get(f"{ETCD_PREFIX}{key}".encode())
    if not response:
      return {}
    value = response.value.decode("utf-8")
    return json_loads(value)
  finally:
    if should_close:
      await client.close()


async def pull_from_etcd_by_key_with_rev(
  key: str,
  client: aetcd.Client,
) -> tuple[dict, int | None]:
  """
  拉取单 key，返回 (dict, mod_revision)。
  key 不存在时返回 ({}, None)。
  """
  response = await client.get(f"{ETCD_PREFIX}{key}".encode())
  if not response:
    return {}, None
  value = response.value.decode("utf-8")
  return json_loads(value), response.mod_revision


async def merge_update_etcd_key(
  key: str,
  mutator: Callable[[dict], dict],
  client: aetcd.Client | None = None,
  max_retries: int = CAS_MAX_RETRIES,
  lease=None,
) -> dict:
  """
  基于 mod_revision 的 compare-and-swap 合并更新，避免多节点互相覆盖。

  mutator(current_dict) -> new_dict
  """
  if client is None:
    client = await get_etcd_client()
    should_close = True
  else:
    should_close = False

  full_key = f"{ETCD_PREFIX}{key}".encode()
  try:
    last_err = None
    for attempt in range(max_retries):
      current, mod_rev = await pull_from_etcd_by_key_with_rev(key, client=client)
      base = deepcopy(current) if current else {}
      updated = mutator(base)
      plain = json_dumps(updated).encode()
      put_operation = (
        client.transactions.put(full_key, plain)
        if lease is None
        else client.transactions.put(full_key, plain, lease=lease)
      )

      if mod_rev is None:
        # 创建：仅当 create_revision == 0（键不存在）
        status, _ = await client.transaction(
          compare=[client.transactions.create(full_key) == 0],
          success=[put_operation],
          failure=[],
        )
      else:
        status, _ = await client.transaction(
          compare=[client.transactions.mod(full_key) == mod_rev],
          success=[put_operation],
          failure=[],
        )

      if status:
        return updated

      last_err = f"CAS conflict on {key} (attempt {attempt + 1}/{max_retries})"
      logger.warning(last_err)
      from src.core import metrics as metrics_mod
      metrics_mod.incr("etcd_cas_conflicts_total")
      await asyncio.sleep(0.05 * (attempt + 1))

    raise RuntimeError(last_err or f"Etcd CAS failed for {key}")
  finally:
    if should_close:
      await client.close()
