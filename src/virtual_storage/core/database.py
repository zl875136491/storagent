"""虚拟存储数据库连接。支持副本集多文档事务，并在单机 MongoDB 下安全降级为条件原子更新与补偿回滚。"""
from __future__ import annotations

from contextlib import asynccontextmanager
from typing import Optional

from motor.motor_asyncio import AsyncIOMotorClient
from pymongo.errors import OperationFailure

from src.utils.helpers import utc_now
from src.utils.logger import logger
from src.virtual_storage.core.exception import InfrastructureError
from src.virtual_storage.settings import get_settings

_client: Optional[AsyncIOMotorClient] = None
_transactions_enabled: bool = False


def get_client() -> AsyncIOMotorClient:
  if _client is None:
    raise InfrastructureError("虚拟存储数据库尚未初始化")
  return _client


def is_initialized() -> bool:
  return _client is not None


def supports_transactions() -> bool:
  return _transactions_enabled


async def init_virtual_storage_db() -> None:
  global _client, _transactions_enabled
  settings = get_settings()
  _client = AsyncIOMotorClient(
    settings.mongo_url,
    serverSelectionTimeoutMS=8000,
    retryWrites=True,
  )
  from src.virtual_storage.models.documents import (
    AuditRecord,
    BucketPool,
    KeyDelivery,
    MinioCall,
    OperationRecord,
    QuotaLedgerEntry,
    Tenant,
    TenantAPIKey,
    UploadSession,
    VirtualAccount,
    VirtualAccountApplication,
    VirtualAccountGrant,
    OAuthRefreshToken,
    VirtualObject,
  )
  from beanie import init_beanie

  database = _client[settings.mongo_db]
  await init_beanie(
    database=database,
    document_models=[
      BucketPool,
      VirtualAccount,
      VirtualAccountApplication,
      VirtualAccountGrant,
      OAuthRefreshToken,
      Tenant,
      TenantAPIKey,
      KeyDelivery,
      UploadSession,
      VirtualObject,
      QuotaLedgerEntry,
      AuditRecord,
      MinioCall,
      OperationRecord,
    ],
  )
  _transactions_enabled = await _probe_transactions(require_transactions=settings.require_transactions)


async def _probe_transactions(*, require_transactions: bool) -> bool:
  client = get_client()
  try:
    hello = await client.admin.command("hello")
  except OperationFailure:
    hello = await client.admin.command("isMaster")
  is_replica_or_mongos = bool(hello.get("setName")) or hello.get("msg") == "isdbgrid"
  if not is_replica_or_mongos:
    if require_transactions:
      raise InfrastructureError(
        "MongoDB 为单机模式且 VS_REQUIRE_TRANSACTIONS=true，拒绝降级为无多文档事务模式。"
      )
    logger.warning("虚拟存储检测到单机 MongoDB，自动切换为单文档条件原子更新 + 补偿回滚模式")
    return False
  await assert_transactions_work()
  return True


async def assert_transactions_work() -> None:
  """插入探针文档并回滚，验证副本集多文档事务可用。"""
  client = get_client()
  settings = get_settings()
  probe = client[settings.mongo_db]["vs_txn_probe"]
  try:
    async with await client.start_session() as session:
      session.start_transaction()
      await probe.insert_one({"probe": True, "at": utc_now()}, session=session)
      visible = await probe.count_documents({"probe": True}, session=session)
      await session.abort_transaction()
  except OperationFailure as exc:
    raise InfrastructureError(
      "MongoDB 不支持多文档事务。虚拟存储账本不能在异常副本集上假装事务可用。"
    ) from exc
  if visible != 1:
    raise InfrastructureError("事务内读不到探针写入，不能确认多文档事务")
  leftover = await probe.count_documents({"probe": True})
  if leftover:
    raise InfrastructureError("事务回滚后探针仍在，不能把该库当作账本")


async def close_virtual_storage_db() -> None:
  global _client, _transactions_enabled
  _transactions_enabled = False
  if _client is not None:
    _client.close()
    _client = None


@asynccontextmanager
async def transaction():
  if not _transactions_enabled:
    yield None
    return
  client = get_client()
  async with await client.start_session() as session:
    async with session.start_transaction():
      yield session


async def run_transaction(work, attempts: int = 5):
  """对写冲突做有限次重试；单机模式下直接以无会话补偿路径运行。"""
  import asyncio
  from pymongo.errors import OperationFailure

  if not _transactions_enabled:
    async with transaction() as session:
      return await work(session)

  last_error = None
  for attempt in range(attempts):
    try:
      async with transaction() as session:
        return await work(session)
    except OperationFailure as exc:
      last_error = exc
      if exc.code != 112 or attempt == attempts - 1:
        raise
      await asyncio.sleep(0.02 * (attempt + 1))
  raise last_error
