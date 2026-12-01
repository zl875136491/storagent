"""虚拟存储周期扫描任务。可由 storagent-celery 或独立 VS worker 调用。"""
from __future__ import annotations

import asyncio

from src.utils.helpers import utc_now
from src.virtual_storage.core.database import close_virtual_storage_db, init_virtual_storage_db
from src.virtual_storage.core.minio_gateway import MinioGateway
from src.virtual_storage.settings import get_settings, set_embedded_mode


async def run_scan_once(*, embedded: bool = False) -> dict[str, int]:
  """Drive pending uploads, retire operations, expired object purges, and app inits."""
  if embedded:
    set_embedded_mode(True)
  settings = get_settings()
  await init_virtual_storage_db()
  sessions_driven = 0
  tenants_retired = 0
  objects_purged = 0
  apps_advanced = 0
  try:
    from src.virtual_storage.models.documents import (
      Tenant,
      UploadSession,
      VirtualAccount,
      VirtualObject,
    )
    from src.virtual_storage.services.applications import advance_pending
    from src.virtual_storage.services.lifecycle import advance_retire
    from src.virtual_storage.services.objects import purge_object
    from src.virtual_storage.services.reconcile import reconcile_tenant
    from src.virtual_storage.services.uploads import drive_session

    gateway = MinioGateway()
    worker_prefix = "storagent-celery" if embedded else "vs"
    worker_id = f"{worker_prefix}-{settings.region}"

    sessions = await UploadSession.find(
      {"reservation_held": True, "state": {"$in": ["initializing", "completing", "aborting", "reconciling"]}},
    ).to_list()
    if sessions and settings.minio_endpoint:
      await asyncio.to_thread(gateway.ensure_bucket, settings.minio_bucket)
    for item in sessions:
      if item.home_region != settings.region:
        continue
      await drive_session(item.upload_id, gateway, worker_id)
      sessions_driven += 1

    tenants = await Tenant.find({"state": {"$in": ["retiring", "purge_pending"]}}).to_list()
    for tenant in tenants:
      account = await VirtualAccount.find_one(VirtualAccount.account_id == tenant.account_id)
      if account is None or account.home_region != settings.region:
        continue
      await advance_retire(tenant.tenant_id, gateway, worker_id)
      await reconcile_tenant(tenant.tenant_id)
      tenants_retired += 1

    due = await VirtualObject.find(
      {"state": "soft_deleted", "purge_after": {"$lte": utc_now()}},
    ).to_list()
    for obj in due:
      account = await VirtualAccount.find_one(VirtualAccount.account_id == obj.account_id)
      if account is None or account.home_region != settings.region:
        continue
      await purge_object(obj.object_id, gateway)
      objects_purged += 1

    if settings.region == settings.home_region:
      apps_advanced = await advance_pending()
  finally:
    await close_virtual_storage_db()
  return {
    "sessions_driven": sessions_driven,
    "tenants_retired": tenants_retired,
    "objects_purged": objects_purged,
    "apps_advanced": apps_advanced,
  }
