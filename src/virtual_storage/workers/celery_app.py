"""独立 Celery 应用。队列名和 broker 账号都与旧 storagent worker 分开。"""
from __future__ import annotations

import asyncio

from celery import Celery
from celery.schedules import schedule
from kombu import Queue

from src.core.celery_routing import task_headers, validate_task_headers
from src.virtual_storage.core.security import queue_name
from src.virtual_storage.settings import get_settings

_settings = get_settings()
if not _settings.celery_broker_url:
  raise RuntimeError("VS_CELERY_BROKER_URL 未设置，拒绝复用旧 broker 凭据")

_queue = queue_name()
celery_app = Celery(
  "storagent_vs",
  broker=_settings.celery_broker_url,
  backend=_settings.celery_broker_url,
)
celery_app.conf.update(
  task_default_queue=_queue,
  task_queues=(Queue(_queue, routing_key=_queue),),
  task_ignore_result=True,
  broker_connection_retry_on_startup=True,
  beat_schedule_filename="/app/logs/vs-celerybeat-schedule",
  beat_schedule={
    "virtual-storage-scan": {
      "task": "virtual_storage.scan",
      "schedule": schedule(run_every=5.0),
      "options": {
        "queue": _queue,
        "headers": task_headers(_settings.region, protocol_version=_settings.protocol_version),
      },
    }
  },
)


async def _scan() -> dict[str, int]:
  from src.virtual_storage.workers.scan import run_scan_once
  return await run_scan_once(embedded=False)


@celery_app.task(name="virtual_storage.scan")
def scan_task():
  request = scan_task.request
  headers = dict(getattr(request, "headers", None) or {})
  delivery = getattr(request, "delivery_info", None) or {}
  if isinstance(delivery, dict) and isinstance(delivery.get("headers"), dict):
    headers.update(delivery["headers"])
  validate_task_headers(
    headers,
    worker_region=_settings.region,
    protocol_version=_settings.protocol_version,
  )
  asyncio.run(_scan())
