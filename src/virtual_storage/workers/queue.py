"""入队到独立前缀队列。broker 不可用时保留数据库状态，等待扫描补偿。"""
from __future__ import annotations

from src.utils.logger import logger
from src.virtual_storage.settings import get_settings


def enqueue_scan() -> None:
  """Trigger an immediate virtual-storage scan on the fast queue when available."""
  settings = get_settings()
  if settings.embedded:
    try:
      from src.configs.configs import settings as main_settings

      if getattr(main_settings, "CELERY_ENABLED", False):
        from src.core.celery_client import dispatch_task

        dispatch_task("storagent.virtual_storage.scan", expires=15.0)
        return
    except Exception as exc:
      logger.warning(f"虚拟存储主队列扫描入队失败，等待周期扫描: {type(exc).__name__}")
      return

  if not settings.celery_broker_url:
    return
  try:
    from src.core.celery_routing import fast_task_queue_name, task_headers
    from src.virtual_storage.core.security import queue_name
    from src.virtual_storage.workers.celery_app import celery_app

    if settings.embedded:
      from src.configs.configs import settings as main_settings

      target_queue = fast_task_queue_name(
        settings.region,
        queue_prefix=main_settings.CELERY_TASK_QUEUE_PREFIX,
        protocol_version=main_settings.CELERY_TASK_PROTOCOL_VERSION,
      )
      task_name = "storagent.virtual_storage.scan"
      protocol_version = main_settings.CELERY_TASK_PROTOCOL_VERSION
    else:
      target_queue = queue_name()
      task_name = "virtual_storage.scan"
      protocol_version = settings.protocol_version

    celery_app.send_task(
      task_name,
      queue=target_queue,
      routing_key=target_queue,
      expires=15.0,
      headers=task_headers(settings.region, protocol_version=protocol_version),
    )
  except Exception as exc:
    logger.warning(f"虚拟存储扫描任务入队失败，会话状态已保留: {type(exc).__name__}")
