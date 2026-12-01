"""虚拟存储运行配置。优先读取 VS_*，未设置时自动复用主服务已有配置。"""
from __future__ import annotations

import hashlib
import hmac
import os
from dataclasses import dataclass


def _bool(name: str, default: bool) -> bool:
  value = os.getenv(name)
  if value is None or value.strip() == "":
    return default
  return value.strip().lower() in {"1", "true", "yes", "on"}


def _int(name: str, default: int) -> int:
  value = os.getenv(name)
  if value is None or value.strip() == "":
    return default
  return int(value)


def _derive_secret(master: str, purpose: str) -> str:
  key = (master or "").strip()
  if not key:
    return ""
  return hmac.new(key.encode("utf-8"), purpose.encode("utf-8"), hashlib.sha256).hexdigest()


def _default_mongo_url(main_settings) -> str:
  if (main_settings.MONGO_DB_USER or "").strip():
    return main_settings.mongo_db_url
  return f"mongodb://{main_settings.MONGO_DB_HOST}:{main_settings.MONGO_DB_PORT}/{main_settings.MONGO_DB_NAME}"


@dataclass(frozen=True)
class VSSettings:
  region: str
  home_region: str
  home_base_url: str
  mongo_url: str
  mongo_db: str
  minio_endpoint: str
  minio_access_key: str
  minio_secret_key: str
  minio_secure: bool
  minio_bucket: str
  require_https: bool
  require_transactions: bool
  embedded: bool
  delivery_window_seconds: int
  key_ttl_seconds: int
  lease_seconds: int
  queue_prefix: str
  protocol_version: str
  celery_broker_url: str
  port: int
  console_token: str
  oauth_secret: str
  oauth_issuer: str
  access_token_seconds: int
  refresh_token_seconds: int


_cached: VSSettings | None = None
_embedded_mode: bool = False


def set_embedded_mode(enabled: bool = True) -> None:
  """Configure whether virtual storage runs inside main Storagent process."""
  global _cached, _embedded_mode
  if _embedded_mode != bool(enabled):
    _embedded_mode = bool(enabled)
    _cached = None


def get_settings() -> VSSettings:
  global _cached
  if _cached is None:
    from src.configs.configs import settings as main_settings

    raw_mongo_url = os.getenv("VS_MONGO_URL", "").strip()
    mongo_url = raw_mongo_url or _default_mongo_url(main_settings)
    if not mongo_url:
      raise RuntimeError("VS_MONGO_URL 未设置且主服务 MONGO_DB 配置为空")

    raw_region = os.getenv("VS_REGION", os.getenv("REGION", main_settings.REGION)).strip().lower()
    if not raw_region or raw_region == "undefined":
      raise RuntimeError("VS_REGION 或 REGION 未设置")

    default_home = (main_settings.SYNC_AUTHORITY_REGION or raw_region).strip().lower()
    home_region = os.getenv("VS_HOME_REGION", default_home).strip().lower() or raw_region
    default_mongo_db = "storagent_virtual_storage" if raw_mongo_url else main_settings.MONGO_DB_NAME
    default_minio_endpoint = (
      f"{main_settings.MINIO_HOST}:{main_settings.MINIO_PORT}"
      if main_settings.MINIO_HOST
      else ""
    )

    _cached = VSSettings(
      region=raw_region,
      home_region=home_region,
      home_base_url=os.getenv("VS_HOME_BASE_URL", "").strip().rstrip("/"),
      mongo_url=mongo_url,
      mongo_db=os.getenv("VS_MONGO_DB", default_mongo_db).strip(),
      minio_endpoint=os.getenv("VS_MINIO_ENDPOINT", "").strip() or default_minio_endpoint,
      minio_access_key=os.getenv("VS_MINIO_ACCESS_KEY", "").strip() or str(main_settings.MINIO_ACCESS_KEY or "").strip(),
      minio_secret_key=os.getenv("VS_MINIO_SECRET_KEY", "").strip() or str(main_settings.MINIO_SECRET_KEY or "").strip(),
      minio_secure=_bool("VS_MINIO_SECURE", False),
      minio_bucket=os.getenv("VS_MINIO_BUCKET", "vs-pool-v1").strip(),
      require_https=_bool("VS_REQUIRE_HTTPS", not _embedded_mode),
      require_transactions=_bool("VS_REQUIRE_TRANSACTIONS", False),
      embedded=_embedded_mode,
      delivery_window_seconds=_int("VS_DELIVERY_WINDOW_SECONDS", 600),
      key_ttl_seconds=_int("VS_KEY_TTL_SECONDS", 30 * 24 * 3600),
      lease_seconds=_int("VS_LEASE_SECONDS", 300),
      queue_prefix=os.getenv("VS_QUEUE_PREFIX", "storagent-vs").strip(),
      protocol_version=os.getenv("VS_PROTOCOL_VERSION", "1").strip(),
      celery_broker_url=os.getenv("VS_CELERY_BROKER_URL", "").strip() or (main_settings.CELERY_BROKER_URL or "").strip(),
      port=_int("VS_PORT", 8443),
      console_token=(
        os.getenv("VS_CONSOLE_TOKEN", "").strip()
        or _derive_secret(main_settings.SECRET_KEY, "virtual-storage-console-token")
      ),
      oauth_secret=(
        os.getenv("VS_OAUTH_SECRET", "").strip()
        or _derive_secret(main_settings.SECRET_KEY, "virtual-storage-oauth-secret")
      ),
      oauth_issuer=os.getenv("VS_OAUTH_ISSUER", "").strip(),
      access_token_seconds=_int("VS_ACCESS_TOKEN_SECONDS", 3600),
      refresh_token_seconds=_int("VS_REFRESH_TOKEN_SECONDS", 7 * 24 * 3600),
    )
  return _cached


def reset_settings_cache() -> None:
  global _cached
  _cached = None
