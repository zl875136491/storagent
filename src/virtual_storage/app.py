"""虚拟存储 FastAPI 装配与跨区域转发。支持独立运行，也可零配置嵌入主 storagent 进程。"""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import os

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response

from src.utils.logger import logger, setup_logging
from src.virtual_storage.api.routes import health_router, install_error_handler, router
from src.virtual_storage.core.database import close_virtual_storage_db, init_virtual_storage_db
from src.virtual_storage.core.minio_gateway import MinioGateway
from src.virtual_storage.settings import get_settings, set_embedded_mode

_shared_gateway: MinioGateway | None = None
_shared_session_subjects: dict[str, str] = {}
_inprocess_vs_app: FastAPI | None = None


def shared_gateway() -> MinioGateway:
  global _shared_gateway
  if _shared_gateway is None:
    _shared_gateway = MinioGateway()
  return _shared_gateway


def shared_session_subjects() -> dict[str, str]:
  return _shared_session_subjects


def _is_vs_region_configured() -> bool:
  from src.configs.configs import settings as main_settings

  region = os.getenv("VS_REGION", os.getenv("REGION", main_settings.REGION)).strip().lower()
  return bool(region and region != "undefined")


def _is_embedded_vs_enabled() -> bool:
  raw_enabled = os.getenv("VS_ENABLED", "true").strip().lower()
  if raw_enabled in {"0", "false", "no", "off"}:
    return False
  # External standalone Virtual Storage configured via bridge URL owns the VS database.
  if os.getenv("VS_INTERNAL_BASE_URL", "").strip():
    return False
  return True


async def startup_virtual_storage(app: FastAPI, *, embedded: bool = False) -> None:
  set_embedded_mode(embedded)
  app.state.gateway = getattr(app.state, "gateway", None) or shared_gateway()
  app.state.session_subjects = getattr(app.state, "session_subjects", None)
  if app.state.session_subjects is None:
    app.state.session_subjects = shared_session_subjects()
  if embedded and not _is_vs_region_configured():
    logger.info("REGION 未配置，跳过虚拟存储子系统初始化")
    return
  if embedded and not _is_embedded_vs_enabled():
    logger.info("虚拟存储已由外部入口接管或显式关闭，跳过内嵌虚拟存储初始化")
    return
  await init_virtual_storage_db()
  settings = get_settings()
  if settings.minio_endpoint:
    if embedded:
      try:
        await asyncio.to_thread(app.state.gateway.ensure_bucket, settings.minio_bucket)
      except Exception as exc:
        logger.warning(f"虚拟存储初始化存储池桶失败（将在运行时按需重试）: {exc}")
    else:
      app.state.gateway.ensure_bucket(settings.minio_bucket)


async def shutdown_virtual_storage() -> None:
  await close_virtual_storage_db()


@asynccontextmanager
async def lifespan(app: FastAPI):
  setup_logging()
  await startup_virtual_storage(app, embedded=False)
  yield
  await shutdown_virtual_storage()


def create_app() -> FastAPI:
  set_embedded_mode(False)
  app = FastAPI(
    title="Storagent Virtual Storage",
    version="1.0.0",
    docs_url=None,
    redoc_url=None,
    openapi_url=None,
    lifespan=lifespan,
  )
  install_error_handler(app, include_operation_failure=True)
  _install_vs_middleware(app, enforce_https=True)
  app.include_router(health_router)
  app.include_router(router)
  return app


def get_inprocess_vs_app() -> FastAPI:
  """Lightweight ASGI app sharing initialized DB/gateway for embedded console calls."""
  global _inprocess_vs_app
  if _inprocess_vs_app is None:
    sub = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
    sub.state.gateway = shared_gateway()
    sub.state.session_subjects = shared_session_subjects()
    install_error_handler(sub, include_operation_failure=True)
    _install_vs_middleware(sub, enforce_https=False)
    sub.include_router(router)
    _inprocess_vs_app = sub
  return _inprocess_vs_app


def mount_virtual_storage_into_main_app(app: FastAPI) -> None:
  """Attach VS routers, error handlers, and region forwarding to main Storagent app."""
  set_embedded_mode(True)
  install_error_handler(app, include_operation_failure=False)
  _install_vs_middleware(app, enforce_https=False)
  app.include_router(router, tags=["虚拟存储"])


def _is_vs_forward_path(path: str) -> bool:
  if path in {"/ready", "/healthz", "/console", "/api/virtual-storage/v1/ready"}:
    return False
  if path in {"/oauth2/token", "/oauth2/refresh"}:
    return True
  return (
    path.startswith("/api/virtual-storage/")
    or path.startswith("/console/")
    or path.startswith("/internal/console/")
  )


def _is_vs_request_path(path: str) -> bool:
  return _is_vs_forward_path(path) or path in {"/console", "/api/virtual-storage/v1/ready"}


async def resolve_home_base_url() -> str:
  settings = get_settings()
  if settings.home_base_url:
    return settings.home_base_url
  if settings.region == settings.home_region:
    return ""
  try:
    from src.modules.storage import crud as storage_crud
    server = await storage_crud.read_minio_server_by_region_name(settings.home_region)
    if server and getattr(server, "host", "") and int(getattr(server, "server_port", 0) or 0) > 0:
      return f"http://{server.host}:{int(server.server_port)}"
  except Exception:
    return ""
  return ""


def _install_vs_middleware(app: FastAPI, *, enforce_https: bool) -> None:
  @app.middleware("http")
  async def https_and_region(request: Request, call_next):
    path = request.url.path
    if enforce_https or _is_vs_request_path(path):
      settings = get_settings()
      if settings.require_https and request.url.scheme != "https" and path not in {"/healthz"}:
        return JSONResponse(
          status_code=400,
          content={"error_code": "HTTPS_REQUIRED", "message": "新入口只接受 HTTPS"},
        )
      if (
        _is_vs_forward_path(path)
        and not request.headers.get("x-vs-forwarded-by")
        and settings.region != settings.home_region
      ):
        target_base = await resolve_home_base_url()
        if target_base:
          return await _forward(request, target_base, source_region=settings.region)
      from src.virtual_storage.services.console_access import console_username
      username_token = console_username.set(request.headers.get("x-console-username", ""))
      try:
        return await call_next(request)
      finally:
        console_username.reset(username_token)
    return await call_next(request)


async def _forward(request: Request, target_base: str, *, source_region: str = "") -> Response:
  url = target_base.rstrip("/") + request.url.path
  if request.url.query:
    url = url + "?" + request.url.query
  headers = {
    key: value
    for key, value in request.headers.items()
    if key.lower() not in {"host", "content-length", "x-vs-forwarded-by"}
  }
  if source_region:
    headers["X-VS-Forwarded-By"] = source_region
  body = await request.body()
  async with httpx.AsyncClient(verify=False, timeout=120.0) as client:
    upstream = await client.request(request.method, url, headers=headers, content=body)
  passthrough = {
    key: value
    for key, value in upstream.headers.items()
    if key.lower() not in {"content-encoding", "transfer-encoding", "content-length", "connection"}
  }
  return Response(content=upstream.content, status_code=upstream.status_code, headers=passthrough)
