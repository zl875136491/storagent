"""把已登录的控制台用户映射到虚拟存储。管理凭据只留在虚拟存储服务里。"""
from __future__ import annotations

import json
import os
from urllib.parse import quote

from fastapi import APIRouter, Depends
from fastapi.responses import JSONResponse, Response
import httpx

from src.configs.consts import ROLE_SUPERADMIN
from src.modules.auth.crud import get_admin_role, read_user_by_username
from src.modules.auth.model import User
from src.modules.public.model import Application
from src.core.auth import get_current_user

router = APIRouter()


def _config() -> tuple[str, str]:
  base = os.getenv("VS_INTERNAL_BASE_URL", "").strip().rstrip("/")
  token = os.getenv("VS_CONSOLE_TOKEN", "").strip()
  if not token:
    try:
      from src.virtual_storage.settings import get_settings
      token = get_settings().console_token
    except Exception:
      token = ""
  return base, token


async def _dispatch_internal(
  method: str,
  path: str,
  *,
  headers: dict[str, str],
  data: bytes | None = None,
  timeout: float = 60.0,
) -> tuple[int, bytes]:
  base, token = _config()
  if not token:
    return 503, json.dumps({"error_code": "CONSOLE_BRIDGE_DISABLED", "message": "控制台桥接未配置"}).encode()
  req_headers = {"X-Console-Token": token, **headers}

  if base:
    try:
      async with httpx.AsyncClient(verify=False, timeout=timeout) as client:
        upstream = await client.request(method, base + path, headers=req_headers, content=data)
      return upstream.status_code, upstream.content
    except httpx.HTTPError:
      return 503, json.dumps({"error_code": "CONSOLE_BRIDGE_UNAVAILABLE", "message": "虚拟存储服务不可用"}).encode()

  from src.virtual_storage.app import get_inprocess_vs_app, resolve_home_base_url
  from src.virtual_storage.core.database import is_initialized
  from src.virtual_storage.settings import get_settings

  try:
    vs_settings = get_settings()
  except Exception:
    return 503, json.dumps({"error_code": "CONSOLE_BRIDGE_DISABLED", "message": "虚拟存储配置未就绪"}).encode()

  if vs_settings.region != vs_settings.home_region:
    target_base = await resolve_home_base_url()
    if not target_base:
      return 503, json.dumps({"error_code": "CONSOLE_BRIDGE_UNAVAILABLE", "message": "虚拟存储归属节点不可达"}).encode()
    try:
      async with httpx.AsyncClient(verify=False, timeout=timeout) as client:
        upstream = await client.request(method, target_base + path, headers=req_headers, content=data)
      return upstream.status_code, upstream.content
    except httpx.HTTPError:
      return 503, json.dumps({"error_code": "CONSOLE_BRIDGE_UNAVAILABLE", "message": "虚拟存储服务不可用"}).encode()

  if not is_initialized():
    return 503, json.dumps({"error_code": "CONSOLE_BRIDGE_UNAVAILABLE", "message": "虚拟存储服务尚未初始化"}).encode()

  async with httpx.AsyncClient(
    transport=httpx.ASGITransport(app=get_inprocess_vs_app()),
    base_url="http://virtual-storage.internal",
    timeout=timeout,
  ) as client:
    upstream = await client.request(method, path, headers=req_headers, content=data)
  return upstream.status_code, upstream.content


async def _call(
  method: str,
  path: str,
  *,
  admin: bool,
  user: User | None,
  body: dict | None = None,
  reviewer: bool = False,
  extra_headers: dict | None = None,
) -> Response:
  headers = {
    "X-Console-Admin": "1" if admin else "0",
    "X-Console-Reviewer": "1" if reviewer or admin else "0",
    "Content-Type": "application/json",
  }
  if extra_headers:
    headers.update(extra_headers)
  if user is not None:
    headers["X-Console-User-Id"] = str(user.id)
    headers["X-Console-Username"] = user.username
  data = None if body is None else json.dumps(body).encode()
  status, payload = await _dispatch_internal(method, path, headers=headers, data=data, timeout=60.0)
  return Response(content=payload, status_code=status, media_type="application/json")


async def user_can_review(user: User) -> bool:
  if await user_is_admin(user):
    return True
  from src.core.auth import check_permissions
  from src.core.exception import CustomException
  try:
    await check_permissions(user, ["virtual_account_review"])
  except CustomException:
    return False
  return True


async def user_is_admin(user: User) -> bool:
  admin_role = await get_admin_role()
  for role in user.roles or []:
    if getattr(role, "name", None) == ROLE_SUPERADMIN or getattr(role, "is_admin", False):
      return True
    if admin_role is not None and getattr(role, "id", None) == admin_role.id:
      return True
  return False


async def virtual_account_labels() -> dict[str, str]:
  try:
    status, payload = await _dispatch_internal(
      "GET",
      "/internal/console/application-links",
      headers={},
      timeout=8.0,
    )
    if status != 200:
      return {}
    rows = json.loads(payload.decode() or "[]")
  except Exception:
    return {}
  labels = {}
  for row in rows if isinstance(rows, list) else []:
    application_id = str(row.get("application_id") or "")
    if application_id:
      labels[application_id] = str(row.get("display_name") or row.get("app_name") or "")
  return labels


@router.get("/virtual-accounts")
async def list_virtual_accounts(user: User = Depends(get_current_user)):
  return await _call("GET", "/internal/console/session", admin=await user_is_admin(user), user=user)


@router.get("/virtual-accounts/{account_id}/tenants")
async def list_account_tenants(account_id: str, user: User = Depends(get_current_user)):
  return await _call("GET", f"/internal/console/accounts/{quote(account_id)}/tenants", admin=await user_is_admin(user), user=user)


@router.post("/virtual-accounts/{account_id}/tenants")
async def create_account_tenant(account_id: str, body: dict, user: User = Depends(get_current_user)):
  return await _call("POST", f"/internal/console/accounts/{quote(account_id)}/tenants", admin=await user_is_admin(user), user=user, body=body)


@router.patch("/virtual-accounts/{account_id}/tenants/{tenant_id}")
async def update_account_tenant(account_id: str, tenant_id: str, body: dict, user: User = Depends(get_current_user)):
  path = f"/internal/console/accounts/{quote(account_id)}/tenants/{quote(tenant_id)}"
  return await _call("PATCH", path, admin=await user_is_admin(user), user=user, body=body)


@router.post("/virtual-accounts/{account_id}/tenants/{tenant_id}/{action}")
async def act_on_tenant(account_id: str, tenant_id: str, action: str, user: User = Depends(get_current_user)):
  path = f"/internal/console/accounts/{quote(account_id)}/tenants/{quote(tenant_id)}/{quote(action)}"
  return await _call("POST", path, admin=await user_is_admin(user), user=user, body={})


@router.get("/virtual-accounts/{account_id}/tenants/{tenant_id}/api-keys")
async def list_keys(account_id: str, tenant_id: str, user: User = Depends(get_current_user)):
  path = f"/internal/console/accounts/{quote(account_id)}/tenants/{quote(tenant_id)}/api-keys"
  return await _call("GET", path, admin=await user_is_admin(user), user=user)


@router.post("/virtual-accounts/{account_id}/tenants/{tenant_id}/api-keys")
async def issue_key(account_id: str, tenant_id: str, body: dict, user: User = Depends(get_current_user)):
  path = f"/internal/console/accounts/{quote(account_id)}/tenants/{quote(tenant_id)}/api-keys"
  return await _call("POST", path, admin=await user_is_admin(user), user=user, body=body)


@router.delete("/virtual-accounts/{account_id}/tenants/{tenant_id}/api-keys/{key_id}")
async def revoke_key(account_id: str, tenant_id: str, key_id: str, user: User = Depends(get_current_user)):
  path = f"/internal/console/accounts/{quote(account_id)}/tenants/{quote(tenant_id)}/api-keys/{quote(key_id)}"
  return await _call("DELETE", path, admin=await user_is_admin(user), user=user)


@router.get("/virtual-accounts/{account_id}/operations/{operation_id}")
async def read_operation(account_id: str, operation_id: str, user: User = Depends(get_current_user)):
  path = f"/internal/console/accounts/{quote(account_id)}/operations/{quote(operation_id)}"
  return await _call("GET", path, admin=await user_is_admin(user), user=user)


@router.post("/virtual-accounts/grants")
async def create_grant(body: dict, user: User = Depends(get_current_user)):
  if not await user_is_admin(user):
    return JSONResponse(status_code=403, content={"error_code": "CONSOLE_FORBIDDEN", "message": "只有管理员可以授权虚拟账号"})
  target = await read_user_by_username(str(body.get("username") or "").strip())
  if target is None:
    return JSONResponse(status_code=404, content={"error_code": "USER_NOT_FOUND", "message": "用户不存在"})
  return await _call("POST", "/internal/console/grants", admin=True, user=user, body={
    "user_id": str(target.id),
    "username": target.username,
    "account_id": str(body.get("account_id") or ""),
  })


@router.delete("/virtual-accounts/grants")
async def delete_grant(body: dict, user: User = Depends(get_current_user)):
  if not await user_is_admin(user):
    return JSONResponse(status_code=403, content={"error_code": "CONSOLE_FORBIDDEN", "message": "只有管理员可以取消授权"})
  target = await read_user_by_username(str(body.get("username") or "").strip())
  if target is None:
    return JSONResponse(status_code=404, content={"error_code": "USER_NOT_FOUND", "message": "用户不存在"})
  return await _call("DELETE", "/internal/console/grants", admin=True, user=user, body={
    "user_id": str(target.id),
    "account_id": str(body.get("account_id") or ""),
  })


def _match_headers(if_match: str | None, idempotency_key: str | None) -> dict:
  headers = {}
  if if_match is not None and if_match != "":
    headers["If-Match"] = if_match
  if idempotency_key:
    headers["Idempotency-Key"] = idempotency_key
  return headers


def _revision_match(body: dict | None) -> dict:
  """保留修订号 0。缺少修订号时不发送 If-Match，由服务端拒绝而不是当成 0。"""
  payload = body or {}
  if "revision" not in payload or payload.get("revision") is None:
    return _match_headers(None, None)
  return _match_headers(str(payload.get("revision")), None)


@router.post("/virtual-account-applications")
async def create_virtual_account_application(body: dict, user: User = Depends(get_current_user)):
  return await _call(
    "POST",
    "/internal/console/applications",
    admin=await user_is_admin(user),
    reviewer=await user_can_review(user),
    user=user,
    body=body,
    extra_headers=_match_headers(None, str(body.get("idempotency_key") or "")),
  )


@router.get("/virtual-account-applications")
async def list_virtual_account_applications(
  mine: int = 1,
  page: int = 1,
  page_size: int = 20,
  user: User = Depends(get_current_user),
):
  reviewer = await user_can_review(user)
  return await _call(
    "GET",
    f"/internal/console/applications?mine={1 if mine else 0}&page={page}&page_size={page_size}",
    admin=await user_is_admin(user),
    reviewer=reviewer,
    user=user,
  )


@router.get("/virtual-account-applications/{application_id}")
async def read_virtual_account_application(application_id: str, user: User = Depends(get_current_user)):
  return await _call(
    "GET",
    f"/internal/console/applications/{quote(application_id)}",
    admin=await user_is_admin(user),
    reviewer=await user_can_review(user),
    user=user,
  )


@router.post("/virtual-account-applications/{application_id}/withdraw")
async def withdraw_virtual_account_application(application_id: str, body: dict, user: User = Depends(get_current_user)):
  return await _call(
    "POST",
    f"/internal/console/applications/{quote(application_id)}/withdraw",
    admin=await user_is_admin(user),
    user=user,
    body=body or {},
    extra_headers=_match_headers(str(body.get("revision") or ""), None),
  )


@router.post("/virtual-account-applications/{application_id}/approve")
async def approve_virtual_account_application(application_id: str, body: dict, user: User = Depends(get_current_user)):
  if not await user_can_review(user):
    return JSONResponse(status_code=403, content={"error_code": "CONSOLE_FORBIDDEN", "message": "没有虚拟账号审核权限"})
  return await _call(
    "POST",
    f"/internal/console/applications/{quote(application_id)}/approve",
    admin=await user_is_admin(user),
    reviewer=True,
    user=user,
    body=body,
    extra_headers=_match_headers(str(body.get("revision") or ""), None),
  )


@router.post("/virtual-account-applications/{application_id}/reject")
async def reject_virtual_account_application(application_id: str, body: dict, user: User = Depends(get_current_user)):
  if not await user_can_review(user):
    return JSONResponse(status_code=403, content={"error_code": "CONSOLE_FORBIDDEN", "message": "没有虚拟账号审核权限"})
  return await _call(
    "POST",
    f"/internal/console/applications/{quote(application_id)}/reject",
    admin=await user_is_admin(user),
    reviewer=True,
    user=user,
    body=body,
    extra_headers=_match_headers(str(body.get("revision") or ""), None),
  )


@router.post("/virtual-account-applications/{application_id}/advance")
async def advance_virtual_account_application(application_id: str, user: User = Depends(get_current_user)):
  return await _call(
    "POST",
    f"/internal/console/applications/{quote(application_id)}/advance",
    admin=await user_is_admin(user),
    reviewer=await user_can_review(user),
    user=user,
    body={},
  )


@router.post("/virtual-account-applications/{application_id}/retry-init")
async def retry_virtual_account_application(application_id: str, user: User = Depends(get_current_user)):
  return await _call(
    "POST",
    f"/internal/console/applications/{quote(application_id)}/retry-init",
    admin=await user_is_admin(user),
    user=user,
    body={},
  )


@router.post("/virtual-accounts/{public_id}/secret-delivery")
async def deliver_virtual_account_secret(public_id: str, user: User = Depends(get_current_user)):
  return await _call(
    "POST",
    f"/internal/console/accounts/{quote(public_id)}/secret-delivery",
    admin=await user_is_admin(user),
    user=user,
    body={},
  )


@router.post("/virtual-accounts/{public_id}/rotate-secret")
async def rotate_virtual_account_secret(public_id: str, body: dict, user: User = Depends(get_current_user)):
  return await _call(
    "POST",
    f"/internal/console/accounts/{quote(public_id)}/rotate-secret",
    admin=await user_is_admin(user),
    user=user,
    body=body or {},
    extra_headers=_revision_match(body or {}),
  )


@router.put("/virtual-accounts/{account_id}/application")
async def link_application(account_id: str, body: dict, user: User = Depends(get_current_user)):
  if not await user_is_admin(user):
    return JSONResponse(status_code=403, content={"error_code": "CONSOLE_FORBIDDEN", "message": "只有管理员可以关联应用"})
  application_id = str(body.get("application_id") or "").strip()
  if application_id:
    try:
      application = await Application.get(application_id)
    except Exception:
      application = None
    if application is None:
      return JSONResponse(status_code=404, content={"error_code": "APPLICATION_NOT_FOUND", "message": "应用不存在"})
  return await _call(
    "PUT",
    f"/internal/console/accounts/{quote(account_id)}/application",
    admin=True,
    user=user,
    body={"application_id": application_id},
  )


@router.patch("/virtual-accounts/{account_id}/quota")
async def adjust_virtual_account_quota(account_id: str, body: dict, user: User = Depends(get_current_user)):
  if not await user_is_admin(user):
    return JSONResponse(status_code=403, content={"error_code": "CONSOLE_FORBIDDEN", "message": "只有管理员可以调整虚拟账号配额"})
  payload = body or {}
  return await _call(
    "PATCH",
    f"/internal/console/accounts/{quote(account_id)}/quota",
    admin=True,
    user=user,
    body=payload,
    extra_headers=_revision_match(payload),
  )
