"""Springboard v1 gquan/mail delivery, including short-lived OA auth links."""
from __future__ import annotations

import asyncio
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from functools import partial
from urllib.parse import urlencode

import requests

from src.configs.configs import settings
from src.utils.logger import logger

ALLOWED_GQUAN_MSG_TYPES = ("INFO", "AGENDA", "MSG")
MAX_GQUAN_RECIPIENTS = 100
MAX_GQUAN_TITLE_LENGTH = 200
MAX_GQUAN_DESC_LENGTH = 5000
MAX_MAIL_SUBJECT_LENGTH = 200
MAX_MAIL_CONTENT_BYTES = 200 * 1024
MAX_MAIL_ATTACHMENTS = 30
MAX_MAIL_ATTACHMENT_NAME_LENGTH = 255


@dataclass(frozen=True)
class OADeliveryResult:
  status: str
  detail: str = ""

  @property
  def accepted(self) -> bool:
    return self.status in ("sent", "unknown")


def build_login_link(username: str, code: str) -> str:
  query = urlencode({"username": username, "code": code})
  return f"{settings.FRONT_URL.rstrip('/')}/login_by_code?{query}"


def _normalize_recipients(
  recipients: str | Iterable[str],
  *,
  max_count: int | None = None,
) -> list[str]:
  raw_items: list[str] = []
  if isinstance(recipients, str):
    raw_items.extend(part for part in recipients.split(","))
  else:
    for item in recipients:
      if isinstance(item, str):
        raw_items.extend(part for part in item.split(","))
      elif item is not None:
        raw_items.append(str(item))

  normalized: list[str] = []
  seen: set[str] = set()
  for raw in raw_items:
    value = raw.strip().lower()
    if not value or value in seen:
      continue
    seen.add(value)
    normalized.append(value)

  if not normalized:
    raise ValueError("收件人不能为空")
  if max_count is not None and len(normalized) > max_count:
    raise ValueError(f"收件人数量超过上限 ({max_count})")
  return normalized


def _extract_error_detail(response: requests.Response) -> str:
  status_code = response.status_code
  json_fn = getattr(response, "json", None)
  if callable(json_fn):
    try:
      body = json_fn()
    except Exception:
      body = None
    if isinstance(body, dict):
      error_obj = body.get("error") if isinstance(body.get("error"), dict) else body
      code = str(error_obj.get("code") or "").strip()
      message = str(error_obj.get("message") or error_obj.get("detail") or "").strip()
      if code and message:
        return f"HTTP {status_code} ({code}): {message}"
      if code:
        return f"HTTP {status_code} ({code})"
      if message:
        return f"HTTP {status_code}: {message}"
  return f"HTTP {status_code}"


def _parse_success_result(response: requests.Response) -> OADeliveryResult:
  json_fn = getattr(response, "json", None)
  if callable(json_fn):
    try:
      body = json_fn()
    except Exception:
      return OADeliveryResult("sent")
    if isinstance(body, dict):
      data = body.get("data")
      if isinstance(data, dict):
        status = data.get("status")
        if status is not None and str(status).lower() != "ok":
          detail = str(data.get("message") or f"status={status}")
          return OADeliveryResult("failed", detail)
  return OADeliveryResult("sent")


async def _send_with_retries(
  send_once: Callable[[], requests.Response],
  recipient_summary: str,
  *,
  retries: int | None,
  log_label: str,
  recipient_label: str = "recipients",
) -> OADeliveryResult:
  retry_count = max(
    int(settings.OA_AUTH_SEND_RETRIES if retries is None else retries),
    1,
  )
  saw_transport_error = False
  last_detail = ""
  for attempt in range(retry_count):
    if attempt:
      await asyncio.sleep(attempt)
    try:
      response = await asyncio.to_thread(send_once)
    except requests.RequestException as exc:
      saw_transport_error = True
      last_detail = str(exc)
      logger.warning(
        f"{log_label}响应状态未知 {recipient_label}={recipient_summary} "
        f"attempt={attempt + 1}: {exc}"
      )
      continue

    if response.status_code == 200:
      return _parse_success_result(response)

    last_detail = _extract_error_detail(response)
    if 400 <= response.status_code < 500:
      logger.warning(
        f"{log_label}请求被拒绝（不重试） {recipient_label}={recipient_summary} "
        f"detail={last_detail}"
      )
      return OADeliveryResult("failed", last_detail)

    logger.warning(
      f"{log_label}发送失败 {recipient_label}={recipient_summary} "
      f"attempt={attempt + 1} detail={last_detail}"
    )

  if saw_transport_error:
    return OADeliveryResult("unknown", last_detail)
  return OADeliveryResult("failed", last_detail or "Springboard 服务拒绝了消息")


def _integration_url(path: str) -> str:
  return f"{settings.SPRINGBOARD_API_BASE_URL.rstrip('/')}{path}"


def _auth_headers(sat_token: str) -> dict[str, str]:
  return {
    "Authorization": f"Bearer {sat_token}",
    "Content-Type": "application/json",
  }


def _send_gquan_once(
  recipients: list[str],
  title: str,
  description: str | None,
  url: str,
  msg_type: str,
  sat_token: str,
) -> requests.Response:
  body: dict[str, object] = {
    "to": recipients,
    "title": title,
    "url": url,
    "msg_type": msg_type,
  }
  if description:
    body["desc"] = description
  return requests.post(
    url=_integration_url("/integrations/gquan/app"),
    headers=_auth_headers(sat_token),
    json=body,
    timeout=10,
  )


def _send_once(username: str, title: str, content: str, code: str) -> requests.Response:
  sat_token = (settings.SPRINGBOARD_SAT_TOKEN or "").strip()
  return _send_gquan_once(
    _normalize_recipients(username, max_count=MAX_GQUAN_RECIPIENTS),
    title.strip()[:MAX_GQUAN_TITLE_LENGTH],
    (content or "").strip()[:MAX_GQUAN_DESC_LENGTH] or None,
    build_login_link(username, code),
    "AGENDA",
    sat_token,
  )


async def send_gquan_message(
  to: str | list[str] | tuple[str, ...],
  title: str,
  url: str,
  *,
  description: str | None = None,
  msg_type: str = "MSG",
  retries: int | None = None,
) -> OADeliveryResult:
  """Send a gquan message through Springboard v1 API using the backend sat_ token."""
  sat_token = (settings.SPRINGBOARD_SAT_TOKEN or "").strip()
  if not sat_token:
    return OADeliveryResult("failed", "SPRINGBOARD_SAT_TOKEN 未配置")

  try:
    recipients = _normalize_recipients(to, max_count=MAX_GQUAN_RECIPIENTS)
  except ValueError as exc:
    return OADeliveryResult("failed", str(exc))

  clean_title = (title or "").strip()
  if not clean_title or len(clean_title) > MAX_GQUAN_TITLE_LENGTH:
    return OADeliveryResult("failed", f"光圈标题长度必须为 1-{MAX_GQUAN_TITLE_LENGTH} 字")

  clean_url = (url or "").strip()
  if not clean_url:
    return OADeliveryResult("failed", "光圈点击目标 url 不能为空")

  clean_msg_type = (msg_type or "MSG").strip().upper()
  if clean_msg_type not in ALLOWED_GQUAN_MSG_TYPES:
    return OADeliveryResult("failed", f"不支持的光圈消息类型: {clean_msg_type}")

  clean_desc = (description or "").strip() or None
  if clean_desc is not None and len(clean_desc) > MAX_GQUAN_DESC_LENGTH:
    clean_desc = clean_desc[:MAX_GQUAN_DESC_LENGTH]

  recipient_summary = ",".join(recipients[:5])
  if len(recipients) > 5:
    recipient_summary = f"{recipient_summary} (+{len(recipients) - 5})"

  return await _send_with_retries(
    partial(
      _send_gquan_once,
      recipients,
      clean_title,
      clean_desc,
      clean_url,
      clean_msg_type,
      sat_token,
    ),
    recipient_summary,
    retries=retries,
    log_label="Springboard 光圈消息",
    recipient_label="user_id",
  )


async def send_agenda_message(
  user_id: str | list[str] | tuple[str, ...],
  title: str,
  description: str,
  content_or_url: str,
  *,
  retries: int | None = None,
) -> OADeliveryResult:
  """Send a generic OA Agenda message via Springboard v1 API."""
  return await send_gquan_message(
    user_id,
    title,
    content_or_url,
    description=description,
    msg_type="AGENDA",
    retries=retries,
  )


async def send_oa_auth_message(
  username: str,
  title: str,
  content: str,
  code: str,
) -> OADeliveryResult:
  """
  Retry the same link so a delayed response cannot invalidate a delivered code.

  A transport exception is ambiguous: the Springboard service may have accepted
  the message before the response was lost. The caller therefore keeps the local
  challenge valid and asks the user to check OA instead of issuing a new code.
  """
  sat_token = (settings.SPRINGBOARD_SAT_TOKEN or "").strip()
  if not sat_token:
    return OADeliveryResult("failed", "SPRINGBOARD_SAT_TOKEN 未配置")
  return await _send_with_retries(
    partial(_send_once, username, title, content, code),
    username,
    retries=None,
    log_label="OA 认证消息",
    recipient_label="username",
  )


def _send_mail_once(body: dict[str, object], sat_token: str) -> requests.Response:
  return requests.post(
    url=_integration_url("/integrations/mail/app"),
    headers=_auth_headers(sat_token),
    json=body,
    timeout=10,
  )


async def send_mail_message(
  to: str | list[str] | tuple[str, ...],
  *,
  subject: str | None = None,
  content: str | None = None,
  html_content: str | None = None,
  cc: str | list[str] | tuple[str, ...] | None = None,
  bcc: str | list[str] | tuple[str, ...] | None = None,
  reply_to: str | list[str] | tuple[str, ...] | None = None,
  files: list[dict[str, str]] | None = None,
  retries: int | None = None,
) -> OADeliveryResult:
  """Send an email through Springboard v1 API using the backend sat_ token."""
  sat_token = (settings.SPRINGBOARD_SAT_TOKEN or "").strip()
  if not sat_token:
    return OADeliveryResult("failed", "SPRINGBOARD_SAT_TOKEN 未配置")

  try:
    to_list = _normalize_recipients(to)
  except ValueError as exc:
    return OADeliveryResult("failed", str(exc))

  clean_content = content if isinstance(content, str) and content else None
  clean_html = html_content if isinstance(html_content, str) and html_content else None
  if clean_content is None and clean_html is None:
    return OADeliveryResult("failed", "邮件正文 content 与 html_content 至少需要提供一个")

  effective_content = clean_html if clean_html is not None else clean_content
  if len(effective_content.encode("utf-8")) > MAX_MAIL_CONTENT_BYTES:
    return OADeliveryResult("failed", "邮件正文大小超过 200 KB 上限")

  body: dict[str, object] = {"to": to_list}
  if subject is not None:
    clean_subject = subject.strip()
    if len(clean_subject) > MAX_MAIL_SUBJECT_LENGTH:
      return OADeliveryResult("failed", f"邮件主题长度不能超过 {MAX_MAIL_SUBJECT_LENGTH} 字")
    if clean_subject:
      body["subject"] = clean_subject
  if clean_content is not None:
    body["content"] = clean_content
  if clean_html is not None:
    body["html_content"] = clean_html

  for field_name, value in (("cc", cc), ("bcc", bcc), ("reply_to", reply_to)):
    if value is None:
      continue
    if isinstance(value, str) and not value.strip():
      continue
    if not isinstance(value, str) and not list(value):
      continue
    try:
      body[field_name] = _normalize_recipients(value)
    except ValueError:
      continue

  if files is not None:
    if len(files) > MAX_MAIL_ATTACHMENTS:
      return OADeliveryResult("failed", f"邮件附件数量超过上限 ({MAX_MAIL_ATTACHMENTS})")
    normalized_files: list[dict[str, str]] = []
    for item in files:
      if not isinstance(item, dict):
        return OADeliveryResult("failed", "邮件附件格式无效")
      name = str(item.get("name") or "").strip()
      data = str(item.get("data") or "").strip()
      if not name or len(name) > MAX_MAIL_ATTACHMENT_NAME_LENGTH or not data:
        return OADeliveryResult("failed", "邮件附件必须包含合法的 name 和 base64 data")
      normalized_files.append({"name": name, "data": data})
    if normalized_files:
      body["files"] = normalized_files

  recipient_summary = ",".join(to_list[:5])
  if len(to_list) > 5:
    recipient_summary = f"{recipient_summary} (+{len(to_list) - 5})"

  return await _send_with_retries(
    partial(_send_mail_once, body, sat_token),
    recipient_summary,
    retries=retries,
    log_label="Springboard 邮件",
    recipient_label="to",
  )
