from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest
import requests
from pydantic import ValidationError

from src.core import auth
from src.core import sync as sync_module
from src.core.exception import CustomException, ErrorDesc
from src.modules.auth import oa, schema
from src.modules.auth import service as auth_service


def test_password_pair_normalizes_itcode_and_requires_confirmation():
  payload = schema.PasswordPairRequest(
    username=" ZhangLe ",
    password="NCzl5000.",
    confirm_password="NCzl5000.",
  )
  assert payload.username == "zhangle"

  with pytest.raises(ValidationError):
    schema.PasswordPairRequest(
      username="zhangle",
      password="NCzl5000.",
      confirm_password="different1",
    )


def test_login_link_url_encodes_values(monkeypatch):
  monkeypatch.setattr(oa.settings, "FRONT_URL", "https://stor.1oa.com.cn/")
  link = oa.build_login_link("user.name", "a+b/c=")
  assert link == (
    "https://stor.1oa.com.cn/login_by_code?"
    "username=user.name&code=a%2Bb%2Fc%3D"
  )


@pytest.mark.asyncio
async def test_agenda_message_posts_v1_gquan_json_with_bearer_token(monkeypatch):
  captured = {}

  def post(**kwargs):
    captured.update(kwargs)
    return SimpleNamespace(status_code=200, json=lambda: {"data": {"status": "ok"}})

  monkeypatch.setattr(oa.settings, "SPRINGBOARD_API_BASE_URL", "https://one.example.test/springboard/api/v1/")
  monkeypatch.setattr(oa.settings, "SPRINGBOARD_SAT_TOKEN", "sat_test_token")
  monkeypatch.setattr(oa.requests, "post", post)

  result = await oa.send_agenda_message(
    "Employee-0042",
    "Storage request approved",
    "Your storage request is ready.",
    "https://stor.example.test/applications/request-42",
    retries=1,
  )

  assert result == oa.OADeliveryResult("sent")
  assert captured == {
    "url": "https://one.example.test/springboard/api/v1/integrations/gquan/app",
    "headers": {
      "Authorization": "Bearer sat_test_token",
      "Content-Type": "application/json",
    },
    "json": {
      "to": ["employee-0042"],
      "title": "Storage request approved",
      "desc": "Your storage request is ready.",
      "url": "https://stor.example.test/applications/request-42",
      "msg_type": "AGENDA",
    },
    "timeout": 10,
  }
  assert "content" not in captured["json"]
  assert "content_or_url" not in captured["json"]


@pytest.mark.asyncio
async def test_agenda_message_retries_on_5xx_and_honors_retry_count(monkeypatch):
  responses = iter((503, 200))
  sleeps = []

  def post(**_kwargs):
    return SimpleNamespace(status_code=next(responses), json=lambda: {"data": {"status": "ok"}})

  async def sleep(delay):
    sleeps.append(delay)

  monkeypatch.setattr(oa.settings, "SPRINGBOARD_SAT_TOKEN", "sat_test_token")
  monkeypatch.setattr(oa.requests, "post", post)
  monkeypatch.setattr(oa.asyncio, "sleep", sleep)

  result = await oa.send_agenda_message(
    "approver-id",
    "Approval needed",
    "Please review this request.",
    "https://stor.example.test/applications/request-43",
    retries=2,
  )

  assert result.status == "sent"
  assert sleeps == [1]


@pytest.mark.asyncio
@pytest.mark.parametrize("status_code", [400, 401, 403, 422, 429])
async def test_agenda_message_does_not_retry_on_4xx_or_429(monkeypatch, status_code):
  calls = 0

  def post(**_kwargs):
    nonlocal calls
    calls += 1
    return SimpleNamespace(
      status_code=status_code,
      json=lambda: {"error": {"code": "rejected", "message": "stop"}},
    )

  monkeypatch.setattr(oa.settings, "SPRINGBOARD_SAT_TOKEN", "sat_test_token")
  monkeypatch.setattr(oa.requests, "post", post)

  result = await oa.send_agenda_message(
    "approver-id",
    "Approval needed",
    "Please review this request.",
    "https://stor.example.test/applications/request-43",
    retries=3,
  )

  assert calls == 1
  assert result.status == "failed"
  assert result.accepted is False
  assert f"HTTP {status_code}" in result.detail


@pytest.mark.asyncio
async def test_oa_auth_message_sends_login_link_via_v1_gquan_api(monkeypatch):
  captured = {}

  def post(**kwargs):
    captured.update(kwargs)
    return SimpleNamespace(status_code=200, json=lambda: {"data": {"status": "ok"}})

  monkeypatch.setattr(oa.settings, "SPRINGBOARD_API_BASE_URL", "https://one.example.test/springboard/api/v1")
  monkeypatch.setattr(oa.settings, "SPRINGBOARD_SAT_TOKEN", "sat_test_token")
  monkeypatch.setattr(oa.settings, "FRONT_URL", "https://stor.example.test/")
  monkeypatch.setattr(oa.settings, "OA_AUTH_SEND_RETRIES", 1)
  monkeypatch.setattr(oa.requests, "post", post)

  result = await oa.send_oa_auth_message(
    "User.Name",
    "Sign in",
    "Use this one-time link.",
    "a+b/c=",
  )

  assert result.status == "sent"
  assert captured == {
    "url": "https://one.example.test/springboard/api/v1/integrations/gquan/app",
    "headers": {
      "Authorization": "Bearer sat_test_token",
      "Content-Type": "application/json",
    },
    "json": {
      "to": ["user.name"],
      "title": "Sign in",
      "desc": "Use this one-time link.",
      "url": (
        "https://stor.example.test/login_by_code?"
        "username=User.Name&code=a%2Bb%2Fc%3D"
      ),
      "msg_type": "AGENDA",
    },
    "timeout": 10,
  }


@pytest.mark.asyncio
async def test_oa_delivery_timeout_keeps_link_valid(monkeypatch):
  def timeout(*_args, **_kwargs):
    raise requests.Timeout("response lost")

  monkeypatch.setattr(oa.settings, "SPRINGBOARD_SAT_TOKEN", "sat_test_token")
  monkeypatch.setattr(oa, "_send_once", timeout)
  monkeypatch.setattr(oa.settings, "OA_AUTH_SEND_RETRIES", 1)
  result = await oa.send_oa_auth_message("zhangle", "title", "content", "code")
  assert result.status == "unknown"
  assert result.accepted is True


@pytest.mark.asyncio
async def test_send_mail_message_posts_v1_mail_json_and_no_429_retry(monkeypatch):
  captured = {}
  calls = 0

  def post(**kwargs):
    nonlocal calls
    calls += 1
    captured.update(kwargs)
    return SimpleNamespace(status_code=200, json=lambda: {"data": {"status": "ok"}})

  monkeypatch.setattr(oa.settings, "SPRINGBOARD_API_BASE_URL", "https://one.example.test/springboard/api/v1")
  monkeypatch.setattr(oa.settings, "SPRINGBOARD_SAT_TOKEN", "sat_test_token")
  monkeypatch.setattr(oa.requests, "post", post)

  result = await oa.send_mail_message(
    ["Zhang.San@sugon.com"],
    subject="审批提醒",
    html_content="<p>请登录系统处理。</p>",
    files=[{"name": "notice.txt", "data": "SGVsbG8="}],
    retries=3,
  )

  assert result == oa.OADeliveryResult("sent")
  assert calls == 1
  assert captured == {
    "url": "https://one.example.test/springboard/api/v1/integrations/mail/app",
    "headers": {
      "Authorization": "Bearer sat_test_token",
      "Content-Type": "application/json",
    },
    "json": {
      "to": ["zhang.san@sugon.com"],
      "subject": "审批提醒",
      "html_content": "<p>请登录系统处理。</p>",
      "files": [{"name": "notice.txt", "data": "SGVsbG8="}],
    },
    "timeout": 10,
  }

  def rate_limited(**_kwargs):
    nonlocal calls
    calls += 1
    return SimpleNamespace(status_code=429, json=lambda: {"code": "quota_exceeded"})

  calls = 0
  monkeypatch.setattr(oa.requests, "post", rate_limited)
  rl_result = await oa.send_mail_message("zhang.san@sugon.com", content="hi", retries=3)
  assert calls == 1
  assert rl_result.status == "failed"


@pytest.mark.asyncio
async def test_registration_requires_directory_identity_before_challenge(monkeypatch):
  captured = {}

  async def no_user(_username):
    return None

  async def directory(_username):
    return {"user_info": {"l": "张乐"}}

  async def request_challenge(**kwargs):
    captured.update(kwargs)
    return {"message": "sent", "expires_in_seconds": 900, "delivery_status": "sent"}

  monkeypatch.setattr(auth_service.user_crud, "read_user_by_username", no_user)
  monkeypatch.setattr(auth_service, "import_user_from_springboard", directory)
  monkeypatch.setattr(auth_service, "get_password_hash", lambda _value: "bcrypt-hash")
  monkeypatch.setattr(auth_service, "_request_oa_challenge", request_challenge)

  result = await auth_service.request_registration("zhangle", "NCzl5000.")

  assert result["delivery_status"] == "sent"
  assert captured["purpose"] == auth_service.AUTH_PURPOSE_REGISTER
  assert captured["password_hash"] == "bcrypt-hash"
  assert captured["display_name"] == "张乐"


@pytest.mark.asyncio
async def test_password_reset_increments_auth_version_and_returns_new_tokens(monkeypatch):
  class FakeUser:
    username = "zhangle"
    hashed_password = "old-hash"
    auth_version = 2
    is_sync = False
    updated_at = None

    async def save(self):
      return None

  user = FakeUser()
  challenge = SimpleNamespace(
    username="zhangle",
    purpose=auth_service.AUTH_PURPOSE_PASSWORD_RESET,
    password_hash="new-hash",
  )
  published = []

  async def consume(_username, _code):
    return challenge

  async def read_user(_username):
    return user

  @asynccontextmanager
  async def identity_lock(*_args, **_kwargs):
    yield None

  async def refresh(_username):
    return user

  async def publish(target, **kwargs):
    published.append(target)
    assert kwargs["fields"] == {"auth"}

  async def tokens(username, version):
    return {"access_token": username, "refresh_token": str(version), "token_type": "bearer"}

  monkeypatch.setattr(auth_service.user_crud, "consume_auth_challenge", consume)
  monkeypatch.setattr(auth_service.user_crud, "read_user_by_username", read_user)
  monkeypatch.setattr(sync_module, "user_role_update_lock", identity_lock)
  monkeypatch.setattr(sync_module, "refresh_user_identity_from_etcd", refresh)
  monkeypatch.setattr(sync_module, "publish_user", publish)
  monkeypatch.setattr(auth_service, "create_token", tokens)
  monkeypatch.setattr("src.core.audit.audit", lambda *_args, **_kwargs: None)

  result = await auth_service.login_by_code("zhangle", "valid-code-value-123456")

  assert user.hashed_password == "new-hash"
  assert user.auth_version == 3
  assert published == [user]
  assert result["refresh_token"] == "3"


@pytest.mark.asyncio
async def test_password_reset_rolls_back_and_restores_code_when_etcd_publish_fails(
  monkeypatch,
):
  class FakeUser:
    username = "zhangle"
    hashed_password = "old-hash"
    auth_version = 2
    is_sync = False
    updated_at = None

    async def save(self):
      return None

  user = FakeUser()
  challenge = SimpleNamespace(
    username="zhangle",
    purpose=auth_service.AUTH_PURPOSE_PASSWORD_RESET,
    password_hash="new-hash",
  )
  restored = []

  @asynccontextmanager
  async def identity_lock(*_args, **_kwargs):
    yield None

  async def consume(_username, _code):
    return challenge

  async def refresh(_username):
    return user

  async def publish(*_args, **_kwargs):
    raise RuntimeError("Etcd unavailable")

  async def restore(value):
    restored.append(value)

  monkeypatch.setattr(auth_service.user_crud, "consume_auth_challenge", consume)
  monkeypatch.setattr(auth_service.user_crud, "restore_auth_challenge", restore)
  monkeypatch.setattr(sync_module, "user_role_update_lock", identity_lock)
  monkeypatch.setattr(sync_module, "refresh_user_identity_from_etcd", refresh)
  monkeypatch.setattr(sync_module, "publish_user", publish)

  with pytest.raises(CustomException) as exc_info:
    await auth_service.login_by_code("zhangle", "valid-code-value-123456")

  assert exc_info.value.code == ErrorDesc.SYNC_FAILED.code
  assert user.hashed_password == "old-hash"
  assert user.auth_version == 2
  assert restored == [challenge]


@pytest.mark.asyncio
async def test_access_token_auth_version_invalidates_old_session(monkeypatch):
  token = auth.create_access_token({"sub": "alice", "typ": "access", "ver": 1})

  async def valid(_token):
    return True

  async def read_user(_username):
    return SimpleNamespace(username="alice", auth_version=2)

  monkeypatch.setattr(auth.user_crud, "check_token_valid", valid)
  monkeypatch.setattr(auth.user_crud, "read_user_by_username", read_user)

  with pytest.raises(CustomException) as exc_info:
    await auth.get_current_user(token)
  assert exc_info.value.code == ErrorDesc.CREDENTIALS_NOT_VALID.code
