"""按接入步骤通过 OAuth2 鉴权打一轮隔离租户。结果不含凭据或令牌明文。"""
from __future__ import annotations

import base64
import hashlib
import json
import os
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path

CTX = ssl._create_unverified_context()
A = os.environ.get("VS_BASE_URL", "https://10.32.12.110:8443").rstrip("/")
B = os.environ.get("VS_PEER_URL", "https://10.32.12.111:8443").rstrip("/")
APP = (os.environ.get("VS_CLIENT_ID") or os.environ.get("VS_PUBLIC_ACCOUNT_ID") or "apps").strip()
CLIENT_SECRET = os.environ["VS_CLIENT_SECRET"].strip()
RUN = "guide" + uuid.uuid4().hex[:10]
steps: list[dict] = []


def record(name: str, ok: bool, detail: str) -> None:
  steps.append({"name": name, "ok": bool(ok), "detail": detail})
  print(("PASS" if ok else "FAIL"), name, detail)


def call(base: str, method: str, path: str, body=None, headers=None, raw=None):
  data = raw if raw is not None else (None if body is None else json.dumps(body).encode())
  req = urllib.request.Request(base + path, data=data, headers=headers or {}, method=method)
  try:
    with urllib.request.urlopen(req, context=CTX, timeout=40) as res:
      payload = res.read()
      return res.status, dict(res.headers), payload
  except urllib.error.HTTPError as exc:
    return exc.code, dict(exc.headers), exc.read()
  except Exception as exc:
    return 0, {}, str(exc).encode()


def _basic_header(client_id: str, client_secret: str) -> str:
  raw = f"{urllib.parse.quote(client_id, safe='')}:{urllib.parse.quote(client_secret, safe='')}".encode("utf-8")
  return "Basic " + base64.b64encode(raw).decode("ascii")


def oauth_form(base: str, form: dict[str, str], client_id: str, client_secret: str):
  encoded = urllib.parse.urlencode(form).encode("utf-8")
  headers = {
    "Authorization": _basic_header(client_id, client_secret),
    "Content-Type": "application/x-www-form-urlencoded",
  }
  status, hdrs, payload = call(base, "POST", "/oauth2/token" if form.get("grant_type") == "client_credentials" else "/oauth2/refresh", headers=headers, raw=encoded)
  try:
    parsed = json.loads(payload.decode() or "{}")
  except Exception:
    parsed = {"_raw": payload[:120].decode("utf-8", "replace")}
  return status, parsed


def mgmt(base: str, method: str, path: str, token: str, body=None, extra=None):
  headers = {"Authorization": "Bearer " + token, "Content-Type": "application/json"}
  if extra:
    headers.update(extra)
  status, _hdrs, payload = call(base, method, path, body=body, headers=headers)
  try:
    parsed = json.loads(payload.decode() or "{}")
  except Exception:
    parsed = {"_raw": payload[:120].decode("utf-8", "replace")}
  return status, parsed


def tenant_call(base: str, method: str, path: str, key: str, body=None, raw=None, extra=None):
  headers = {"X-API-Key": key}
  if extra:
    headers.update(extra)
  if body is not None:
    headers["Content-Type"] = "application/json"
  status, hdrs, payload = call(base, method, path, body=body, raw=raw, headers=headers)
  return status, hdrs, payload


def main() -> None:
  status, _, payload = call(A, "GET", "/ready")
  record("a_ready", status == 200 and b"virtual-storage" in payload, f"status={status}")
  status, _, payload = call(B, "GET", "/ready")
  record("b_ready", status == 200 and b"nuc-docker-b" in payload, payload[:80].decode("utf-8", "replace"))
  try:
    urllib.request.urlopen(A.replace("https://", "http://", 1) + "/ready", timeout=5)
    record("http_8443_rejected", False, "http succeeded")
  except Exception as exc:
    record("http_8443_rejected", True, type(exc).__name__)

  tok_status, tok = oauth_form(A, {"grant_type": "client_credentials"}, APP, CLIENT_SECRET)
  access_token = str(tok.get("access_token") or "")
  refresh_token = str(tok.get("refresh_token") or "")
  record(
    "oauth2_token",
    tok_status == 200 and tok.get("token_type") == "Bearer" and bool(access_token) and bool(refresh_token),
    f"status={tok_status} expires_in={tok.get('expires_in')}",
  )

  ref_status, refreshed = oauth_form(
    A,
    {"grant_type": "refresh_token", "refresh_token": refresh_token},
    APP,
    CLIENT_SECRET,
  )
  new_access = str(refreshed.get("access_token") or "")
  new_refresh = str(refreshed.get("refresh_token") or "")
  reuse_status, reuse_body = oauth_form(
    A,
    {"grant_type": "refresh_token", "refresh_token": refresh_token},
    APP,
    CLIENT_SECRET,
  )
  record(
    "oauth2_refresh_rotates",
    ref_status == 200 and bool(new_access) and bool(new_refresh) and new_refresh != refresh_token and reuse_status == 400 and reuse_body.get("error") == "invalid_grant",
    f"refresh={ref_status} reuse={reuse_status}",
  )
  if new_access:
    access_token = new_access

  raw_secret_bearer, raw_secret_body = mgmt(A, "GET", f"/api/virtual-storage/v1/accounts/{APP}", CLIENT_SECRET)
  record(
    "raw_secret_not_bearer",
    raw_secret_bearer == 401 and raw_secret_body.get("error_code") == "INVALID_CREDENTIAL",
    f"status={raw_secret_bearer} code={raw_secret_body.get('error_code')}",
  )

  status, account = mgmt(A, "GET", f"/api/virtual-storage/v1/accounts/{APP}", access_token)
  record(
    "account",
    status == 200 and "api_key" not in json.dumps(account) and "client_secret" not in json.dumps(account),
    f"status={status} bytes={account.get('quota_bytes_total')} objects={account.get('quota_objects_total')}",
  )
  status_b, account_b = mgmt(B, "GET", f"/api/virtual-storage/v1/accounts/{APP}", access_token)
  record("b_forwards_account", status_b == 200 and account_b.get("account_id") == account.get("account_id"), f"status={status_b}")

  external = f"ext-{RUN}"
  logical = f"name-{RUN}"
  idem = f"idem-{RUN}"
  created_status, created = mgmt(A, "POST", f"/api/virtual-storage/v1/accounts/{APP}/tenants", access_token, {
    "external_tenant_id": external,
    "logical_name": logical,
    "quota_bytes": 1048576,
    "quota_objects": 20,
  }, {"Idempotency-Key": idem})
  key = created.get("api_key") or ""
  tenant_id = created.get("tenant_id") or ""
  record(
    "create",
    created_status == 200 and created.get("plaintext_available") is True and key.startswith("vst_") and created.get("external_tenant_id") == external,
    f"status={created_status} plain={created.get('plaintext_available')}",
  )
  replay_status, replay = mgmt(A, "POST", f"/api/virtual-storage/v1/accounts/{APP}/tenants", access_token, {
    "external_tenant_id": external,
    "logical_name": logical,
    "quota_bytes": 1048576,
    "quota_objects": 20,
  }, {"Idempotency-Key": idem})
  record("replay", replay_status == 200 and replay.get("api_key") == key, f"status={replay_status}")
  conflict_status, conflict = mgmt(A, "POST", f"/api/virtual-storage/v1/accounts/{APP}/tenants", access_token, {
    "external_tenant_id": external,
    "logical_name": logical + "-other",
    "quota_bytes": 1048576,
    "quota_objects": 20,
  }, {"Idempotency-Key": idem})
  record("idempotency_conflict", conflict_status == 409 and conflict.get("error_code") == "IDEMPOTENCY_MISMATCH", f"status={conflict_status} code={conflict.get('error_code')}")
  listed_status, listed = mgmt(A, "GET", f"/api/virtual-storage/v1/accounts/{APP}/tenants", access_token)
  listed_hit = next((item for item in listed if isinstance(listed, list) and item.get("tenant_id") == tenant_id), None)
  record("list_hides_plaintext", listed_status == 200 and listed_hit is not None and "api_key" not in json.dumps(listed_hit), f"status={listed_status}")

  bad_status, bad = mgmt(A, "GET", f"/api/virtual-storage/v1/accounts/{APP}", "not-a-real-token")
  record("bad_mgmt", bad_status == 401, f"status={bad_status} code={bad.get('error_code')}")

  payload = b"guide-object-v1"
  digest = hashlib.sha256(payload).hexdigest()
  up_status, _, up_raw = tenant_call(A, "POST", f"/api/virtual-storage/v1/tenants/{tenant_id}/uploads", key, {
    "object_key": f"docs/{RUN}.txt",
    "size_bytes": len(payload),
    "content_type": "text/plain",
  })
  upload = json.loads(up_raw.decode() or "{}")
  record("init_upload", up_status == 200 and upload.get("state") == "uploading", f"status={up_status} state={upload.get('state')}")
  bad_sum, _, _ = tenant_call(A, "PUT", f"/api/virtual-storage/v1/tenants/{tenant_id}/uploads/{upload.get('upload_id')}/parts/1", key, raw=payload, extra={"X-Content-SHA256": "00" * 32})
  record("bad_checksum", bad_sum == 409, f"status={bad_sum}")
  part_status, _, part_raw = tenant_call(A, "PUT", f"/api/virtual-storage/v1/tenants/{tenant_id}/uploads/{upload.get('upload_id')}/parts/1", key, raw=payload, extra={"X-Content-SHA256": digest})
  part = json.loads(part_raw.decode() or "{}")
  record("put_part", part_status == 200 and part.get("size") == len(payload), f"status={part_status}")
  view_status, _, view_raw = tenant_call(A, "GET", f"/api/virtual-storage/v1/tenants/{tenant_id}/uploads/{upload.get('upload_id')}", key)
  view = json.loads(view_raw.decode() or "{}")
  record("list_parts", view_status == 200 and view.get("confirmed_parts", [{}])[0].get("part_number") == 1, f"status={view_status}")
  done_status, _, done_raw = tenant_call(A, "POST", f"/api/virtual-storage/v1/tenants/{tenant_id}/uploads/{upload.get('upload_id')}/complete", key, {})
  record("complete_202", done_status == 202, f"status={done_status} body={done_raw[:80].decode('utf-8','replace')}")
  final = {}
  for _ in range(20):
    view_status, _, view_raw = tenant_call(A, "GET", f"/api/virtual-storage/v1/tenants/{tenant_id}/uploads/{upload.get('upload_id')}", key)
    final = json.loads(view_raw.decode() or "{}")
    if final.get("state") in {"completed", "aborted"}:
      break
    time.sleep(1)
  record("worker_complete", final.get("state") == "completed", f"state={final.get('state')}")
  object_id = final.get("object_id") or ""
  get_status, _get_headers, get_body = tenant_call(A, "GET", f"/api/virtual-storage/v1/tenants/{tenant_id}/objects/{object_id}/content", key)
  record("download", get_status == 200 and get_body == payload, f"status={get_status} len={len(get_body)}")
  range_status, range_headers, range_body = tenant_call(A, "GET", f"/api/virtual-storage/v1/tenants/{tenant_id}/objects/{object_id}/content", key, extra={"Range": "bytes=0-4"})
  record("range", range_status == 206 and range_body == payload[:5], f"status={range_status} cr={range_headers.get('Content-Range')}")
  list_status, _, list_raw = tenant_call(A, "GET", f"/api/virtual-storage/v1/tenants/{tenant_id}/objects?prefix=docs/", key)
  objects = json.loads(list_raw.decode() or "{}")
  record("list_active", list_status == 200 and any(item.get("object_id") == object_id for item in objects.get("objects", [])), f"status={list_status} n={len(objects.get('objects', []))}")

  zero_status, _, zero_raw = tenant_call(A, "POST", f"/api/virtual-storage/v1/tenants/{tenant_id}/uploads", key, {"object_key": f"docs/{RUN}-empty.txt", "size_bytes": 0, "content_type": "text/plain"})
  zero = json.loads(zero_raw.decode() or "{}")
  zero_get, _, zero_body = tenant_call(A, "GET", f"/api/virtual-storage/v1/tenants/{tenant_id}/objects/{zero.get('object_id')}/content", key)
  record("zero_byte", zero_status == 200 and zero_get == 200 and zero_body == b"", f"init={zero_status} state={zero.get('state')} get={zero_get}")

  abort_status, _, abort_raw = tenant_call(A, "POST", f"/api/virtual-storage/v1/tenants/{tenant_id}/uploads", key, {"object_key": f"docs/{RUN}-abort.txt", "size_bytes": 4, "content_type": "text/plain"})
  abort_upload = json.loads(abort_raw.decode() or "{}")
  abort_done, _, _ = tenant_call(A, "DELETE", f"/api/virtual-storage/v1/tenants/{tenant_id}/uploads/{abort_upload.get('upload_id')}", key)
  record("abort_accepted", abort_done == 200, f"status={abort_done}")

  del_status, _, del_raw = tenant_call(A, "DELETE", f"/api/virtual-storage/v1/tenants/{tenant_id}/objects/{object_id}", key)
  deleted = json.loads(del_raw.decode() or "{}")
  hidden_status, _, hidden_raw = tenant_call(A, "GET", f"/api/virtual-storage/v1/tenants/{tenant_id}/objects", key)
  hidden = json.loads(hidden_raw.decode() or "{}")
  record("soft_delete_hides", del_status == 200 and deleted.get("state") == "soft_deleted" and all(item.get("object_id") != object_id for item in hidden.get("objects", [])), f"status={del_status} state={deleted.get('state')}")
  restore_status, _, restore_raw = tenant_call(A, "POST", f"/api/virtual-storage/v1/tenants/{tenant_id}/objects/{object_id}/restore", key, {})
  restored = json.loads(restore_raw.decode() or "{}")
  record("restore", restore_status == 200 and restored.get("state") == "active", f"status={restore_status}")

  other_status, _, _ = tenant_call(A, "GET", f"/api/virtual-storage/v1/tenants/tn_does_not_exist/objects/{object_id}/content", key)
  record("other_tenant_rejected", other_status in {401, 404}, f"status={other_status}")
  mgmt_as_key, _, _ = tenant_call(A, "GET", f"/api/virtual-storage/v1/tenants/{tenant_id}/objects", access_token)
  record("access_token_not_tenant_key", mgmt_as_key == 401, f"status={mgmt_as_key}")

  current_status, current = mgmt(A, "GET", f"/api/virtual-storage/v1/accounts/{APP}/tenants/{tenant_id}", access_token)
  patch_status, _patched = mgmt(A, "PATCH", f"/api/virtual-storage/v1/accounts/{APP}/tenants/{tenant_id}", access_token, {
    "quota_bytes": current.get("quota_bytes_total"),
    "quota_objects": int(current.get("quota_objects_total") or 0) + 1,
  }, {"If-Match": str(current.get("revision"))})
  stale_status, stale = mgmt(A, "PATCH", f"/api/virtual-storage/v1/accounts/{APP}/tenants/{tenant_id}", access_token, {
    "quota_bytes": current.get("quota_bytes_total"),
    "quota_objects": int(current.get("quota_objects_total") or 0) + 2,
  }, {"If-Match": str(current.get("revision"))})
  record("if_match", patch_status == 200 and stale_status == 412 and stale.get("error_code") == "PRECONDITION_FAILED", f"patch={patch_status} stale={stale_status}")

  freeze_status, frozen = mgmt(A, "POST", f"/api/virtual-storage/v1/accounts/{APP}/tenants/{tenant_id}/freeze", access_token)
  blocked, _, _ = tenant_call(A, "POST", f"/api/virtual-storage/v1/tenants/{tenant_id}/uploads", key, {"object_key": "x", "size_bytes": 1})
  record("freeze", freeze_status == 200 and frozen.get("state") == "frozen" and blocked == 403, f"freeze={freeze_status} upload={blocked}")
  thaw_status, thawed = mgmt(A, "POST", f"/api/virtual-storage/v1/accounts/{APP}/tenants/{tenant_id}/unfreeze", access_token)
  record("unfreeze", thaw_status == 200 and thawed.get("state") == "active", f"status={thaw_status}")

  rotate_status, rotated = mgmt(A, "POST", f"/api/virtual-storage/v1/accounts/{APP}/tenants/{tenant_id}/api-keys", access_token, {}, {"Idempotency-Key": f"rot-{RUN}"})
  new_key = rotated.get("api_key") or ""
  old_use, _, _ = tenant_call(A, "GET", f"/api/virtual-storage/v1/tenants/{tenant_id}/objects", key)
  new_use, _, _ = tenant_call(A, "GET", f"/api/virtual-storage/v1/tenants/{tenant_id}/objects", new_key)
  record("rotate", rotate_status == 200 and new_key.startswith("vst_") and new_key != key and old_use == 200 and new_use == 200, f"status={rotate_status}")
  revoke_status, revoked = mgmt(A, "DELETE", f"/api/virtual-storage/v1/accounts/{APP}/tenants/{tenant_id}/api-keys/{rotated.get('key_id')}", access_token)
  revoked_use, _, _ = tenant_call(A, "GET", f"/api/virtual-storage/v1/tenants/{tenant_id}/objects", new_key)
  record("revoke", revoke_status == 200 and revoked.get("enabled") is False and revoked_use == 401, f"revoke={revoke_status} use={revoked_use}")

  retire_status, retiring = mgmt(A, "POST", f"/api/virtual-storage/v1/accounts/{APP}/tenants/{tenant_id}/retire", access_token)
  cancel_status, cancelled = mgmt(A, "POST", f"/api/virtual-storage/v1/accounts/{APP}/tenants/{tenant_id}/cancel-retire", access_token)
  record("retire_then_cancel", retire_status == 200 and cancel_status == 200 and cancelled.get("state") == "frozen", f"retire={retire_status} cancel={cancel_status} state={cancelled.get('state')} op={retiring.get('state')}")
  again_status, again = mgmt(A, "POST", f"/api/virtual-storage/v1/accounts/{APP}/tenants/{tenant_id}/retire", access_token)
  op_id = again.get("operation_id")
  op_state = ""
  if op_id:
    for _ in range(15):
      _op_status, op = mgmt(A, "GET", f"/api/virtual-storage/v1/accounts/{APP}/operations/{op_id}", access_token)
      op_state = op.get("state", "")
      if op_state in {"succeeded", "cancelled"}:
        break
      time.sleep(1)
  record("retire_operation", again_status == 200 and op_state in {"succeeded", "running", "cancelled", ""}, f"status={again_status} op={op_state}")

  summary = {
    "run": RUN,
    "auth_mode": "oauth2_client_credentials",
    "app_name": APP,
    "tenant_id": tenant_id,
    "external_tenant_id": external,
    "account_quota_bytes": account.get("quota_bytes_total"),
    "account_quota_objects": account.get("quota_objects_total"),
    "home_region": account.get("home_region"),
    "steps": steps,
    "pass": sum(1 for item in steps if item["ok"]),
    "fail": sum(1 for item in steps if not item["ok"]),
  }
  Path("/tmp/apps-guide-verify.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2))
  print("TOTAL", summary["pass"], summary["fail"])


if __name__ == "__main__":
  main()
