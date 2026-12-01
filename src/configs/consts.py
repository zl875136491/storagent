import os

# 业务接口版本前缀。v1 起所有业务路由统一挂载在该前缀下，历史未带版本号的 `/api/*`
# 路径不再提供（其鉴权模型不安全，已被 v1 的能力令牌机制完全取代）。
API_V1_PREFIX = "/api/v1"

# v2 keeps v1 online. New versioned routes live beside their v1 counterparts
# so clients can upgrade independently instead of relying on a flag in one API.
API_V2_PREFIX = "/api/v2"

VIRTUAL_STORAGE_BUCKET_PREFIX = "vs-pool-"
DEFAULT_VIRTUAL_STORAGE_BUCKET = "vs-pool-v1"


def is_virtual_storage_bucket(bucket_name: str) -> bool:
  """Return True when a bucket belongs to virtual storage shared pools."""
  normalized = (bucket_name or "").strip().lower()
  if not normalized:
    return False
  if normalized.startswith(VIRTUAL_STORAGE_BUCKET_PREFIX):
    return True
  configured = {
    os.getenv("VS_MINIO_BUCKET", "").strip().lower(),
    os.getenv("VS_TEST_MINIO_BUCKET", "").strip().lower(),
  }
  configured.discard("")
  return normalized in configured

# 数据面能力令牌（capability token）允许的动作：仅覆盖前端可直连的两个数据面接口。
CAPABILITY_ACTION_UPLOAD_PART = "upload_part"
CAPABILITY_ACTION_DOWNLOAD = "download"

preset_permissions = {
  "system_manage": {
    "name": "系统管理",
    "description": "拥有所有的管理权限",
    "children": [
      "user_manage",
      "application_manage",
      "virtual_account_review",
      "application_quota_manage",
      "region_manage",
      "storage_operations_manage",
    ]
  },
  "user_view": {
    "name": "用户查看",
    "description": "拥有用户查看权限",
    "children": []
  },
  "user_manage": {
    "name": "用户管理",
    "description": "拥有用户管理权限",
    "children": ["user_view", "role_manage"]
  },
  "role_view": {
    "name": "角色查看",
    "description": "拥有角色查看权限",
    "children": []
  },
  "role_manage": {
    "name": "角色管理",
    "description": "拥有角色管理权限",
    "children": ["role_view"]
  },
  "application_view": {
    "name": "应用查看",
    "description": "拥有应用查看权限",
    "children": []
  },
  "application_manage": {
    "name": "应用管理",
    "description": "拥有应用管理权限",
    "children": ["application_view"]
  },
  "application_quota_manage": {
    "name": "应用配额管理",
    "description": "拥有应用存储配额管理权限",
    "children": []
  },
  "region_view": {
    "name": "区域查看",
    "description": "拥有区域查看权限",
    "children": []
  },
  "region_manage": {
    "name": "区域管理",
    "description": "拥有区域管理权限",
    "children": ["region_view"]
  },
  "storage_operations_manage": {
    "name": "存储运维管理",
    "description": "拥有复制、集群健康及运维操作权限",
    "children": []
  },
  "virtual_account_review": {
    "name": "虚拟账号审核",
    "description": "批准或拒绝虚拟账号申请，不能读取账号密钥",
    "children": []
  }
}

ROLE_USER = "用户"
ROLE_APPLICATION_ADMIN = "应用管理员"
ROLE_OPERATIONS_ADMIN = "运维管理员"
ROLE_USER_ADMIN = "用户管理员"
ROLE_SUPERADMIN = "管理员"

system_role_definitions = {
  ROLE_USER: {
    "is_admin": False,
    "permissions": ["application_view", "region_view"],
  },
  ROLE_APPLICATION_ADMIN: {
    "is_admin": False,
    "permissions": ["application_manage", "application_quota_manage"],
  },
  ROLE_OPERATIONS_ADMIN: {
    "is_admin": False,
    "permissions": ["storage_operations_manage"],
  },
  ROLE_USER_ADMIN: {
    "is_admin": False,
    "permissions": ["user_manage"],
  },
  ROLE_SUPERADMIN: {
    "is_admin": True,
    "permissions": ["system_manage"],
  },
}

preset_admin_users = [
  "zhangle"
]
