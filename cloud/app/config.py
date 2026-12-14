from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8")

    DATABASE_URL: str
    SECRET_KEY: str
    ALGORITHM: str = "HS256"
    ACCESS_TOKEN_EXPIRE_MINUTES: int = 60 * 24 * 7  # 会员 Token：7 天
    ADMIN_ACCESS_TOKEN_EXPIRE_MINUTES: int = 60  # 管理员 Token：60 分钟

    # V0.2.1（都有默认值，旧 .env 不用改也能跑）
    REDIS_URL: str = "redis://127.0.0.1:6379/0"
    ENABLE_DOCS: bool = True
    ALLOWED_ORIGINS: str = "*"

    # V0.4 邮箱验证码
    SMTP_HOST: str = "smtp.qq.com"
    SMTP_PORT: int = 465
    SMTP_USER: str = ""
    SMTP_PASSWORD: str = ""
    SMTP_FROM: str = ""
    EMAIL_VERIFY_ENABLED: bool = False

    # 5C-C1: read-only BSC RPC diagnostics. No key or signing material is accepted.
    # BSC_RPC_URL 保留为向后兼容的单端点（已弃用，优先用 BSC_RPC_ENDPOINTS）。
    BSC_RPC_URL: str = ""
    # 第四刀：RPC 全部配置化，不绑定任何服务商。
    # 格式为 JSON 数组，每个元素：
    #   {"name":"primary","url":"https://...","api_key":"<optional>","headers":{"X-Key":"..."},"enabled":true}
    # 按顺序做故障切换，服务商完全可替换：首期建议 Ankr 主 → dRPC/Chainstack/NodeReal 备。
    # QuickNode 仅作后续升级候选，不作为默认依赖。
    # 正式环境用 .env 注入；测试环境可填本地/公共测试 RPC。绝不写死在代码里。
    BSC_RPC_ENDPOINTS: str = ""
    BSC_CHAIN_ID: int = 56  # 正式主网；测试网可配 97
    BSC_RPC_TIMEOUT_SECONDS: float = Field(default=8.0, gt=0, le=60)
    # 超时重试与限流退避
    BSC_RPC_MAX_RETRIES: int = Field(default=3, ge=1, le=10)
    BSC_RPC_RETRY_BACKOFF_SECONDS: float = Field(default=0.5, ge=0, le=30)
    BSC_RPC_RATE_LIMIT_BACKOFF_SECONDS: float = Field(default=2.0, ge=0, le=60)
    BSC_SCAN_MAX_BLOCK_RANGE: int = Field(default=1000, ge=1, le=10000)
    BSC_SCAN_ADDRESS_BATCH_SIZE: int = Field(default=100, ge=1, le=500)
    BSC_SCAN_CHECKPOINT_INTERVAL: int = Field(default=32, ge=1, le=1000)
    BSC_SCAN_MAX_CHECKPOINTS: int = Field(default=512, ge=2, le=10000)
    BSC_SCAN_INTERVAL_SECONDS: float = Field(default=3.0, ge=0.5, le=60)
    # 5C-C4: bounded confirmation work; no signing or transaction broadcast.
    BSC_CONFIRMATION_BATCH_SIZE: int = Field(default=100, ge=1, le=1000)
    BSC_CONFIRMATION_INTERVAL_SECONDS: float = Field(default=3.0, ge=0.5, le=60)
    # 第四刀：分时段轮询（北京时间）。白天快扫、夜间慢扫，省 RPC。
    # 只影响"多久去链上问一次"，不影响 12 确认防 reorg 的安全底线。
    BSC_POLL_TIMEZONE: str = "Asia/Shanghai"
    BSC_POLL_DAY_START_HOUR: int = Field(default=8, ge=0, le=23)
    BSC_POLL_DAY_END_HOUR: int = Field(default=23, ge=1, le=24)
    BSC_POLL_DAY_INTERVAL_SECONDS: float = Field(default=6.0, ge=0.5, le=60)
    BSC_POLL_NIGHT_INTERVAL_SECONDS: float = Field(default=18.0, ge=0.5, le=60)
    # 验明正身缓存：chain id / 合约 / 精度的链上校验结果缓存秒数。
    # 主备切换或校验失败会立即失效重验。0=不缓存（每轮都验）。
    BSC_RPC_VERIFY_CACHE_SECONDS: int = Field(default=86400, ge=0, le=604800)
    # 5C-C4-C: database-only atomic settlement worker.
    BSC_SETTLEMENT_BATCH_SIZE: int = Field(default=25, ge=1, le=250)
    BSC_SETTLEMENT_INTERVAL_SECONDS: float = Field(default=3.0, ge=0.5, le=60)
    # 5C-C4-D: paid-order reorg recovery; database-only and never refunds funds.
    BSC_REORG_RECOVERY_BATCH_SIZE: int = Field(default=25, ge=1, le=250)
    BSC_REORG_RECOVERY_INTERVAL_SECONDS: float = Field(default=3.0, ge=0.5, le=60)

    # 5C-C3: watch-only address derivation. xpub is sensitive operational
    # metadata (not a signing secret); SecretStr prevents accidental repr leaks.
    BSC_WALLET_XPUB: SecretStr | None = None
    BSC_WALLET_KEY_ID: str = ""
    # Commercial/chain policy values are intentionally unset until approved.
    # Payment-intent creation must fail closed while either is missing.
    BSC_PAYMENT_INTENT_TTL_SECONDS: int | None = Field(default=None, gt=0)
    BSC_REQUIRED_CONFIRMATIONS: int | None = Field(default=None, gt=0)
    # 第四刀：订单凭据 HMAC 签名密钥。未设置时回落到 SECRET_KEY；
    # 签发方(payment_credential)与激活验签方必须同一次部署用同一个 key，否则一律拒绝。
    PAYMENT_CREDENTIAL_SECRET: SecretStr | None = None
    # 激活凭据有效期（秒）。0=不写过期；激活链路还有一次性 nonce 兜底。
    PAYMENT_CREDENTIAL_TTL_SECONDS: int = Field(default=86400, ge=0)

    # V0.5 收益数据：VPS 定时推送历史成交用的机器密钥。
    # 未设置时导入 API 一律失败关闭（fail closed），避免裸露写入接口。
    DEAL_IMPORT_API_KEY: SecretStr | None = None

    # V0.6 第三刀：每个信号源允许的有效跟单账号总数上限（默认按账号计数）。
    # None = 无限制；设置后发放权益时按 max_followers 之和原子校验。
    SIGNAL_SOURCE_MAX_ACCOUNTS: int | None = Field(default=None, gt=0)

    # F3 故障解除专用凭证 · RS256 服务端签发（P1-3 真实签发接口）
    # 私钥只留服务端：路径由 .env 注入，绝不入仓/入包/入前端。
    # 未配置时签发接口 fail-closed（直接拒绝），不用假密钥签发。
    F3_CREDENTIAL_PRIVATE_KEY_PATH: str = ""
    F3_CREDENTIAL_KEY_ID: str = ""
    # 凭证有效期硬上限 300s（5 分钟，GPT 裁决）；配置只能更短不能更长。
    F3_CREDENTIAL_TTL_SECONDS: int = Field(default=300, gt=0, le=300)
    # 签发方身份（与 Worker 侧 f3_trusted_clear.py 的 EXPECTED_ISS 对齐）
    F3_CREDENTIAL_ISSUER: str = "xcat-member-server"


settings = Settings()
