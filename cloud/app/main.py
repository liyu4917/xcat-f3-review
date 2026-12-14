from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from .config import settings
from .routers import (
    admin, admin_auth, auth, entitlements, f3_credential, payment_admin, payment_user,
    settlement_api, signal_performance, site, subscription,
)

VERSION = "0.4.0"

STATIC_DIR = Path(__file__).resolve().parent / "static"


@asynccontextmanager
async def lifespan(app: FastAPI):
    # 表结构由 Alembic 管理；商业套餐由运营配置，不在启动时写入猜测值。
    # 第四刀：支付 worker 仅在配置齐全（RPC/xpub/TTL/确认数 + PostgreSQL）时启动；
    # 本地 SQLite / 配置缺失时静默跳过，fail-closed，不会用假配置扫链或发权益。
    from .services.payment_worker import PaymentWorkerSupervisor
    supervisor = PaymentWorkerSupervisor()
    await supervisor.start()
    app.state.payment_worker = supervisor
    try:
        yield
    finally:
        await supervisor.stop()


app = FastAPI(
    title="XCAT 会员系统",
    version=VERSION,
    lifespan=lifespan,
    docs_url="/docs" if settings.ENABLE_DOCS else None,
    redoc_url=None,
    openapi_url="/openapi.json" if settings.ENABLE_DOCS else None,
)

origins = [o.strip() for o in settings.ALLOWED_ORIGINS.split(",") if o.strip()]
app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(auth.router)
app.include_router(admin_auth.router)
app.include_router(subscription.router)
app.include_router(admin.router)
app.include_router(payment_admin.router)
app.include_router(payment_user.router)  # 第四刀：用户支付下单/状态/凭据
app.include_router(signal_performance.router)
app.include_router(entitlements.router)
app.include_router(site.router)
app.include_router(settlement_api.router)  # 整改 P0/P1：资金账本/结算/持仓（独立，不动旧路由）
app.include_router(f3_credential.router)  # F3 故障解除专用凭证签发（P1-3 真实签发接口）

# 通用静态资源（图片/二维码等）；StaticFiles 自带路径穿越防护。
# 注意：会员页/收益页仍走各自的显式路由，这里只服务附属静态文件。
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


@app.exception_handler(Exception)
async def unhandled_exception(request: Request, exc: Exception):
    # 兜住所有未预期错误，统一格式，不泄露内部细节
    return JSONResponse(status_code=500, content={"detail": "服务器内部错误"})


@app.get("/health", summary="健康检查")
async def health():
    return {"status": "ok", "version": VERSION}


@app.get("/", include_in_schema=False)
async def home_page():
    """门户首页"""
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/admin", include_in_schema=False)
async def admin_page():
    """管理后台网页（单文件，无需构建）"""
    return FileResponse(STATIC_DIR / "admin.html")


@app.get("/user", include_in_schema=False)
async def user_page():
    """我的 · 个人中心"""
    return FileResponse(STATIC_DIR / "user.html")


@app.get("/account", include_in_schema=False)
async def account_page():
    """账户 · 跟单资产与状态"""
    return FileResponse(STATIC_DIR / "account.html")


@app.get("/sources", include_in_schema=False)
async def sources_page():
    """信号广场"""
    return FileResponse(STATIC_DIR / "sources.html")


@app.get("/brokers", include_in_schema=False)
async def brokers_page():
    """经纪商列表"""
    return FileResponse(STATIC_DIR / "brokers.html")


@app.get("/login", include_in_schema=False)
async def login_page():
    return FileResponse(STATIC_DIR / "login.html")


@app.get("/register", include_in_schema=False)
async def register_page():
    return FileResponse(STATIC_DIR / "register.html")


@app.get("/subscribe", include_in_schema=False)
async def subscribe_page():
    return FileResponse(STATIC_DIR / "subscribe.html")


@app.get("/checkout", include_in_schema=False)
async def checkout_page():
    return FileResponse(STATIC_DIR / "checkout.html")


@app.get("/pay", include_in_schema=False)
async def pay_page():
    return FileResponse(STATIC_DIR / "pay.html")


@app.get("/pay/done", include_in_schema=False)
async def pay_done_page():
    return FileResponse(STATIC_DIR / "pay_done.html")


@app.get("/agent", include_in_schema=False)
async def agent_page():
    return FileResponse(STATIC_DIR / "agent.html")


@app.get("/help", include_in_schema=False)
async def help_page():
    return FileResponse(STATIC_DIR / "help.html")


@app.get("/download", include_in_schema=False)
async def download_page():
    """软件下载中心：发射端 / 本地端 / Relay / 黄页"""
    return FileResponse(STATIC_DIR / "download.html")


@app.get("/market", include_in_schema=False)
async def market_page():
    """EA / 交易系统下载（预留页，免费+收费，即将上线）"""
    return FileResponse(STATIC_DIR / "market.html")


@app.get("/signal/{source_key}", include_in_schema=False)
async def signal_page(source_key: str):
    """信号源详情页（收益页），source_key 从 URL 传入，页面据此拉收益 API"""
    return FileResponse(STATIC_DIR / "signal_detail.html")
