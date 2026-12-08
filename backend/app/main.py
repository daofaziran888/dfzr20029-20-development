"""网络舆情智能预警平台 后端服务入口。

启动：uvicorn app.main:app --host 127.0.0.1 --port 8000
健康检查：GET /api/health
"""
from __future__ import annotations

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.triage_feature import router as feature_router
from app.triage_conflict import router as conflict_router
from app.config import settings
from app.routers import ROUTERS
from app.store import store

app = FastAPI(title="网络舆情智能预警平台", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.allowed_origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.get("/api/health")
def health() -> dict[str, object]:
    """健康检查：确认服务已经监听、示例数据已经就绪。"""
    return {"ok": True, "app": settings.app_name, "modules": len(store.module_names())}


@app.get("/api/overview")
def overview() -> dict[str, object]:
    """运营概览：把各业务模块的待处理量汇总成看板卡片。"""
    return store.overview()


# 资源路由含 /api/{module}，必须放在 health / overview 之后注册，
# 否则固定路径会被动态路径抢先匹配。
app.include_router(feature_router)
# 签认冲突核对 / 待复核清单 / 校准核销 / 候选评估回调，路径均在 /api/triage 下，
# 必须先于通用资源路由注册，避免 /api/triage/<固定段> 被 /api/{module}/{entry_id} 吞掉。
app.include_router(conflict_router)
for module in ROUTERS:
    app.include_router(module.router)
