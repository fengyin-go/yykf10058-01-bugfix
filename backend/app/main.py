"""日志转发管道 后端服务入口。

启动：uvicorn app.main:app --host 127.0.0.1 --port 8000
健康检查：GET /api/health
"""
from __future__ import annotations

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.dispatch_feature import router as feature_router
from app.intake import router as intake_router
from app.config import settings
from app.routers import ROUTERS
from app.store import store

app = FastAPI(title="日志转发管道", version="1.0.0")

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


# 资源路由含 /api/{module}/{entry_id} 动态路径，会抢先匹配固定路径，
# 因此含具体子路径的 feature / pipeline 路由必须在资源路由之前注册。
from app.routers import pipeline as pipeline_module

app.include_router(feature_router)
app.include_router(intake_router)
app.include_router(pipeline_module.router)
for module in ROUTERS:
    if module.router is pipeline_module.router:
        continue
    app.include_router(module.router)
