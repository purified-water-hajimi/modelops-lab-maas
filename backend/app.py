import hmac
import json
import os
import re
from typing import Any, List, Optional

from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.responses import FileResponse, JSONResponse, PlainTextResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict, Field

from .db import BASE_DIR, DEFAULT_DB_PATH, MaasDB
from .gateway import MaasGateway, StreamSession
from .replay_eval import export_replay_csv, run_sc1, run_sc2, run_sc3

DEFAULT_ADMIN_KEY = "admin-modelops-demo-001"


class ChatRequest(BaseModel):
    model: str = Field(..., description="Service alias name")
    prompt: str
    max_tokens: int = Field(default=64, ge=1, le=2048)
    stream: bool = False
    enable_failover: bool = True
    allow_downgrade: bool = False
    required_capabilities: List[str] = Field(default_factory=list)


class ModelDraftRequest(BaseModel):
    model_config = ConfigDict(populate_by_name=True)
    version_id: str
    model_family: str = "Bili-Chat-Pro"
    spec_tier: str = "standard"
    capabilities: List[str] = Field(default_factory=lambda: ["streaming", "json_mode", "safety"])
    in_price: float = Field(default=0.008, alias="input_price_per_1k", ge=0.0, allow_inf_nan=False)
    out_price: float = Field(default=0.024, alias="output_price_per_1k", ge=0.0, allow_inf_nan=False)


class AliasSwitchRequest(BaseModel):
    target_version: str


class NodeFaultRequest(BaseModel):
    inject_503: bool = False
    inject_ttft_timeout: bool = False
    inject_midstream_drop: bool = False


class TenantQuotaRequest(BaseModel):
    rpm_limit: int = Field(..., ge=1, le=10000)
    tpm_limit: int = Field(..., ge=100, le=10000000)
    max_concurrency: int = Field(..., ge=1, le=100)
    allowed_aliases: Optional[List[str]] = None
    allow_downgrade: Optional[bool] = None


class SafeSSE(StreamingResponse):
    def __init__(self, session: StreamSession) -> None:
        self._session = session

        async def body():
            ait = session.events()
            try:
                async for ev in ait:
                    yield f"data: {json.dumps(ev, ensure_ascii=False)}\n\n"
            finally:
                if hasattr(ait, "aclose"):
                    await ait.aclose()
                await session.close()

        super().__init__(body(), media_type="text/event-stream")

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        try:
            await super().__call__(scope, receive, send)
        finally:
            await self._session.close()


def create_app(db_path: str = DEFAULT_DB_PATH, admin_key: Optional[str] = None) -> FastAPI:
    db = MaasDB(db_path=db_path)
    gw = MaasGateway(db=db)
    eff_admin = admin_key if admin_key is not None else os.environ.get("MAAS_ADMIN_KEY", DEFAULT_ADMIN_KEY)

    app = FastAPI(title="ModelOps Lab · MaaS 模型治理与可用性实验台", version="1.0.0")
    app.state.db = db
    app.state.gw = gw
    app.state.admin_key = eff_admin

    frontend_index = os.path.join(BASE_DIR, "frontend", "index.html")

    def require_admin(
        x_admin_key: str = Header(default=""),
        x_api_key: str = Header(default=""),
    ) -> str:
        if not x_admin_key:
            if x_api_key:
                raise HTTPException(status_code=403, detail="ADMIN_FORBIDDEN")
            raise HTTPException(status_code=401, detail="ADMIN_AUTH_REQUIRED")
        if not hmac.compare_digest(x_admin_key, eff_admin):
            raise HTTPException(status_code=403, detail="ADMIN_FORBIDDEN")
        return "admin"

    @app.get("/")
    async def serve_console():
        if os.path.exists(frontend_index):
            return FileResponse(frontend_index)
        return JSONResponse({"message": "ModelOps Lab API running", "docs": "/docs"})

    @app.get("/health")
    async def health():
        return {"status": "ok", "service": "ModelOps Lab MaaS Gateway", "runtime": gw.runtime_snap()}

    @app.get("/api/overview", dependencies=[Depends(require_admin)])
    async def overview():
        return {
            "runtime": gw.runtime_snap(),
            "models": db.list_models(),
            "aliases": db.list_aliases(),
            "nodes": db.list_nodes(),
            "tenants": db.list_tenants(),
            "recent_requests": db.list_recent_requests(30),
            "replay_runs": db.list_replay_runs(10),
            "audit_logs": db.list_audit_logs(20),
        }

    @app.post("/api/models/draft", dependencies=[Depends(require_admin)])
    async def create_draft(body: ModelDraftRequest):
        if db.get_model(body.version_id):
            raise HTTPException(status_code=409, detail="version_id already exists")
        db.create_model_draft(
            body.version_id, body.model_family, body.spec_tier,
            body.capabilities, body.in_price, body.out_price,
        )
        return {"ok": True, "model": db.get_model(body.version_id)}

    @app.post("/api/models/{version_id}/probe", dependencies=[Depends(require_admin)])
    async def probe_model(version_id: str):
        m = db.get_model(version_id)
        if not m:
            raise HTTPException(status_code=404, detail="model not found")
        nodes = db.ver_nodes(version_id)
        if not nodes:
            db.mark_model_probed(version_id, False, "No upstream node bound")
            return {"ok": False, "passed": False, "note": "No upstream node bound"}
        passed, note = await gw.probe_node(nodes[0])
        db.mark_model_probed(version_id, passed, note)
        return {"ok": True, "passed": passed, "note": note}

    @app.post("/api/models/{version_id}/publish", dependencies=[Depends(require_admin)])
    async def publish_model(version_id: str):
        ok, code = db.set_model_status(version_id, "published")
        if not ok:
            if code == "NOT_FOUND":
                raise HTTPException(status_code=404, detail="model not found")
            raise HTTPException(status_code=400, detail="Model must pass probe verification before publish")
        return {"ok": True, "model": db.get_model(version_id)}

    @app.post("/api/models/{version_id}/deprecate", dependencies=[Depends(require_admin)])
    async def deprecate_model(version_id: str):
        ok, code = db.set_model_status(version_id, "deprecated")
        if not ok:
            if code == "NOT_FOUND":
                raise HTTPException(status_code=404, detail="model not found")
            raise HTTPException(status_code=409, detail=code)
        return {"ok": True, "model": db.get_model(version_id)}

    @app.post("/api/aliases/{alias_name}/switch", dependencies=[Depends(require_admin)])
    async def switch_alias(alias_name: str, body: AliasSwitchRequest):
        if not db.switch_alias(alias_name, body.target_version):
            raise HTTPException(status_code=400, detail="Alias switch failed (ensure target version is published)")
        return {"ok": True, "alias": db.get_alias(alias_name)}

    @app.post("/api/aliases/{alias_name}/rollback", dependencies=[Depends(require_admin)])
    async def rollback_alias(alias_name: str):
        restored = db.rollback_alias(alias_name)
        if not restored:
            raise HTTPException(status_code=400, detail="No previous_version available to rollback")
        return {"ok": True, "restored_version": restored, "alias": db.get_alias(alias_name)}

    @app.post("/api/nodes/{node_id}/faults", dependencies=[Depends(require_admin)])
    async def set_faults(node_id: str, body: NodeFaultRequest):
        ok = db.set_node_faults(node_id, int(body.inject_503), int(body.inject_ttft_timeout), int(body.inject_midstream_drop))
        if not ok:
            raise HTTPException(status_code=404, detail="node not found")
        db.record_audit("admin", "set_node_faults", node_id, body.model_dump())
        return {"ok": True, "runtime": gw.runtime_snap()}

    @app.post("/api/runtime/reset", dependencies=[Depends(require_admin)])
    async def reset_runtime():
        ok, msg = await gw.reset_runtime()
        if not ok:
            raise HTTPException(status_code=409, detail=msg)
        return {"ok": True, "runtime": gw.runtime_snap()}

    @app.post("/api/tenants/{tenant_id}/quota", dependencies=[Depends(require_admin)])
    async def update_quota(tenant_id: str, body: TenantQuotaRequest):
        ok = db.update_tenant_quota(
            tenant_id, body.rpm_limit, body.tpm_limit, body.max_concurrency,
            body.allowed_aliases, body.allow_downgrade,
        )
        if not ok:
            raise HTTPException(status_code=404, detail="tenant not found")
        return {"ok": True, "tenant": db.tenant_by_id(tenant_id)}

    @app.post("/v1/chat/completions")
    async def chat_completions(body: ChatRequest, x_api_key: str = Header(default="")):
        if body.stream:
            err_res, session = await gw.open_stream(
                api_key=x_api_key,
                alias_name=body.model,
                prompt=body.prompt,
                max_tokens=body.max_tokens,
                enable_failover=body.enable_failover,
                allow_down=body.allow_downgrade,
                required_capabilities=body.required_capabilities,
            )
            if session is not None:
                return SafeSSE(session)
            res = err_res
        else:
            res = await gw.invoke(
                api_key=x_api_key,
                alias_name=body.model,
                prompt=body.prompt,
                max_tokens=body.max_tokens,
                enable_failover=body.enable_failover,
                allow_down=body.allow_downgrade,
                required_capabilities=body.required_capabilities,
            )

        return JSONResponse(
            status_code=res.http_status,
            content={
                "request_id": res.request_id,
                "status": res.status,
                "error_code": res.error_code,
                "tenant_id": res.tenant_id,
                "alias_name": res.alias_name,
                "resolved_version": res.resolved_version,
                "final_node_id": res.final_node_id,
                "failover_triggered": res.failover_triggered,
                "downgrade_triggered": res.downgrade_triggered,
                "ttft_ms": res.ttft_ms,
                "e2e_ms": res.lat_ms,
                "usage": {"input_tokens": res.input_tokens, "output_tokens": res.output_tokens, "cost_rmb": res.total_cost_rmb},
                "content": res.text,
                "task_passed": res.task_passed,
                "attempts": res.attempts,
            },
        )

    @app.get("/api/requests/{request_id}", dependencies=[Depends(require_admin)])
    async def get_trace(request_id: str):
        trace = db.get_request_trace(request_id)
        if not trace:
            raise HTTPException(status_code=404, detail="request_id not found")
        return trace

    @app.post("/api/scenarios/1", dependencies=[Depends(require_admin)])
    async def api_sc1():
        return await run_sc1(db, gw)

    @app.post("/api/scenarios/2", dependencies=[Depends(require_admin)])
    async def api_sc2():
        return await run_sc2(db, gw)

    @app.post("/api/scenarios/3", dependencies=[Depends(require_admin)])
    async def api_sc3():
        return await run_sc3(db, gw)

    @app.get("/api/replays/{run_id}/csv", dependencies=[Depends(require_admin)])
    async def download_csv(run_id: str):
        run = db.get_replay_run(run_id)
        if not run:
            raise HTTPException(status_code=404, detail="replay run_id not found")
        safe_id = re.sub(r"[^A-Za-z0-9_-]", "_", run["run_id"])
        csv_text = export_replay_csv(db, run["run_id"])
        return PlainTextResponse(
            content=csv_text,
            media_type="text/csv; charset=utf-8",
            headers={"Content-Disposition": f'attachment; filename="{safe_id}_slo_report.csv"'},
        )

    return app


app = create_app()
