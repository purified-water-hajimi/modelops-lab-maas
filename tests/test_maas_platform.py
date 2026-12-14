import asyncio
import csv
import io
import json
import os
import socket
import sys

import httpx
import pytest
import uvicorn
from fastapi.testclient import TestClient

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from backend.app import DEFAULT_ADMIN_KEY, create_app
from backend.providers import MidStreamErr, StreamChunk

ADMIN_HDR = {"X-Admin-Key": DEFAULT_ADMIN_KEY}


@pytest.fixture()
def client(tmp_path):
    db_file = str(tmp_path / "test_maas.db")
    app = create_app(db_path=db_file)
    with TestClient(app) as c:
        yield c


def test_ui_health(client: TestClient):
    r_ui = client.get("/")
    assert r_ui.status_code == 200
    assert "ModelOps Lab" in r_ui.text

    r_h = client.get("/health")
    assert r_h.status_code == 200
    data = r_h.json()
    assert data["status"] == "ok"
    assert data["runtime"]["total_pool_slots"] == 3


def test_admin_auth(client: TestClient):
    assert client.get("/api/overview").status_code == 401
    assert client.post("/api/tenants/video_summary/quota", json={"rpm_limit": 999, "tpm_limit": 99999, "max_concurrency": 3}).status_code == 401

    tenant_hdr = {"X-API-Key": "sk-summary-batch-002"}
    assert client.get("/api/overview", headers=tenant_hdr).status_code == 403
    assert client.post(
        "/api/tenants/video_summary/quota",
        headers=tenant_hdr,
        json={"rpm_limit": 999, "tpm_limit": 99999, "max_concurrency": 3},
    ).status_code == 403
    assert client.get("/api/overview", headers={"X-Admin-Key": "wrong-key"}).status_code == 403

    r_ok = client.get("/api/overview", headers=ADMIN_HDR)
    assert r_ok.status_code == 200
    raw = r_ok.text
    assert "sk-danmaku-online-001" not in raw
    assert "sk-summary-batch-002" not in raw
    tenants = {t["tenant_id"]: t for t in r_ok.json()["tenants"]}
    assert "api_key" not in tenants["video_summary"]
    assert tenants["video_summary"]["rpm_limit"] == 12
    assert tenants["video_summary"]["key_prefix"].startswith("sk-summ")


def test_model_life(client: TestClient):
    assert client.post("/api/models/bili-llm-v2.0-rc/publish", headers=ADMIN_HDR).status_code == 400
    r_probe = client.post("/api/models/bili-llm-v2.0-rc/probe", headers=ADMIN_HDR)
    assert r_probe.status_code == 200 and r_probe.json()["passed"] is True
    r_pub = client.post("/api/models/bili-llm-v2.0-rc/publish", headers=ADMIN_HDR)
    assert r_pub.status_code == 200 and r_pub.json()["model"]["status"] == "published"

    r_sw = client.post("/api/aliases/danmaku-guard/switch", headers=ADMIN_HDR, json={"target_version": "bili-llm-v2.0-rc"})
    assert r_sw.status_code == 200
    r_inf1 = client.post(
        "/v1/chat/completions",
        headers={"X-API-Key": "sk-danmaku-online-001"},
        json={"model": "danmaku-guard", "prompt": "弹幕：好评如潮"},
    )
    assert r_inf1.status_code == 200 and r_inf1.json()["resolved_version"] == "bili-llm-v2.0-rc"

    r_rb = client.post("/api/aliases/danmaku-guard/rollback", headers=ADMIN_HDR)
    assert r_rb.status_code == 200 and r_rb.json()["restored_version"] == "bili-llm-v1.0"
    r_inf2 = client.post(
        "/v1/chat/completions",
        headers={"X-API-Key": "sk-danmaku-online-001"},
        json={"model": "danmaku-guard", "prompt": "弹幕：回滚验证"},
    )
    assert r_inf2.status_code == 200 and r_inf2.json()["resolved_version"] == "bili-llm-v1.0"

    audits = client.get("/api/overview", headers=ADMIN_HDR).json()["audit_logs"]
    actions = {a["action"] for a in audits}
    assert {"probe_model", "set_status_published", "switch_alias", "rollback_alias"}.issubset(actions)


def test_failover_cb(client: TestClient):
    r = client.post("/api/scenarios/1", headers=ADMIN_HDR)
    assert r.status_code == 200
    data = r.json()
    assert data["all_passed"] is True
    assert data["checks"]["pre_first_token_failover_ok"] is True
    assert data["checks"]["zero_primary_calls_while_circuit_open"] is True
    assert data["checks"]["half_open_probe_restored_primary"] is True
    assert data["checks"]["midstream_drop_zero_backup_calls"] is True

    rid = data["trace_ids"][0]
    tr = client.get(f"/api/requests/{rid}", headers=ADMIN_HDR)
    assert tr.status_code == 200
    td = tr.json()
    assert len(td["attempts"]) == 2
    assert td["attempts"][0]["node_id"] == "primary-a" and td["attempts"][0]["status"] == "error_503"
    assert td["attempts"][1]["node_id"] == "backup-b" and td["attempts"][1]["status"] == "success"


def test_quota_pool(client: TestClient):
    r = client.post("/api/scenarios/2", headers=ADMIN_HDR)
    assert r.status_code == 200
    data = r.json()
    assert data["all_passed"] is True
    assert data["checks"]["rpm_13th_returns_429_rpm_limit"] is True
    assert data["checks"]["tpm_6th_returns_429_tpm_limit"] is True
    assert data["checks"]["batch_3rd_blocked_while_online_succeeds"] is True
    assert data["checks"]["unauthorized_model_returns_403_zero_upstream"] is True


def test_ab_replay(client: TestClient):
    r = client.post("/api/scenarios/3", headers=ADMIN_HDR)
    assert r.status_code == 200
    data = r.json()
    assert data["all_passed"] is True
    assert data["strategy_a"]["succeeded_requests"] == 90 and data["strategy_a"]["availability_pct"] == 90.0
    assert data["strategy_b"]["succeeded_requests"] == 100 and data["strategy_b"]["availability_pct"] == 100.0
    assert data["strategy_b"]["failover_triggered_count"] == 10
    assert data["strategy_b"]["tp99_sample_count"] == 100

    csv_resp = client.get(data["csv_export_url"], headers=ADMIN_HDR)
    assert csv_resp.status_code == 200
    rows = list(csv.DictReader(io.StringIO(csv_resp.text)))
    assert len(rows) == 200
    a_rows = [row for row in rows if row["strategy_version"] == "A_primary_only"]
    b_rows = [row for row in rows if row["strategy_version"] == "B_primary_backup_failover"]
    assert sum(1 for x in a_rows if x["status"] == "success") == 90
    assert sum(1 for x in b_rows if x["status"] == "success") == 100
    csv_cost_b = round(sum(float(x["total_cost_rmb"]) for x in b_rows), 6)
    assert abs(csv_cost_b - data["strategy_b"]["total_cost_rmb"]) < 1e-5


def test_sse_basic(client: TestClient):
    r = client.post(
        "/v1/chat/completions",
        headers={"X-API-Key": "sk-danmaku-online-001"},
        json={"model": "danmaku-guard", "prompt": "弹幕：流式响应测试", "stream": True},
    )
    assert r.status_code == 200
    assert "text/event-stream" in r.headers.get("content-type", "")
    frames = [json.loads(line[6:]) for line in r.text.splitlines() if line.startswith("data: ")]
    delta_frames = [f for f in frames if "delta" in f]
    assert len(delta_frames) >= 2 and frames[-1].get("done") is True


def test_sse_stream(tmp_path):
    async def run():
        app = create_app(db_path=str(tmp_path / "sse.db"))
        gw = app.state.gw
        gate = asyncio.Event()
        orig_gen = gw.sim_provider.stream_generate

        async def gated_gen(**kwargs):
            yield StreamChunk(delta_text='{"label":"PASS",', done=False, input_tokens=10, output_tokens=6)
            await gate.wait()
            if kwargs["node"].get("inject_midstream_drop"):
                raise MidStreamErr("midstream_drop", "drop after gate", 10, 6)
            yield StreamChunk(delta_text='"risk_score":0.05}', done=False, input_tokens=10, output_tokens=14)
            yield StreamChunk(delta_text="", done=True, input_tokens=10, output_tokens=14)

        gw.sim_provider.stream_generate = gated_gen
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        sock.close()

        cfg = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
        srv = uvicorn.Server(cfg)
        srv_task = asyncio.create_task(srv.serve())
        for _ in range(50):
            if srv.started:
                break
            await asyncio.sleep(0.05)

        try:
            async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", timeout=5.0) as ac:
                async with ac.stream(
                    "POST",
                    "/v1/chat/completions",
                    headers={"X-API-Key": "sk-danmaku-online-001"},
                    json={"model": "danmaku-guard", "prompt": "弹幕：流式屏障验证", "stream": True},
                ) as resp:
                    assert resp.status_code == 200
                    ait = resp.aiter_lines()
                    first_line = ""
                    async for line in ait:
                        if line.startswith("data: "):
                            first_line = line
                            break
                    assert not gate.is_set()
                    ev1 = json.loads(first_line[6:])
                    assert ev1["delta"] == '{"label":"PASS",'
                    gate.set()
                    rest = [json.loads(line[6:]) async for line in ait if line.startswith("data: ")]
                    assert rest[-1]["done"] is True

                gate.clear()
                app.state.db.set_node_faults("primary-a", 0, 0, 1)
                bk_before = gw.guard.get_circuit("backup-b").total_calls
                gate.set()
                r_drop = await ac.post(
                    "/v1/chat/completions",
                    headers={"X-API-Key": "sk-danmaku-online-001"},
                    json={"model": "danmaku-guard", "prompt": "弹幕：流中断验证", "stream": True},
                )
                assert r_drop.status_code == 200
                evs = [json.loads(line[6:]) for line in r_drop.text.splitlines() if line.startswith("data: ")]
                assert evs[0]["delta"] == '{"label":"PASS",'
                assert evs[-1]["error_code"] == "MIDSTREAM_DISCONNECT"
                assert gw.guard.get_circuit("backup-b").total_calls == bk_before
                assert gw.guard.active_total == 0
        finally:
            srv.should_exit = True
            await srv_task
            gw.sim_provider.stream_generate = orig_gen

    asyncio.run(run())


def test_sc_isolate(tmp_path):
    async def run():
        app = create_app(db_path=str(tmp_path / "iso.db"))
        gw = app.state.gw
        gw.total_budget_ms = 5000
        gw.ttft_timeout_ms = 5000
        db = app.state.db
        entered = asyncio.Event()
        release = asyncio.Event()
        in_cnt = 0

        async def hold_gen(**kwargs):
            nonlocal in_cnt
            in_cnt += 1
            if in_cnt >= 3:
                entered.set()
            await release.wait()
            yield StreamChunk(delta_text='{"label":"PASS","risk_score":0.05}', done=False, input_tokens=20, output_tokens=12)
            yield StreamChunk(delta_text="", done=True, input_tokens=20, output_tokens=12)

        gw.sim_provider.stream_generate = hold_gen
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
            tasks = [
                asyncio.create_task(
                    ac.post(
                        "/v1/chat/completions",
                        headers={"X-API-Key": "sk-danmaku-online-001"},
                        json={"model": "danmaku-guard", "prompt": f"并发占位{i}"},
                    )
                )
                for i in range(3)
            ]
            await asyncio.wait_for(entered.wait(), timeout=2.0)

            assert (await ac.post("/api/runtime/reset", headers=ADMIN_HDR)).status_code == 409
            r_sc1 = await ac.post("/api/scenarios/1", headers=ADMIN_HDR)
            assert r_sc1.status_code == 200 and r_sc1.json()["all_passed"] is True

            r_4th = await ac.post(
                "/v1/chat/completions",
                headers={"X-API-Key": "sk-danmaku-online-001"},
                json={"model": "danmaku-guard", "prompt": "第4条必须被拒"},
            )
            assert r_4th.status_code == 429 and r_4th.json()["error_code"] == "CONCURRENCY_LIMIT"

            nodes = {n["node_id"]: n for n in db.list_nodes()}
            assert nodes["primary-a"]["inject_503"] == 0

            release.set()
            resps = await asyncio.gather(*tasks)
            assert all(x.status_code == 200 for x in resps)
            assert gw.guard.active_total == 0
            assert gw.runtime_snap()["tenants"]["danmaku_audit"]["tpm_used"] == 96

    asyncio.run(run())


def test_dom_xss(client: TestClient):
    payload = "<img src=x onerror=alert(1)>"
    r = client.post(
        "/v1/chat/completions",
        headers={"X-API-Key": "sk-summary-batch-002"},
        json={"model": payload, "prompt": "xss probe"},
    )
    assert r.status_code == 403
    ov = client.get("/api/overview", headers=ADMIN_HDR).json()
    assert any(x["alias_name"] == payload for x in ov["recent_requests"])
    html = client.get("/").text
    assert "innerHTML" not in html
    assert "insertAdjacentHTML" not in html
    assert "onclick=" not in html
    assert "onchange=" not in html


def test_sse_cancel(tmp_path):
    async def run():
        app = create_app(db_path=str(tmp_path / "cancel.db"))
        gw = app.state.gw
        closed_cnt = 0
        in_pre = asyncio.Event()
        hold_pre = asyncio.Event()
        in_post = asyncio.Event()
        hold_post = asyncio.Event()

        async def pre_gen(**kwargs):
            nonlocal closed_cnt
            try:
                in_pre.set()
                await hold_pre.wait()
                yield StreamChunk(delta_text="never", done=True, input_tokens=5, output_tokens=5)
            finally:
                closed_cnt += 1

        gw.sim_provider.stream_generate = pre_gen
        t1 = asyncio.create_task(gw.open_stream("sk-danmaku-online-001", "danmaku-guard", "cancel before first"))
        await asyncio.wait_for(in_pre.wait(), timeout=2.0)
        t1.cancel()
        with pytest.raises(asyncio.CancelledError):
            await t1
        assert closed_cnt == 1 and gw.guard.active_total == 0
        ok, _ = await gw.reset_runtime()
        assert ok is True

        async def post_gen(**kwargs):
            nonlocal closed_cnt
            try:
                yield StreamChunk(delta_text="chunk1", done=False, input_tokens=10, output_tokens=6)
                in_post.set()
                await hold_post.wait()
                yield StreamChunk(delta_text="chunk2", done=True, input_tokens=10, output_tokens=12)
            finally:
                closed_cnt += 1

        gw.sim_provider.stream_generate = post_gen
        err_res, sess = await gw.open_stream("sk-danmaku-online-001", "danmaku-guard", "cancel after first")
        assert err_res is None and sess is not None

        async def consume():
            ait = sess.events()
            try:
                async for _ in ait:
                    pass
            finally:
                await ait.aclose()
                await sess.close()

        t2 = asyncio.create_task(consume())
        await asyncio.wait_for(in_post.wait(), timeout=2.0)
        t2.cancel()
        with pytest.raises(asyncio.CancelledError):
            await t2
        assert closed_cnt == 2 and gw.guard.active_total == 0
        ok2, _ = await gw.reset_runtime()
        assert ok2 is True

    asyncio.run(run())


def test_cb_gen(tmp_path):
    async def run():
        app = create_app(db_path=str(tmp_path / "cb.db"))
        gw = app.state.gw
        a1 = await gw.guard.acquire_node("primary-a")
        a2 = await gw.guard.acquire_node("primary-a")
        a3 = await gw.guard.acquire_node("primary-a")
        a4 = await gw.guard.acquire_node("primary-a")
        assert a1[:2] == (True, False) and a3[2] == 0

        await gw.guard.record_node("primary-a", False, a1[1], a1[2])
        await gw.guard.record_node("primary-a", False, a2[1], a2[2])
        cs = gw.guard.get_circuit("primary-a")
        assert cs.state == "OPEN" and cs.gen == 1

        await gw.guard.record_node("primary-a", True, a3[1], a3[2])
        assert cs.state == "OPEN" and cs.gen == 1

        await asyncio.sleep(gw.cooldown_sec + 0.05)
        p1 = await gw.guard.acquire_node("primary-a")
        assert p1[:2] == (True, True) and cs.state == "HALF_OPEN" and cs.gen == 2

        await gw.guard.record_node("primary-a", True, a4[1], a4[2])
        assert cs.state == "HALF_OPEN" and cs.probe_busy is True

        p2 = await gw.guard.acquire_node("primary-a")
        assert p2[0] is False and p2[3] == "half_open_probe_busy"

        await gw.guard.record_node("primary-a", True, p1[1], p1[2])
        assert cs.state == "CLOSED" and cs.gen == 3

    asyncio.run(run())


def test_dep_guard(client: TestClient):
    assert client.post("/api/models/bili-llm-v1.0/deprecate", headers=ADMIN_HDR).status_code == 409
    assert client.post("/api/models/bili-llm-v2.0-rc/probe", headers=ADMIN_HDR).status_code == 200
    assert client.post("/api/models/bili-llm-v2.0-rc/publish", headers=ADMIN_HDR).status_code == 200
    assert client.post("/api/aliases/danmaku-guard/switch", headers=ADMIN_HDR, json={"target_version": "bili-llm-v2.0-rc"}).status_code == 200
    assert client.post("/api/aliases/video-summary/switch", headers=ADMIN_HDR, json={"target_version": "bili-llm-v2.0-rc"}).status_code == 200

    assert client.post("/api/models/bili-llm-v1.0/deprecate", headers=ADMIN_HDR).status_code == 200
    assert client.post("/api/aliases/danmaku-guard/rollback", headers=ADMIN_HDR).status_code == 400

    with client.app.state.db.connect() as conn:
        conn.execute("UPDATE service_aliases SET active_version='bili-llm-v1.0' WHERE alias_name='danmaku-guard'")
    r_norm = client.post(
        "/v1/chat/completions",
        headers={"X-API-Key": "sk-danmaku-online-001"},
        json={"model": "danmaku-guard", "prompt": "deprecated guard"},
    )
    assert r_norm.status_code == 502 and r_norm.json()["attempts"] == []
    r_sse = client.post(
        "/v1/chat/completions",
        headers={"X-API-Key": "sk-danmaku-online-001"},
        json={"model": "danmaku-guard", "prompt": "deprecated guard", "stream": True},
    )
    assert r_sse.status_code == 502 and r_sse.json()["attempts"] == []


def test_budget_dl(tmp_path):
    async def run():
        app = create_app(db_path=str(tmp_path / "dl.db"))
        gw = app.state.gw
        gw.total_budget_ms = 80
        gw.ttft_timeout_ms = 200

        async def slow_pre(**kwargs):
            await asyncio.sleep(0.25)
            yield StreamChunk(delta_text="late", done=True, input_tokens=10, output_tokens=5)

        gw.sim_provider.stream_generate = slow_pre
        r1 = await gw.invoke("sk-danmaku-online-001", "danmaku-guard", "slow pre")
        assert r1.http_status == 504 and r1.error_code == "TOTAL_TIMEOUT_BUDGET_EXCEEDED" and r1.lat_ms < 180

        err_res, sess = await gw.open_stream("sk-danmaku-online-001", "danmaku-guard", "slow pre sse")
        assert sess is None and err_res is not None and err_res.http_status == 504

        await gw.reset_runtime()
        async def slow_post(**kwargs):
            yield StreamChunk(delta_text='{"label":"PASS",', done=False, input_tokens=10, output_tokens=6)
            await asyncio.sleep(0.25)
            yield StreamChunk(delta_text='"risk_score":0.1}', done=True, input_tokens=10, output_tokens=14)

        gw.sim_provider.stream_generate = slow_post
        bk0 = gw.guard.get_circuit("backup-b").total_calls
        r2 = await gw.invoke("sk-danmaku-online-001", "danmaku-guard", "slow post")
        assert r2.http_status == 504 and r2.error_code == "TOTAL_TIMEOUT_BUDGET_EXCEEDED"
        assert gw.guard.get_circuit("backup-b").total_calls == bk0

        await gw.reset_runtime()
        bk1 = gw.guard.get_circuit("backup-b").total_calls
        err2, sess2 = await gw.open_stream("sk-danmaku-online-001", "danmaku-guard", "slow post sse")
        assert err2 is None and sess2 is not None
        evs = [ev async for ev in sess2.events()]
        await sess2.close()
        assert evs[0]["delta"] == '{"label":"PASS",'
        assert evs[-1]["error_code"] == "TOTAL_TIMEOUT_BUDGET_EXCEEDED"
        assert gw.guard.get_circuit("backup-b").total_calls == bk1
        assert gw.guard.active_total == 0

    asyncio.run(run())


def test_sse_tpm(tmp_path):
    async def run():
        app = create_app(db_path=str(tmp_path / "tpm.db"))
        gw = app.state.gw
        app.state.db.update_tenant_quota("video_summary", rpm_limit=50, tpm_limit=100, max_concurrency=2)

        async def two_gen(**kwargs):
            yield StreamChunk(delta_text="c1", done=False, input_tokens=10, output_tokens=6)
            yield StreamChunk(delta_text="c2", done=False, input_tokens=10, output_tokens=12)
            yield StreamChunk(delta_text="c3", done=True, input_tokens=10, output_tokens=20)

        gw.sim_provider.stream_generate = two_gen
        err, sess = await gw.open_stream("sk-summary-batch-002", "video-summary", "short", max_tokens=20)
        assert err is None and sess is not None
        siter = sess.events()
        ev1 = await siter.__anext__()
        ev2 = await siter.__anext__()
        assert ev1["delta"] == "c1" and ev2["delta"] == "c2"
        await siter.aclose()
        await sess.close()
        assert gw.guard.active_total == 0
        assert gw.runtime_snap()["tenants"]["video_summary"]["tpm_used"] == 22

        r_over = await gw.invoke("sk-summary-batch-002", "video-summary", "short", reserve_tok=79)
        assert r_over.http_status == 429 and r_over.error_code == "TPM_LIMIT"
        r_fit = await gw.invoke("sk-summary-batch-002", "video-summary", "short", reserve_tok=78)
        assert r_fit.http_status == 200

    asyncio.run(run())


def test_cap_route(client: TestClient):
    r_ok = client.post(
        "/v1/chat/completions",
        headers={"X-API-Key": "sk-danmaku-online-001"},
        json={"model": "danmaku-guard", "prompt": "弹幕：正常", "required_capabilities": ["safety"]},
    )
    assert r_ok.status_code == 200 and r_ok.json()["resolved_version"] == "bili-llm-v1.0"

    gw = client.app.state.gw
    p0 = gw.guard.get_circuit("primary-a").total_calls
    r_bad = client.post(
        "/v1/chat/completions",
        headers={"X-API-Key": "sk-danmaku-online-001"},
        json={"model": "danmaku-guard", "prompt": "弹幕：超长", "required_capabilities": ["long_context"]},
    )
    assert r_bad.status_code == 400 and r_bad.json()["error_code"] == "CAPABILITY_UNSATISFIED"
    assert gw.guard.get_circuit("primary-a").total_calls == p0

    r_bad_sse = client.post(
        "/v1/chat/completions",
        headers={"X-API-Key": "sk-danmaku-online-001"},
        json={"model": "danmaku-guard", "prompt": "弹幕：超长", "stream": True, "required_capabilities": ["long_context"]},
    )
    assert r_bad_sse.status_code == 400 and r_bad_sse.json()["error_code"] == "CAPABILITY_UNSATISFIED"

    with client.app.state.db.connect() as conn:
        conn.execute(
            "UPDATE model_versions SET capabilities_json=? WHERE version_id='bili-llm-lite-v1.0'",
            (json.dumps(["streaming", "json_mode", "fast_tier"]),),
        )
    p1 = gw.guard.get_circuit("primary-a").total_calls
    r_fb = client.post(
        "/v1/chat/completions",
        headers={"X-API-Key": "sk-danmaku-online-001"},
        json={"model": "danmaku-guard", "prompt": "弹幕：极速", "allow_downgrade": True, "required_capabilities": ["fast_tier"]},
    )
    assert r_fb.status_code == 200
    assert r_fb.json()["resolved_version"] == "bili-llm-lite-v1.0"
    assert r_fb.json()["downgrade_triggered"] is True
    assert gw.guard.get_circuit("primary-a").total_calls == p1


def test_max_tok(tmp_path):
    async def run():
        app = create_app(db_path=str(tmp_path / "mt.db"))
        gw = app.state.gw
        node = app.state.db.ver_nodes("bili-llm-v1.0")[0]

        seen = []
        txt = ""
        async for ch in gw.sim_provider.stream_generate(node, "短测试", "danmaku_audit", 1, 120):
            seen.append(ch.output_tokens)
            txt += ch.delta_text
        assert len(txt) <= 2 and seen == sorted(seen) and seen[-1] == 1

        r = await gw.invoke("sk-danmaku-online-001", "danmaku-guard", "短测试", max_tokens=1)
        assert r.http_status == 200 and r.output_tokens == 1 and len(r.text) <= 2
        assert gw.runtime_snap()["tenants"]["danmaku_audit"]["tpm_used"] == r.input_tokens + 1

        await gw.reset_runtime()
        r_mid = await gw.invoke(
            "sk-danmaku-online-001", "danmaku-guard", "短测试", max_tokens=6,
            forced_node_faults={"primary-a": "midstream_drop"},
        )
        assert r_mid.status == "failed_stream" and 1 <= r_mid.output_tokens <= 6
        assert gw.runtime_snap()["tenants"]["danmaku_audit"]["tpm_used"] == r_mid.input_tokens + r_mid.output_tokens

    asyncio.run(run())


def test_bad_price(client: TestClient):
    for idx, bad_val in enumerate(["Infinity", "-Infinity", "NaN", -0.01]):
        vid = f"bad-price-{idx}"
        r = client.post(
            "/api/models/draft",
            headers=ADMIN_HDR,
            json={"version_id": vid, "input_price_per_1k": bad_val, "output_price_per_1k": 0.01},
        )
        assert r.status_code == 422
        assert client.app.state.db.get_model(vid) is None
        assert client.app.state.db.ver_nodes(vid) == []
    assert client.get("/api/overview", headers=ADMIN_HDR).status_code == 200


def test_sse_start(tmp_path):
    async def run():
        app = create_app(db_path=str(tmp_path / "rstart.db"))
        gw = app.state.gw
        cs = gw.guard.get_circuit("primary-a")
        cs.state = "OPEN"
        cs.gen = 1
        cs.opened_at = 0.0

        closed_up = 0
        async def two_gen(**kwargs):
            nonlocal closed_up
            try:
                yield StreamChunk(delta_text="p1", done=False, input_tokens=10, output_tokens=5)
                yield StreamChunk(delta_text="p2", done=True, input_tokens=10, output_tokens=10)
            finally:
                closed_up += 1

        gw.sim_provider.stream_generate = two_gen
        body = json.dumps({"model": "danmaku-guard", "prompt": "start fail", "stream": True}).encode("utf-8")
        sent_req = False

        async def recv():
            nonlocal sent_req
            if not sent_req:
                sent_req = True
                return {"type": "http.request", "body": body, "more_body": False}
            return {"type": "http.disconnect"}

        async def fail_send(msg):
            if msg["type"] == "http.response.start":
                raise ConnectionResetError("client closed before headers")

        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "POST",
            "scheme": "http",
            "path": "/v1/chat/completions",
            "raw_path": b"/v1/chat/completions",
            "query_string": b"",
            "headers": [
                (b"content-type", b"application/json"),
                (b"x-api-key", b"sk-danmaku-online-001"),
            ],
            "client": ("127.0.0.1", 12345),
            "server": ("127.0.0.1", 8000),
        }
        with pytest.raises(ConnectionResetError):
            await app(scope, recv, fail_send)

        assert closed_up == 1 and gw.guard.active_total == 0
        assert cs.probe_busy is False
        assert gw.runtime_snap()["tenants"]["danmaku_audit"]["tpm_used"] == 15
        ok, _ = await gw.reset_runtime()
        assert ok is True

    asyncio.run(run())


def test_live_probe(client: TestClient):
    db = client.app.state.db
    with db.connect() as conn:
        conn.execute("UPDATE upstream_nodes SET base_ttft_ms=300 WHERE node_id='primary-v2'")

    r_pr1 = client.post("/api/models/bili-llm-v2.0-rc/probe", headers=ADMIN_HDR)
    assert r_pr1.status_code == 200 and r_pr1.json()["passed"] is False
    assert client.post("/api/models/bili-llm-v2.0-rc/publish", headers=ADMIN_HDR).status_code == 400

    with db.connect() as conn:
        conn.execute("UPDATE upstream_nodes SET base_ttft_ms=24 WHERE node_id='primary-v2'")
    r_pr2 = client.post("/api/models/bili-llm-v2.0-rc/probe", headers=ADMIN_HDR)
    assert r_pr2.status_code == 200 and r_pr2.json()["passed"] is True
    assert client.post("/api/models/bili-llm-v2.0-rc/publish", headers=ADMIN_HDR).status_code == 200


def test_csv_404(client: TestClient):
    assert client.get("/api/replays/nonexistent_run_123/csv", headers=ADMIN_HDR).status_code == 404
    assert client.get("/api/replays/不存在的回放/csv", headers=ADMIN_HDR).status_code == 404
