import asyncio
import csv
import io
import math
import os
import tempfile
import uuid
from typing import Any, Dict, List

from .db import MaasDB
from .gateway import MaasGateway


def percentile(values: List[float], p: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    idx = min(len(s) - 1, max(0, int(math.ceil(p / 100.0 * len(s))) - 1))
    return round(s[idx], 2)


def compute_slo_summary(db: MaasDB, run_id: str, strategy_version: str) -> Dict[str, Any]:
    with db.connect() as conn:
        rows = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM request_logs WHERE run_id = ? AND strategy_version = ? ORDER BY rowid ASC",
                (run_id, strategy_version),
            ).fetchall()
        ]
        attempt_cost_sum = conn.execute(
            """SELECT COALESCE(SUM(a.cost_rmb), 0.0)
               FROM upstream_attempts a
               JOIN request_logs r ON a.request_id = r.request_id
               WHERE r.run_id = ? AND r.strategy_version = ?""",
            (run_id, strategy_version),
        ).fetchone()[0]

    total = len(rows)
    quota_rej = [r for r in rows if r["status"] in ("rejected_429", "rejected_403")]
    in_quota = [r for r in rows if r["status"] not in ("rejected_429", "rejected_403", "rejected_401")]
    succeeded = [r for r in in_quota if r["status"] == "success"]
    failed = [r for r in in_quota if r["status"] != "success"]
    failover_cnt = sum(1 for r in in_quota if r["failover_triggered"])
    task_eval = [r for r in in_quota if r["task_passed"] is not None]
    task_ok = sum(1 for r in task_eval if r["task_passed"] == 1)

    ttft_vals = [float(r["ttft_ms"]) for r in succeeded if r["ttft_ms"] is not None]
    lat_vals = [float(r["e2e_ms"]) for r in succeeded]
    total_cost = round(float(attempt_cost_sum), 6)
    cost_per_ok = round(total_cost / len(succeeded), 6) if succeeded else 0.0

    return {
        "strategy_version": strategy_version,
        "total_requests": total,
        "in_quota_requests": len(in_quota),
        "quota_rejected_requests": len(quota_rej),
        "succeeded_requests": len(succeeded),
        "failed_requests": len(failed),
        "availability_pct": round(100.0 * len(succeeded) / len(in_quota), 2) if in_quota else 0.0,
        "failover_triggered_count": failover_cnt,
        "task_pass_rate_pct": round(100.0 * task_ok / len(task_eval), 2) if task_eval else 0.0,
        "ttft_p95_ms": percentile(ttft_vals, 95.0),
        "tp99_e2e_ms": percentile(lat_vals, 99.0),
        "tp99_sample_count": len(lat_vals),
        "total_cost_rmb": total_cost,
        "cost_per_success_rmb": cost_per_ok,
        "note": "模拟流量 / 模拟单价（费用由 upstream_attempts 逐次复算）",
    }


async def run_sc1(db: MaasDB, gw: MaasGateway) -> Dict[str, Any]:
    run_id = f"sc1_{uuid.uuid4().hex[:8]}"
    online_key = "sk-danmaku-online-001"
    with tempfile.TemporaryDirectory() as td:
        sb_db = MaasDB(db_path=os.path.join(td, "sb.db"))
        sb_gw = MaasGateway(
            db=sb_db,
            total_pool_slots=gw.total_pool_slots,
            failure_threshold=gw.failure_threshold,
            cooldown_sec=gw.cooldown_sec,
            ttft_timeout_ms=gw.ttft_timeout_ms,
            total_budget_ms=gw.total_budget_ms,
        )
        sb_db.set_node_faults("primary-a", 1, 0, 0)
        sb_db.set_node_faults("backup-b", 0, 0, 0)

        r1 = await sb_gw.invoke(online_key, "danmaku-guard", "弹幕内容：前方高能打卡", run_id=run_id, strategy_version="sc1_failover")
        r2 = await sb_gw.invoke(online_key, "danmaku-guard", "弹幕内容：恶意刷屏广告链接", run_id=run_id, strategy_version="sc1_failover")

        p_before = sb_gw.guard.get_circuit("primary-a").total_calls
        r3 = await sb_gw.invoke(online_key, "danmaku-guard", "弹幕内容：干杯！", run_id=run_id, strategy_version="sc1_failover")
        p_after = sb_gw.guard.get_circuit("primary-a").total_calls

        sb_db.set_node_faults("primary-a", 0, 0, 0)
        await asyncio.sleep(sb_gw.cooldown_sec + 0.05)
        r4 = await sb_gw.invoke(online_key, "danmaku-guard", "弹幕内容：三连支持UP主", run_id=run_id, strategy_version="sc1_failover")
        st_rec = sb_gw.guard.get_circuit("primary-a").state

        b_before = sb_gw.guard.get_circuit("backup-b").total_calls
        r5 = await sb_gw.invoke(
            online_key, "danmaku-guard", "弹幕内容：流中断测试样本",
            run_id=run_id, strategy_version="sc1_midstream",
            forced_node_faults={"primary-a": "midstream_drop"},
        )
        b_after = sb_gw.guard.get_circuit("backup-b").total_calls

        checks = {
            "pre_first_token_failover_ok": (r1.http_status == 200 and r1.final_node_id == "backup-b" and len(r1.attempts) == 2 and
                                            r2.http_status == 200 and r2.final_node_id == "backup-b" and len(r2.attempts) == 2),
            "zero_primary_calls_while_circuit_open": (p_after == p_before and
                                                      r3.http_status == 200 and r3.attempts[0]["status"] == "skipped_open"),
            "half_open_probe_restored_primary": (r4.http_status == 200 and r4.final_node_id == "primary-a" and st_rec == "CLOSED"),
            "midstream_drop_zero_backup_calls": (r5.status == "failed_stream" and b_after == b_before),
        }

        summary = {
            "run_id": run_id,
            "scenario": "主备 Failover + 熔断半开恢复 + 流中断不切备",
            "all_passed": all(checks.values()),
            "checks": checks,
            "trace_ids": [r1.request_id, r2.request_id, r3.request_id, r4.request_id, r5.request_id],
            "details": {
                "r1_failover": {"request_id": r1.request_id, "final_node": r1.final_node_id, "attempts": len(r1.attempts)},
                "r3_circuit_open": {"request_id": r3.request_id, "primary_calls_delta": p_after - p_before},
                "r4_recovered": {"request_id": r4.request_id, "final_node": r4.final_node_id, "circuit_state": st_rec},
                "r5_midstream": {"request_id": r5.request_id, "status": r5.status, "backup_calls_delta": b_after - b_before},
            },
        }
        sb_db.save_replay_run(run_id, "scenario_1_failover", summary)
        db.copy_run_from(sb_db, run_id)
        return summary


async def run_sc2(db: MaasDB, gw: MaasGateway) -> Dict[str, Any]:
    run_id = f"sc2_{uuid.uuid4().hex[:8]}"
    online_key = "sk-danmaku-online-001"
    batch_key = "sk-summary-batch-002"
    with tempfile.TemporaryDirectory() as td:
        sb_db = MaasDB(db_path=os.path.join(td, "sb.db"))
        sb_gw = MaasGateway(db=sb_db, total_pool_slots=gw.total_pool_slots)
        sb_db.update_tenant_quota("video_summary", rpm_limit=12, tpm_limit=1200, max_concurrency=2, allowed_aliases=["video-summary"])

        rpm_codes = []
        for i in range(13):
            r = await sb_gw.invoke(batch_key, "video-summary", f"短投稿摘要{i}", max_tokens=16,
                                   run_id=run_id, strategy_version="sc2_rpm", reserve_tok=20)
            rpm_codes.append((r.http_status, r.error_code))

        await sb_gw.reset_runtime()
        tpm_codes = []
        long_body = ("投稿视频字幕摘要测试" * 52)[:525]
        for i in range(6):
            r = await sb_gw.invoke(batch_key, "video-summary", f"{long_body}_{i}", max_tokens=24,
                                   run_id=run_id, strategy_version="sc2_tpm")
            tpm_codes.append((r.http_status, r.error_code))

        await sb_gw.reset_runtime()
        t_b1 = asyncio.create_task(sb_gw.invoke(batch_key, "video-summary", "批量长任务1", max_tokens=40,
                                                run_id=run_id, strategy_version="sc2_conc", extra_hold_ms=180, reserve_tok=60))
        t_b2 = asyncio.create_task(sb_gw.invoke(batch_key, "video-summary", "批量长任务2", max_tokens=40,
                                                run_id=run_id, strategy_version="sc2_conc", extra_hold_ms=180, reserve_tok=60))
        await asyncio.sleep(0.05)
        r_b3 = await sb_gw.invoke(batch_key, "video-summary", "批量第3条应被拒", max_tokens=40,
                                  run_id=run_id, strategy_version="sc2_conc", reserve_tok=60)
        r_online = await sb_gw.invoke(online_key, "danmaku-guard", "在线弹幕审核高优请求", max_tokens=40,
                                      run_id=run_id, strategy_version="sc2_conc")
        r_b1, r_b2 = await asyncio.gather(t_b1, t_b2)
        r_b4 = await sb_gw.invoke(batch_key, "video-summary", "释放后可再用", max_tokens=40,
                                  run_id=run_id, strategy_version="sc2_conc", reserve_tok=60)
        r_403 = await sb_gw.invoke(batch_key, "danmaku-guard", "越权调用弹幕审核模型", run_id=run_id, strategy_version="sc2_authz")

        checks = {
            "rpm_13th_returns_429_rpm_limit": (all(c[0] == 200 for c in rpm_codes[:12]) and rpm_codes[12] == (429, "RPM_LIMIT")),
            "tpm_6th_returns_429_tpm_limit": (all(c[0] == 200 for c in tpm_codes[:5]) and tpm_codes[5] == (429, "TPM_LIMIT")),
            "batch_3rd_blocked_while_online_succeeds": (
                r_b1.http_status == 200 and r_b2.http_status == 200 and
                r_b3.http_status == 429 and r_online.http_status == 200 and
                r_b4.http_status == 200 and sb_gw.guard.active_total == 0
            ),
            "unauthorized_model_returns_403_zero_upstream": (r_403.http_status == 403 and r_403.error_code == "MODEL_FORBIDDEN" and len(r_403.attempts) == 0),
        }

        summary = {
            "run_id": run_id,
            "scenario": "多租户 RPM/TPM 原子配额 + 3 槽位防抢占 + 403 权限隔离",
            "all_passed": all(checks.values()),
            "checks": checks,
            "details": {
                "rpm_13th": rpm_codes[12],
                "tpm_6th": tpm_codes[5],
                "concurrency_3rd_batch": [r_b3.http_status, r_b3.error_code],
                "concurrency_online_reserved": [r_online.http_status, r_online.final_node_id],
                "authz_403": [r_403.http_status, r_403.error_code, len(r_403.attempts)],
            },
        }
        sb_db.save_replay_run(run_id, "scenario_2_quota_isolation", summary)
        db.copy_run_from(sb_db, run_id)
        return summary


async def run_sc3(db: MaasDB, gw: MaasGateway) -> Dict[str, Any]:
    run_id = f"sc3_{uuid.uuid4().hex[:8]}"
    online_key = "sk-danmaku-online-001"
    batch_key = "sk-summary-batch-002"

    workload = []
    fault_idx = {5, 14, 23, 32, 41, 50, 62, 73, 84, 95}
    for i in range(100):
        if i % 5 < 3:
            prompt = f"弹幕样本#{i}: {'疑似恶意刷屏广告' if i % 4 == 0 else '干杯，UP主讲得很清楚！'}"
            workload.append((online_key, "danmaku-guard", prompt, i in fault_idx))
        else:
            prompt = f"投稿字幕#{i}: 深入解析 C++ 内存模型与无锁队列实战优化案例"
            workload.append((batch_key, "video-summary", prompt, i in fault_idx))

    with tempfile.TemporaryDirectory() as td:
        sb_db = MaasDB(db_path=os.path.join(td, "sb.db"))
        sb_gw = MaasGateway(db=sb_db, total_pool_slots=gw.total_pool_slots)
        sb_db.update_tenant_quota("video_summary", rpm_limit=500, tpm_limit=200000, max_concurrency=2, allowed_aliases=["video-summary"])

        for api_key, alias, prompt, has_fault in workload:
            sb_gw.guard.get_circuit("primary-a").consecutive_failures = 0
            sb_gw.guard.get_circuit("primary-a").state = "CLOSED"
            faults = {"primary-a": "error_503"} if has_fault else None
            await sb_gw.invoke(
                api_key, alias, prompt, max_tokens=48,
                enable_failover=False, run_id=run_id, strategy_version="A_primary_only",
                forced_node_faults=faults, evaluate_task=True,
            )

        await sb_gw.reset_runtime()
        for api_key, alias, prompt, has_fault in workload:
            sb_gw.guard.get_circuit("primary-a").consecutive_failures = 0
            sb_gw.guard.get_circuit("primary-a").state = "CLOSED"
            faults = {"primary-a": "error_503"} if has_fault else None
            await sb_gw.invoke(
                api_key, alias, prompt, max_tokens=48,
                enable_failover=True, run_id=run_id, strategy_version="B_primary_backup_failover",
                forced_node_faults=faults, evaluate_task=True,
            )

        slo_a = compute_slo_summary(sb_db, run_id, "A_primary_only")
        slo_b = compute_slo_summary(sb_db, run_id, "B_primary_backup_failover")

        checks = {
            "strategy_a_exact_90_of_100": (slo_a["succeeded_requests"] == 90 and slo_a["in_quota_requests"] == 100),
            "strategy_b_exact_100_of_100": (slo_b["succeeded_requests"] == 100 and slo_b["in_quota_requests"] == 100),
            "failover_count_exact_10": (slo_b["failover_triggered_count"] == 10),
            "availability_gain_10pp": (round(slo_b["availability_pct"] - slo_a["availability_pct"], 2) == 10.0),
        }

        summary = {
            "run_id": run_id,
            "scenario": "固定 100 条流量 A/B 回放：SLO 可用率、TTFT/TP99 与 Token 成本评测",
            "all_passed": all(checks.values()),
            "checks": checks,
            "strategy_a": slo_a,
            "strategy_b": slo_b,
            "delta": {
                "availability_pp": round(slo_b["availability_pct"] - slo_a["availability_pct"], 2),
                "cost_diff_rmb": round(slo_b["total_cost_rmb"] - slo_a["total_cost_rmb"], 6),
                "ttft_p95_diff_ms": round(slo_b["ttft_p95_ms"] - slo_a["ttft_p95_ms"], 2),
            },
            "csv_export_url": f"/api/replays/{run_id}/csv",
        }
        sb_db.save_replay_run(run_id, "scenario_3_ab_replay", summary)
        db.copy_run_from(sb_db, run_id)
        return summary


def export_replay_csv(db: MaasDB, run_id: str) -> str:
    with db.connect() as conn:
        rows = conn.execute(
            """SELECT request_id, strategy_version, tenant_id, alias_name, resolved_version,
                      status, error_code, final_node_id, failover_triggered, attempt_count,
                      ttft_ms, e2e_ms, input_tokens, output_tokens, total_cost_rmb, task_passed, created_at
               FROM request_logs WHERE run_id = ? ORDER BY rowid ASC""",
            (run_id,),
        ).fetchall()
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow([
        "request_id", "strategy_version", "tenant_id", "alias_name", "resolved_version",
        "status", "error_code", "final_node_id", "failover_triggered", "attempt_count",
        "ttft_ms", "e2e_ms", "input_tokens", "output_tokens", "total_cost_rmb", "task_passed", "created_at",
    ])
    for r in rows:
        writer.writerow(list(r))
    return buf.getvalue()
