import asyncio
import json
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from .db import MaasDB
from .providers import (
    MidStreamErr,
    PreTokenErr,
    RealAdapter,
    SimAdapter,
    estimate_tokens,
)
from .runtime import RuntimeGuard


@dataclass
class GatewayResult:
    request_id: str
    http_status: int
    status: str
    error_code: str
    tenant_id: str
    alias_name: str
    resolved_version: str
    final_node_id: str
    failover_triggered: bool
    downgrade_triggered: bool
    ttft_ms: Optional[float]
    lat_ms: float
    input_tokens: int
    output_tokens: int
    total_cost_rmb: float
    text: str
    task_passed: Optional[bool]
    attempts: List[Dict[str, Any]] = field(default_factory=list)


class StreamSession:
    def __init__(self, gen_fn: Any, close_fn: Any) -> None:
        self._gen_fn = gen_fn
        self._close_fn = close_fn
        self._closed = False

    def events(self) -> Any:
        return self._gen_fn()

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        await asyncio.shield(self._close_fn())


def eval_quality(task_type: str, prompt: str, response_text: str) -> bool:
    try:
        obj = json.loads(response_text)
    except Exception:
        return False
    if task_type == "danmaku_audit":
        expected = "BLOCK" if any(kw in prompt for kw in ["刷屏", "辱骂", "外挂", "广告", "违禁"]) else "PASS"
        return obj.get("label") == expected and isinstance(obj.get("risk_score"), (int, float))
    return bool(obj.get("summary")) and isinstance(obj.get("tags"), list) and len(obj["tags"]) >= 1


class MaasGateway:
    def __init__(
        self,
        db: MaasDB,
        total_pool_slots: int = 3,
        failure_threshold: int = 2,
        cooldown_sec: float = 0.35,
        ttft_timeout_ms: int = 120,
        total_budget_ms: int = 400,
    ) -> None:
        self.db = db
        self.total_pool_slots = total_pool_slots
        self.failure_threshold = failure_threshold
        self.cooldown_sec = cooldown_sec
        self.ttft_timeout_ms = ttft_timeout_ms
        self.total_budget_ms = total_budget_ms
        self.sim_provider = SimAdapter()
        self.real_provider = RealAdapter()
        self.guard = RuntimeGuard(
            db=db,
            total_pool_slots=total_pool_slots,
            failure_threshold=failure_threshold,
            cooldown_sec=cooldown_sec,
            ttft_timeout_ms=ttft_timeout_ms,
        )

    async def reset_runtime(self) -> Tuple[bool, str]:
        return await self.guard.reset()

    def runtime_snap(self) -> Dict[str, Any]:
        return self.guard.snapshot()

    async def probe_node(self, node: Dict[str, Any]) -> Tuple[bool, str]:
        adapter = self.sim_provider if node["provider_type"] == "simulated" else self.real_provider
        t0 = time.monotonic()
        deadline = t0 + (self.total_budget_ms / 1000.0)
        ttft_end = t0 + (self.ttft_timeout_ms / 1000.0)
        aiter = adapter.stream_generate(
            node=node,
            prompt="探针验收样本：正常内容检测",
            task_type="danmaku_audit",
            max_tokens=32,
            ttft_timeout_ms=self.ttft_timeout_ms,
        ).__aiter__()
        got_text = False
        first_ms = 0.0
        try:
            while True:
                lim = min(deadline, ttft_end) if not got_text else deadline
                wait_s = lim - time.monotonic()
                if wait_s <= 0:
                    raise asyncio.TimeoutError()
                try:
                    ch = await asyncio.wait_for(aiter.__anext__(), timeout=wait_s)
                except StopAsyncIteration:
                    break
                if ch.delta_text:
                    if not got_text:
                        got_text = True
                        first_ms = round((time.monotonic() - t0) * 1000.0, 2)
                if ch.done:
                    break
            if not got_text:
                return False, f"Probe FAILED on {node['node_id']} (empty response)"
            return True, f"Probe OK on {node['node_id']} (TTFT={first_ms}ms)"
        except asyncio.TimeoutError:
            return False, f"Probe FAILED on {node['node_id']} (timeout > {self.ttft_timeout_ms}ms/{self.total_budget_ms}ms)"
        except (PreTokenErr, MidStreamErr) as e:
            return False, f"Probe FAILED on {node['node_id']} ({e.code})"
        finally:
            if hasattr(aiter, "aclose"):
                await aiter.aclose()

    def _calc_cost(self, model: Dict[str, Any], node: Dict[str, Any], in_tok: int, out_tok: int) -> float:
        mult = float(node.get("price_multiplier", 1.0))
        cost = (in_tok / 1000.0) * float(model["input_price_per_1k"]) + (out_tok / 1000.0) * float(model["output_price_per_1k"])
        return round(cost * mult, 6)

    def _build_plan(
        self,
        alias_cfg: Dict[str, Any],
        tenant: Dict[str, Any],
        enable_failover: bool,
        allow_down: bool,
        req_caps_list: Optional[List[str]],
    ) -> Tuple[List[Tuple[Dict[str, Any], Dict[str, Any], bool]], bool]:
        plan: List[Tuple[Dict[str, Any], Dict[str, Any], bool]] = []
        req_caps = set(req_caps_list or [])
        cap_miss = False

        primary_ver = alias_cfg["active_version"]
        primary_model = self.db.get_model(primary_ver)
        if primary_model and primary_model["status"] == "published":
            if req_caps.issubset(set(primary_model["capabilities"])):
                for n in self.db.ver_nodes(primary_ver):
                    if not enable_failover and n["role"] != "primary":
                        continue
                    plan.append((n, primary_model, False))
            elif req_caps:
                cap_miss = True

        if enable_failover and allow_down and tenant["allow_downgrade"] and alias_cfg.get("fallback_version"):
            fb_model = self.db.get_model(alias_cfg["fallback_version"])
            if fb_model and fb_model["status"] == "published":
                if req_caps.issubset(set(fb_model["capabilities"])):
                    for n in self.db.ver_nodes(fb_model["version_id"]):
                        plan.append((n, fb_model, True))
                elif req_caps:
                    cap_miss = True
        return plan, (cap_miss and len(plan) == 0)

    async def _admit_or_fail(
        self,
        req_id: str,
        t_start: float,
        api_key: str,
        alias_name: str,
        prompt: str,
        max_tokens: int,
        run_id: str,
        strategy_version: str,
        reserve_tok: Optional[int],
    ) -> Tuple[Optional[Dict[str, Any]], Optional[int], Optional[GatewayResult]]:
        tenant = self.db.tenant_by_key(api_key)
        if not tenant:
            return None, None, GatewayResult(
                request_id=req_id, http_status=401, status="rejected_401", error_code="INVALID_API_KEY",
                tenant_id="unknown", alias_name=alias_name, resolved_version="", final_node_id="",
                failover_triggered=False, downgrade_triggered=False, ttft_ms=None, lat_ms=0.0,
                input_tokens=0, output_tokens=0, total_cost_rmb=0.0, text="", task_passed=None,
            )

        tid = tenant["tenant_id"]
        res_tok = reserve_tok if reserve_tok is not None else (estimate_tokens(prompt) + max_tokens)
        admitted, code, err, entry_id = await self.guard.admit_req(tenant, alias_name, res_tok)
        if not admitted:
            lat = round((time.monotonic() - t_start) * 1000.0, 2)
            st_str = f"rejected_{code}"
            res = GatewayResult(
                request_id=req_id, http_status=code, status=st_str, error_code=err,
                tenant_id=tid, alias_name=alias_name, resolved_version="", final_node_id="",
                failover_triggered=False, downgrade_triggered=False, ttft_ms=None, lat_ms=lat,
                input_tokens=0, output_tokens=0, total_cost_rmb=0.0, text="", task_passed=None, attempts=[],
            )
            self.db.save_req_log(
                {
                    "request_id": req_id, "run_id": run_id, "tenant_id": tid, "alias_name": alias_name,
                    "strategy_version": strategy_version, "status": st_str, "error_code": err, "e2e_ms": lat,
                },
                [],
            )
            return None, None, res
        return tenant, entry_id, None

    async def open_stream(
        self,
        api_key: str,
        alias_name: str,
        prompt: str,
        max_tokens: int = 128,
        enable_failover: bool = True,
        allow_down: bool = False,
        required_capabilities: Optional[List[str]] = None,
        run_id: str = "",
        strategy_version: str = "failover_v1",
        forced_node_faults: Optional[Dict[str, str]] = None,
        extra_hold_ms: int = 0,
        evaluate_task: bool = True,
        reserve_tok: Optional[int] = None,
    ) -> Tuple[Optional[GatewayResult], Optional[StreamSession]]:
        req_id = f"req_{uuid.uuid4().hex[:12]}"
        t_start = time.monotonic()
        tenant, entry_id, fail_res = await self._admit_or_fail(
            req_id, t_start, api_key, alias_name, prompt, max_tokens, run_id, strategy_version, reserve_tok
        )
        if fail_res is not None:
            return fail_res, None

        tid = tenant["tenant_id"]
        task_type = "danmaku_audit" if alias_name == "danmaku-guard" else "video_summary"
        attempts: List[Dict[str, Any]] = []
        failover_hit = False
        down_hit = False
        req_status = "failed_502"
        req_error = "ALL_UPSTREAMS_FAILED"
        http_status = 502
        final_ver = ""
        handed_off = False
        released = False
        active_aiter = None
        active_probe: Optional[Tuple[str, bool, int]] = None

        async def release_once(tokens: int) -> None:
            nonlocal released
            if released or entry_id is None:
                return
            released = True
            await self.guard.settle_req(tid, entry_id, tokens)

        try:
            alias_cfg = self.db.get_alias(alias_name)
            if not alias_cfg:
                await release_once(0)
                lat = round((time.monotonic() - t_start) * 1000.0, 2)
                res = GatewayResult(
                    request_id=req_id, http_status=404, status="failed_404", error_code="ALIAS_NOT_FOUND",
                    tenant_id=tid, alias_name=alias_name, resolved_version="", final_node_id="",
                    failover_triggered=False, downgrade_triggered=False, ttft_ms=None, lat_ms=lat,
                    input_tokens=0, output_tokens=0, total_cost_rmb=0.0, text="", task_passed=False if evaluate_task else None,
                )
                self.db.save_req_log(
                    {
                        "request_id": req_id, "run_id": run_id, "tenant_id": tid, "alias_name": alias_name,
                        "strategy_version": strategy_version, "status": "failed_404", "error_code": "ALIAS_NOT_FOUND",
                        "e2e_ms": lat, "task_passed": 0 if evaluate_task else None,
                    },
                    [],
                )
                return res, None

            final_ver = alias_cfg["active_version"]
            plan, cap_miss = self._build_plan(alias_cfg, tenant, enable_failover, allow_down, required_capabilities)
            if cap_miss:
                req_status, req_error, http_status = "rejected_400", "CAPABILITY_UNSATISFIED", 400
            deadline = t_start + (self.total_budget_ms / 1000.0)

            for plan_idx, (node, model, is_down) in enumerate(plan):
                rem_sec = deadline - time.monotonic()
                if rem_sec <= 0.01:
                    req_status, req_error, http_status = "failed_504", "TOTAL_TIMEOUT_BUDGET_EXCEEDED", 504
                    break

                allowed, is_probe, gen, skip_reason = await self.guard.acquire_node(node["node_id"])
                if not allowed:
                    attempts.append({
                        "node_id": node["node_id"], "version_id": model["version_id"], "status": "skipped_open",
                        "error_detail": skip_reason, "ttft_ms": None, "duration_ms": 0.0,
                        "input_tokens": 0, "output_tokens": 0, "cost_rmb": 0.0,
                    })
                    if plan_idx == 0:
                        failover_hit = True
                    continue

                if plan_idx > 0:
                    failover_hit = True
                if is_down:
                    down_hit = True

                active_probe = (node["node_id"], is_probe, gen)
                att_start = time.monotonic()
                adapter = self.sim_provider if node["provider_type"] == "simulated" else self.real_provider
                forced = (forced_node_faults or {}).get(node["node_id"])
                eff_ttft = int(min(self.ttft_timeout_ms, max(15, rem_sec * 1000.0)))
                ttft_end = att_start + (eff_ttft / 1000.0)

                aiter = adapter.stream_generate(
                    node=node, prompt=prompt, task_type=task_type, max_tokens=max_tokens,
                    ttft_timeout_ms=eff_ttft, forced_fault=forced, extra_hold_ms=extra_hold_ms,
                ).__aiter__()
                active_aiter = aiter

                try:
                    wait_s = min(deadline, ttft_end) - time.monotonic()
                    if wait_s <= 0:
                        raise asyncio.TimeoutError()
                    first_ch = await asyncio.wait_for(aiter.__anext__(), timeout=wait_s)
                    while not first_ch.delta_text and not first_ch.done:
                        wait_s = min(deadline, ttft_end) - time.monotonic()
                        if wait_s <= 0:
                            raise asyncio.TimeoutError()
                        first_ch = await asyncio.wait_for(aiter.__anext__(), timeout=wait_s)
                except asyncio.TimeoutError:
                    if hasattr(aiter, "aclose"):
                        await aiter.aclose()
                    active_aiter, active_probe = None, None
                    att_dur = round((time.monotonic() - att_start) * 1000.0, 2)
                    hit_total = time.monotonic() >= deadline
                    err_k = "total_timeout" if hit_total else "ttft_timeout"
                    attempts.append({
                        "node_id": node["node_id"], "version_id": model["version_id"], "status": err_k,
                        "error_detail": "deadline exceeded before first chunk", "ttft_ms": None, "duration_ms": att_dur,
                        "input_tokens": 0, "output_tokens": 0, "cost_rmb": 0.0,
                    })
                    await self.guard.record_node(node["node_id"], False, is_probe, gen)
                    req_status, http_status = "failed_504", 504
                    req_error = "TOTAL_TIMEOUT_BUDGET_EXCEEDED" if hit_total else "ttft_timeout"
                    if hit_total:
                        break
                    continue
                except PreTokenErr as e:
                    if hasattr(aiter, "aclose"):
                        await aiter.aclose()
                    active_aiter, active_probe = None, None
                    att_dur = round((time.monotonic() - att_start) * 1000.0, 2)
                    attempts.append({
                        "node_id": node["node_id"], "version_id": model["version_id"], "status": e.code,
                        "error_detail": e.message, "ttft_ms": None, "duration_ms": att_dur,
                        "input_tokens": 0, "output_tokens": 0, "cost_rmb": 0.0,
                    })
                    await self.guard.record_node(node["node_id"], False, is_probe, gen)
                    req_error = e.code
                    req_status = "failed_504" if e.code == "ttft_timeout" else "failed_502"
                    http_status = 504 if e.code == "ttft_timeout" else 502
                    continue
                except StopAsyncIteration:
                    if hasattr(aiter, "aclose"):
                        await aiter.aclose()
                    active_aiter, active_probe = None, None
                    await self.guard.record_node(node["node_id"], False, is_probe, gen)
                    continue

                att_ttft = round((time.monotonic() - att_start) * 1000.0, 2)
                first_ms = round((time.monotonic() - t_start) * 1000.0, 2)
                handed_off = True
                active_aiter, active_probe = None, None
                st_box = {"in": first_ch.input_tokens, "out": first_ch.output_tokens, "done": False}

                async def close_session() -> None:
                    if hasattr(aiter, "aclose"):
                        await aiter.aclose()
                    if not st_box["done"]:
                        await self.guard.cancel_probe(node["node_id"], is_probe, gen)
                    used = st_box["in"] + st_box["out"]
                    await release_once(used if used > 0 else (reserve_tok or 0))

                async def sse_events():
                    pieces = [first_ch.delta_text] if first_ch.delta_text else []
                    try:
                        if first_ch.delta_text:
                            yield {
                                "request_id": req_id, "node": node["node_id"], "version": model["version_id"],
                                "delta": first_ch.delta_text, "ttft_ms": first_ms,
                            }
                        if not first_ch.done:
                            while True:
                                rem = deadline - time.monotonic()
                                if rem <= 0:
                                    raise asyncio.TimeoutError()
                                try:
                                    ch = await asyncio.wait_for(aiter.__anext__(), timeout=rem)
                                except StopAsyncIteration:
                                    break
                                st_box["in"] = ch.input_tokens
                                st_box["out"] = ch.output_tokens
                                if ch.delta_text:
                                    pieces.append(ch.delta_text)
                                    yield {
                                        "request_id": req_id, "node": node["node_id"], "version": model["version_id"],
                                        "delta": ch.delta_text,
                                    }
                                if ch.done:
                                    break
                        att_in, att_out = st_box["in"], st_box["out"]
                        att_dur = round((time.monotonic() - att_start) * 1000.0, 2)
                        att_cost = self._calc_cost(model, node, att_in, att_out)
                        attempts.append({
                            "node_id": node["node_id"], "version_id": model["version_id"], "status": "success",
                            "error_detail": "half_open_probe_ok" if is_probe else "", "ttft_ms": att_ttft,
                            "duration_ms": att_dur, "input_tokens": att_in, "output_tokens": att_out, "cost_rmb": att_cost,
                        })
                        st_box["done"] = True
                        await self.guard.record_node(node["node_id"], True, is_probe, gen)
                        lat = round((time.monotonic() - t_start) * 1000.0, 2)
                        full_txt = "".join(pieces)
                        tp = eval_quality(task_type, prompt, full_txt) if evaluate_task else None
                        self.db.save_req_log(
                            {
                                "request_id": req_id, "run_id": run_id, "tenant_id": tid, "alias_name": alias_name,
                                "resolved_version": model["version_id"], "strategy_version": strategy_version,
                                "status": "success", "error_code": "", "final_node_id": node["node_id"],
                                "failover_triggered": int(failover_hit), "downgrade_triggered": int(down_hit),
                                "attempt_count": len(attempts), "ttft_ms": first_ms, "e2e_ms": lat,
                                "input_tokens": att_in, "output_tokens": att_out, "total_cost_rmb": att_cost,
                                "task_passed": (1 if tp else 0) if tp is not None else None,
                                "response_preview": full_txt[:180],
                            },
                            attempts,
                        )
                        yield {
                            "done": True, "request_id": req_id, "node": node["node_id"], "ttft_ms": first_ms,
                            "e2e_ms": lat, "cost_rmb": att_cost, "failover_triggered": failover_hit,
                        }
                    except asyncio.TimeoutError:
                        att_in, att_out = st_box["in"], st_box["out"]
                        att_dur = round((time.monotonic() - att_start) * 1000.0, 2)
                        att_cost = self._calc_cost(model, node, att_in, att_out)
                        attempts.append({
                            "node_id": node["node_id"], "version_id": model["version_id"], "status": "total_timeout",
                            "error_detail": "deadline exceeded mid-stream", "ttft_ms": att_ttft, "duration_ms": att_dur,
                            "input_tokens": att_in, "output_tokens": att_out, "cost_rmb": att_cost,
                        })
                        st_box["done"] = True
                        await self.guard.record_node(node["node_id"], False, is_probe, gen)
                        lat = round((time.monotonic() - t_start) * 1000.0, 2)
                        self.db.save_req_log(
                            {
                                "request_id": req_id, "run_id": run_id, "tenant_id": tid, "alias_name": alias_name,
                                "resolved_version": model["version_id"], "strategy_version": strategy_version,
                                "status": "failed_504", "error_code": "TOTAL_TIMEOUT_BUDGET_EXCEEDED", "final_node_id": node["node_id"],
                                "failover_triggered": int(failover_hit), "downgrade_triggered": int(down_hit),
                                "attempt_count": len(attempts), "ttft_ms": first_ms, "e2e_ms": lat,
                                "input_tokens": att_in, "output_tokens": att_out, "total_cost_rmb": att_cost,
                                "task_passed": 0 if evaluate_task else None, "response_preview": "".join(pieces)[:180],
                            },
                            attempts,
                        )
                        yield {
                            "done": True, "request_id": req_id, "node": node["node_id"],
                            "error_code": "TOTAL_TIMEOUT_BUDGET_EXCEEDED", "error": "deadline exceeded mid-stream",
                            "ttft_ms": first_ms, "e2e_ms": lat,
                        }
                    except MidStreamErr as e:
                        st_box["in"], st_box["out"] = e.input_tokens, e.output_tokens
                        att_in, att_out = e.input_tokens, e.output_tokens
                        att_dur = round((time.monotonic() - att_start) * 1000.0, 2)
                        att_cost = self._calc_cost(model, node, att_in, att_out)
                        attempts.append({
                            "node_id": node["node_id"], "version_id": model["version_id"], "status": e.code,
                            "error_detail": e.message, "ttft_ms": att_ttft, "duration_ms": att_dur,
                            "input_tokens": att_in, "output_tokens": att_out, "cost_rmb": att_cost,
                        })
                        st_box["done"] = True
                        await self.guard.record_node(node["node_id"], False, is_probe, gen)
                        lat = round((time.monotonic() - t_start) * 1000.0, 2)
                        self.db.save_req_log(
                            {
                                "request_id": req_id, "run_id": run_id, "tenant_id": tid, "alias_name": alias_name,
                                "resolved_version": model["version_id"], "strategy_version": strategy_version,
                                "status": "failed_stream", "error_code": "MIDSTREAM_DISCONNECT", "final_node_id": node["node_id"],
                                "failover_triggered": int(failover_hit), "downgrade_triggered": int(down_hit),
                                "attempt_count": len(attempts), "ttft_ms": first_ms, "e2e_ms": lat,
                                "input_tokens": att_in, "output_tokens": att_out, "total_cost_rmb": att_cost,
                                "task_passed": 0 if evaluate_task else None, "response_preview": "".join(pieces)[:180],
                            },
                            attempts,
                        )
                        yield {
                            "done": True, "request_id": req_id, "node": node["node_id"],
                            "error_code": "MIDSTREAM_DISCONNECT", "error": e.message, "ttft_ms": first_ms, "e2e_ms": lat,
                        }
                    finally:
                        await close_session()

                return None, StreamSession(sse_events, close_session)

            await release_once(reserve_tok or 0)
            lat = round((time.monotonic() - t_start) * 1000.0, 2)
            res = GatewayResult(
                request_id=req_id, http_status=http_status, status=req_status, error_code=req_error,
                tenant_id=tid, alias_name=alias_name, resolved_version=final_ver, final_node_id="",
                failover_triggered=failover_hit, downgrade_triggered=down_hit,
                ttft_ms=None, lat_ms=lat, input_tokens=0, output_tokens=0, total_cost_rmb=0.0,
                text="", task_passed=False if evaluate_task else None, attempts=attempts,
            )
            self.db.save_req_log(
                {
                    "request_id": req_id, "run_id": run_id, "tenant_id": tid, "alias_name": alias_name,
                    "resolved_version": final_ver, "strategy_version": strategy_version,
                    "status": req_status, "error_code": req_error, "final_node_id": "",
                    "failover_triggered": int(failover_hit), "downgrade_triggered": int(down_hit),
                    "attempt_count": len(attempts), "ttft_ms": None, "e2e_ms": lat,
                    "task_passed": 0 if evaluate_task else None,
                },
                attempts,
            )
            return res, None
        finally:
            if not handed_off:
                async def cleanup_open() -> None:
                    if active_aiter is not None and hasattr(active_aiter, "aclose"):
                        await active_aiter.aclose()
                    if active_probe is not None:
                        await self.guard.cancel_probe(*active_probe)
                    await release_once(reserve_tok or 0)
                await asyncio.shield(cleanup_open())

    async def invoke(
        self,
        api_key: str,
        alias_name: str,
        prompt: str,
        max_tokens: int = 128,
        enable_failover: bool = True,
        allow_down: bool = False,
        required_capabilities: Optional[List[str]] = None,
        run_id: str = "",
        strategy_version: str = "failover_v1",
        forced_node_faults: Optional[Dict[str, str]] = None,
        extra_hold_ms: int = 0,
        evaluate_task: bool = True,
        reserve_tok: Optional[int] = None,
    ) -> GatewayResult:
        req_id = f"req_{uuid.uuid4().hex[:12]}"
        t_start = time.monotonic()
        tenant, entry_id, fail_res = await self._admit_or_fail(
            req_id, t_start, api_key, alias_name, prompt, max_tokens, run_id, strategy_version, reserve_tok
        )
        if fail_res is not None:
            return fail_res

        tid = tenant["tenant_id"]
        task_type = "danmaku_audit" if alias_name == "danmaku-guard" else "video_summary"
        attempts: List[Dict[str, Any]] = []
        total_in = 0
        total_out = 0
        total_cost = 0.0
        settle_tok = 0
        final_text = ""
        final_node = ""
        final_ver = ""
        first_ms: Optional[float] = None
        failover_hit = False
        down_hit = False
        req_status = "failed_502"
        req_error = "ALL_UPSTREAMS_FAILED"
        http_status = 502

        try:
            alias_cfg = self.db.get_alias(alias_name)
            if not alias_cfg:
                req_status, req_error, http_status = "failed_404", "ALIAS_NOT_FOUND", 404
            else:
                final_ver = alias_cfg["active_version"]
                plan, cap_miss = self._build_plan(alias_cfg, tenant, enable_failover, allow_down, required_capabilities)
                if cap_miss:
                    req_status, req_error, http_status = "rejected_400", "CAPABILITY_UNSATISFIED", 400
                deadline = t_start + (self.total_budget_ms / 1000.0)

                for plan_idx, (node, model, is_down) in enumerate(plan):
                    rem_sec = deadline - time.monotonic()
                    if rem_sec <= 0.01:
                        req_status, req_error, http_status = "failed_504", "TOTAL_TIMEOUT_BUDGET_EXCEEDED", 504
                        break

                    allowed, is_probe, gen, skip_reason = await self.guard.acquire_node(node["node_id"])
                    if not allowed:
                        attempts.append({
                            "node_id": node["node_id"], "version_id": model["version_id"], "status": "skipped_open",
                            "error_detail": skip_reason, "ttft_ms": None, "duration_ms": 0.0,
                            "input_tokens": 0, "output_tokens": 0, "cost_rmb": 0.0,
                        })
                        if plan_idx == 0:
                            failover_hit = True
                        continue

                    if plan_idx > 0:
                        failover_hit = True
                    if is_down:
                        down_hit = True

                    att_start = time.monotonic()
                    att_ttft: Optional[float] = None
                    emitted_any = False
                    pieces: List[str] = []
                    att_in = 0
                    att_out = 0
                    adapter = self.sim_provider if node["provider_type"] == "simulated" else self.real_provider
                    forced = (forced_node_faults or {}).get(node["node_id"])
                    eff_ttft = int(min(self.ttft_timeout_ms, max(15, rem_sec * 1000.0)))
                    ttft_end = att_start + (eff_ttft / 1000.0)
                    done_rec = False
                    aiter = adapter.stream_generate(
                        node=node, prompt=prompt, task_type=task_type, max_tokens=max_tokens,
                        ttft_timeout_ms=eff_ttft, forced_fault=forced, extra_hold_ms=extra_hold_ms,
                    ).__aiter__()

                    try:
                        while True:
                            lim = min(deadline, ttft_end) if not emitted_any else deadline
                            wait_s = lim - time.monotonic()
                            if wait_s <= 0:
                                raise asyncio.TimeoutError()
                            try:
                                chunk = await asyncio.wait_for(aiter.__anext__(), timeout=wait_s)
                            except StopAsyncIteration:
                                break
                            att_in = chunk.input_tokens
                            att_out = chunk.output_tokens
                            if chunk.delta_text:
                                if not emitted_any:
                                    emitted_any = True
                                    att_ttft = round((time.monotonic() - att_start) * 1000.0, 2)
                                    first_ms = round((time.monotonic() - t_start) * 1000.0, 2)
                                pieces.append(chunk.delta_text)
                            if chunk.done:
                                break

                        att_dur = round((time.monotonic() - att_start) * 1000.0, 2)
                        att_cost = self._calc_cost(model, node, att_in, att_out)
                        total_in += att_in
                        total_out += att_out
                        total_cost = round(total_cost + att_cost, 6)
                        settle_tok = total_in + total_out
                        attempts.append({
                            "node_id": node["node_id"], "version_id": model["version_id"], "status": "success",
                            "error_detail": "half_open_probe_ok" if is_probe else "", "ttft_ms": att_ttft,
                            "duration_ms": att_dur, "input_tokens": att_in, "output_tokens": att_out, "cost_rmb": att_cost,
                        })
                        done_rec = True
                        await self.guard.record_node(node["node_id"], True, is_probe, gen)
                        final_text = "".join(pieces)
                        final_node = node["node_id"]
                        final_ver = model["version_id"]
                        req_status, req_error, http_status = "success", "", 200
                        break

                    except asyncio.TimeoutError:
                        att_dur = round((time.monotonic() - att_start) * 1000.0, 2)
                        hit_total = time.monotonic() >= deadline
                        err_k = "total_timeout" if (emitted_any or hit_total) else "ttft_timeout"
                        att_cost = self._calc_cost(model, node, att_in, att_out) if emitted_any else 0.0
                        if emitted_any:
                            total_in += att_in
                            total_out += att_out
                            total_cost = round(total_cost + att_cost, 6)
                            settle_tok = total_in + total_out
                        attempts.append({
                            "node_id": node["node_id"], "version_id": model["version_id"], "status": err_k,
                            "error_detail": "deadline exceeded", "ttft_ms": att_ttft, "duration_ms": att_dur,
                            "input_tokens": att_in if emitted_any else 0, "output_tokens": att_out if emitted_any else 0,
                            "cost_rmb": att_cost,
                        })
                        done_rec = True
                        await self.guard.record_node(node["node_id"], False, is_probe, gen)
                        req_status, http_status = "failed_504", 504
                        req_error = "TOTAL_TIMEOUT_BUDGET_EXCEEDED" if (emitted_any or hit_total) else "ttft_timeout"
                        if emitted_any:
                            final_node, final_ver = node["node_id"], model["version_id"]
                            break
                        if hit_total:
                            break
                        continue

                    except PreTokenErr as e:
                        att_dur = round((time.monotonic() - att_start) * 1000.0, 2)
                        attempts.append({
                            "node_id": node["node_id"], "version_id": model["version_id"], "status": e.code,
                            "error_detail": e.message, "ttft_ms": None, "duration_ms": att_dur,
                            "input_tokens": 0, "output_tokens": 0, "cost_rmb": 0.0,
                        })
                        done_rec = True
                        await self.guard.record_node(node["node_id"], False, is_probe, gen)
                        req_error = e.code
                        req_status = "failed_504" if e.code == "ttft_timeout" else "failed_502"
                        http_status = 504 if e.code == "ttft_timeout" else 502
                        continue

                    except MidStreamErr as e:
                        att_dur = round((time.monotonic() - att_start) * 1000.0, 2)
                        att_cost = self._calc_cost(model, node, e.input_tokens, e.output_tokens)
                        total_in += e.input_tokens
                        total_out += e.output_tokens
                        total_cost = round(total_cost + att_cost, 6)
                        settle_tok = total_in + total_out
                        attempts.append({
                            "node_id": node["node_id"], "version_id": model["version_id"], "status": e.code,
                            "error_detail": e.message, "ttft_ms": att_ttft, "duration_ms": att_dur,
                            "input_tokens": e.input_tokens, "output_tokens": e.output_tokens, "cost_rmb": att_cost,
                        })
                        done_rec = True
                        await self.guard.record_node(node["node_id"], False, is_probe, gen)
                        final_node, final_ver = node["node_id"], model["version_id"]
                        req_status, req_error, http_status = "failed_stream", "MIDSTREAM_DISCONNECT", 502
                        break
                    finally:
                        async def cleanup_att() -> None:
                            if hasattr(aiter, "aclose"):
                                await aiter.aclose()
                            if not done_rec:
                                await self.guard.cancel_probe(node["node_id"], is_probe, gen)
                        await asyncio.shield(cleanup_att())
        finally:
            if entry_id is not None:
                val = settle_tok if settle_tok > 0 else (reserve_tok or 0)
                await asyncio.shield(self.guard.settle_req(tid, entry_id, val))

        lat = round((time.monotonic() - t_start) * 1000.0, 2)
        task_passed: Optional[bool] = None
        if evaluate_task:
            task_passed = eval_quality(task_type, prompt, final_text) if req_status == "success" else False

        self.db.save_req_log(
            {
                "request_id": req_id, "run_id": run_id, "tenant_id": tid, "alias_name": alias_name,
                "resolved_version": final_ver, "strategy_version": strategy_version,
                "status": req_status, "error_code": req_error, "final_node_id": final_node,
                "failover_triggered": int(failover_hit), "downgrade_triggered": int(down_hit),
                "attempt_count": len(attempts), "ttft_ms": first_ms, "e2e_ms": lat,
                "input_tokens": total_in, "output_tokens": total_out, "total_cost_rmb": total_cost,
                "cost_unknown": 0, "task_passed": (1 if task_passed else 0) if task_passed is not None else None,
                "response_preview": final_text[:180],
            },
            attempts,
        )

        return GatewayResult(
            request_id=req_id, http_status=http_status, status=req_status, error_code=req_error,
            tenant_id=tid, alias_name=alias_name, resolved_version=final_ver, final_node_id=final_node,
            failover_triggered=failover_hit, downgrade_triggered=down_hit, ttft_ms=first_ms, lat_ms=lat,
            input_tokens=total_in, output_tokens=total_out, total_cost_rmb=total_cost,
            text=final_text, task_passed=task_passed, attempts=attempts,
        )
