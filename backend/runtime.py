import asyncio
import time
from collections import deque
from dataclasses import dataclass
from typing import Any, Deque, Dict, List, Optional, Tuple

from .db import MaasDB


@dataclass
class CircuitState:
    state: str = "CLOSED"
    gen: int = 0
    consecutive_failures: int = 0
    opened_at: float = 0.0
    probe_busy: bool = False
    total_calls: int = 0
    total_failures: int = 0


class RuntimeGuard:
    def __init__(
        self,
        db: MaasDB,
        total_pool_slots: int = 3,
        failure_threshold: int = 2,
        cooldown_sec: float = 0.35,
        ttft_timeout_ms: int = 120,
    ) -> None:
        self.db = db
        self.total_pool_slots = total_pool_slots
        self.failure_threshold = failure_threshold
        self.cooldown_sec = cooldown_sec
        self.ttft_timeout_ms = ttft_timeout_ms
        self._lock = asyncio.Lock()
        self.active_total: int = 0
        self._active_tenant: Dict[str, int] = {}
        self._rpm_win: Dict[str, Deque[float]] = {}
        self._tpm_win: Dict[str, List[List[Any]]] = {}
        self._circuits: Dict[str, CircuitState] = {}
        self._tpm_seq: int = 0

    async def reset(self) -> Tuple[bool, str]:
        async with self._lock:
            if self.active_total > 0:
                return False, f"Cannot reset while {self.active_total} request(s) in flight"
            self.active_total = 0
            self._active_tenant.clear()
            self._rpm_win.clear()
            self._tpm_win.clear()
            self._circuits.clear()
            return True, "ok"

    def get_circuit(self, node_id: str) -> CircuitState:
        if node_id not in self._circuits:
            self._circuits[node_id] = CircuitState()
        return self._circuits[node_id]

    def _prune_locked(self, tid: str, now: float) -> None:
        cutoff = now - 60.0
        rpm_q = self._rpm_win.setdefault(tid, deque())
        while rpm_q and rpm_q[0] <= cutoff:
            rpm_q.popleft()
        tpm_l = self._tpm_win.setdefault(tid, [])
        if tpm_l:
            self._tpm_win[tid] = [item for item in tpm_l if item[0] > cutoff]

    def snapshot(self) -> Dict[str, Any]:
        now = time.monotonic()
        tenants = self.db.list_tenants()
        nodes = self.db.list_nodes()

        tenant_usage = {}
        for t in tenants:
            tid = t["tenant_id"]
            cutoff = now - 60.0
            rpm_used = sum(1 for ts in self._rpm_win.get(tid, []) if ts > cutoff)
            tpm_used = sum(int(item[1]) for item in self._tpm_win.get(tid, []) if item[0] > cutoff)
            tenant_usage[tid] = {
                "display_name": t["display_name"],
                "priority_tier": t["priority_tier"],
                "rpm_used": rpm_used,
                "rpm_limit": t["rpm_limit"],
                "tpm_used": tpm_used,
                "tpm_limit": t["tpm_limit"],
                "active_concurrency": self._active_tenant.get(tid, 0),
                "max_concurrency": t["max_concurrency"],
                "reserved_slots": t["reserved_slots"],
            }

        node_states = {}
        for n in nodes:
            nid = n["node_id"]
            cs = self.get_circuit(nid)
            eff_state = cs.state
            if cs.state == "OPEN" and (now - cs.opened_at) >= self.cooldown_sec:
                eff_state = "HALF_OPEN_READY"
            node_states[nid] = {
                "version_id": n["version_id"],
                "role": n["role"],
                "circuit_state": eff_state,
                "consecutive_failures": cs.consecutive_failures,
                "total_calls": cs.total_calls,
                "total_failures": cs.total_failures,
                "inject_503": bool(n["inject_503"]),
                "inject_ttft_timeout": bool(n["inject_ttft_timeout"]),
                "inject_midstream_drop": bool(n["inject_midstream_drop"]),
            }

        return {
            "total_pool_slots": self.total_pool_slots,
            "active_total_slots": self.active_total,
            "failure_threshold": self.failure_threshold,
            "cooldown_sec": self.cooldown_sec,
            "ttft_timeout_ms": self.ttft_timeout_ms,
            "tenants": tenant_usage,
            "nodes": node_states,
        }

    async def admit_req(
        self,
        tenant: Dict[str, Any],
        alias_name: str,
        reserve_tokens: int,
    ) -> Tuple[bool, int, str, Optional[int]]:
        if alias_name not in tenant["allowed_aliases"]:
            return False, 403, "MODEL_FORBIDDEN", None

        tid = tenant["tenant_id"]
        async with self._lock:
            now = time.monotonic()
            self._prune_locked(tid, now)

            rpm_q = self._rpm_win[tid]
            if len(rpm_q) >= tenant["rpm_limit"]:
                return False, 429, "RPM_LIMIT", None

            tpm_l = self._tpm_win[tid]
            cur_tpm = sum(int(x[1]) for x in tpm_l)
            if cur_tpm + reserve_tokens > tenant["tpm_limit"]:
                return False, 429, "TPM_LIMIT", None

            cur_conc = self._active_tenant.get(tid, 0)
            if cur_conc >= tenant["max_concurrency"]:
                return False, 429, "CONCURRENCY_LIMIT", None

            if tenant["priority_tier"] == "batch":
                reserved = sum(
                    int(other["reserved_slots"])
                    for other in self.db.list_tenants()
                    if other["priority_tier"] == "online"
                )
                batch_cap = max(0, self.total_pool_slots - reserved)
                if self.active_total >= batch_cap:
                    return False, 429, "POOL_RESERVED_FOR_ONLINE", None
            else:
                if self.active_total >= self.total_pool_slots:
                    return False, 503, "POOL_SATURATED", None

            rpm_q.append(now)
            self._tpm_seq += 1
            entry_id = self._tpm_seq
            tpm_l.append([now, reserve_tokens, entry_id])
            self.active_total += 1
            self._active_tenant[tid] = cur_conc + 1
            return True, 200, "", entry_id

    async def settle_req(self, tid: str, entry_id: int, actual_tokens: int) -> None:
        async with self._lock:
            self.active_total = max(0, self.active_total - 1)
            self._active_tenant[tid] = max(0, self._active_tenant.get(tid, 0) - 1)
            for item in self._tpm_win.get(tid, []):
                if item[2] == entry_id:
                    item[1] = max(0, actual_tokens)
                    break

    async def acquire_node(self, node_id: str) -> Tuple[bool, bool, int, str]:
        async with self._lock:
            cs = self.get_circuit(node_id)
            now = time.monotonic()
            if cs.state == "CLOSED":
                return True, False, cs.gen, ""
            if cs.state == "OPEN":
                if (now - cs.opened_at) >= self.cooldown_sec:
                    cs.gen += 1
                    cs.state = "HALF_OPEN"
                    cs.probe_busy = True
                    return True, True, cs.gen, ""
                return False, False, cs.gen, "circuit_open"
            if cs.probe_busy:
                return False, False, cs.gen, "half_open_probe_busy"
            cs.probe_busy = True
            return True, True, cs.gen, ""

    async def cancel_probe(self, node_id: str, is_probe: bool, gen: int) -> None:
        if not is_probe:
            return
        async with self._lock:
            cs = self.get_circuit(node_id)
            if cs.gen == gen and cs.state == "HALF_OPEN":
                cs.probe_busy = False

    async def record_node(self, node_id: str, success: bool, is_probe: bool, gen: int) -> None:
        async with self._lock:
            cs = self.get_circuit(node_id)
            cs.total_calls += 1
            if not success:
                cs.total_failures += 1
            if gen != cs.gen:
                return
            if cs.state == "HALF_OPEN":
                if not is_probe:
                    return
                cs.probe_busy = False
                cs.gen += 1
                if success:
                    cs.consecutive_failures = 0
                    cs.state = "CLOSED"
                else:
                    cs.consecutive_failures += 1
                    cs.state = "OPEN"
                    cs.opened_at = time.monotonic()
                return
            if cs.state == "CLOSED":
                if success:
                    cs.consecutive_failures = 0
                else:
                    cs.consecutive_failures += 1
                    if cs.consecutive_failures >= self.failure_threshold:
                        cs.gen += 1
                        cs.state = "OPEN"
                        cs.opened_at = time.monotonic()
                        cs.probe_busy = False
