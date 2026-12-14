from contextlib import contextmanager
import json
import math
import os
import sqlite3
from datetime import datetime
from typing import Any, Dict, Iterator, List, Optional, Tuple

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_DB_PATH = os.path.join(BASE_DIR, "data", "maas_platform.db")


def utc_now_str() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


class MaasDB:
    def __init__(self, db_path: str = DEFAULT_DB_PATH) -> None:
        self.db_path = db_path
        os.makedirs(os.path.dirname(os.path.abspath(db_path)), exist_ok=True)
        self._init_schema()
        self._seed_defaults()

    @contextmanager
    def connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.db_path, timeout=5.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys=ON;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        try:
            with conn:
                yield conn
        finally:
            conn.close()

    def _init_schema(self) -> None:
        with self.connect() as conn:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS model_versions (
                    version_id          TEXT PRIMARY KEY,
                    model_family        TEXT NOT NULL,
                    spec_tier           TEXT NOT NULL,
                    status              TEXT NOT NULL,
                    capabilities_json   TEXT NOT NULL,
                    input_price_per_1k  REAL NOT NULL,
                    output_price_per_1k REAL NOT NULL,
                    probe_passed        INTEGER NOT NULL DEFAULT 0,
                    probe_note          TEXT NOT NULL DEFAULT '',
                    created_at          TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS service_aliases (
                    alias_name          TEXT PRIMARY KEY,
                    active_version      TEXT NOT NULL,
                    previous_version    TEXT NOT NULL DEFAULT '',
                    fallback_version    TEXT NOT NULL DEFAULT '',
                    updated_at          TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS upstream_nodes (
                    node_id             TEXT PRIMARY KEY,
                    version_id          TEXT NOT NULL,
                    role                TEXT NOT NULL,
                    provider_type       TEXT NOT NULL,
                    base_ttft_ms        INTEGER NOT NULL DEFAULT 35,
                    per_token_ms        INTEGER NOT NULL DEFAULT 4,
                    price_multiplier    REAL NOT NULL DEFAULT 1.0,
                    inject_503          INTEGER NOT NULL DEFAULT 0,
                    inject_ttft_timeout INTEGER NOT NULL DEFAULT 0,
                    inject_midstream_drop INTEGER NOT NULL DEFAULT 0,
                    updated_at          TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS tenants (
                    tenant_id           TEXT PRIMARY KEY,
                    display_name        TEXT NOT NULL,
                    api_key             TEXT NOT NULL UNIQUE,
                    priority_tier       TEXT NOT NULL,
                    allowed_aliases_json TEXT NOT NULL,
                    allow_downgrade     INTEGER NOT NULL DEFAULT 0,
                    rpm_limit           INTEGER NOT NULL,
                    tpm_limit           INTEGER NOT NULL,
                    max_concurrency     INTEGER NOT NULL,
                    reserved_slots      INTEGER NOT NULL DEFAULT 0,
                    updated_at          TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS audit_logs (
                    audit_id            INTEGER PRIMARY KEY AUTOINCREMENT,
                    actor               TEXT NOT NULL,
                    action              TEXT NOT NULL,
                    target              TEXT NOT NULL,
                    detail_json         TEXT NOT NULL,
                    created_at          TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS request_logs (
                    request_id          TEXT PRIMARY KEY,
                    run_id              TEXT NOT NULL DEFAULT '',
                    tenant_id           TEXT NOT NULL,
                    alias_name          TEXT NOT NULL,
                    resolved_version    TEXT NOT NULL DEFAULT '',
                    strategy_version    TEXT NOT NULL DEFAULT 'failover_v1',
                    status              TEXT NOT NULL,
                    error_code          TEXT NOT NULL DEFAULT '',
                    final_node_id       TEXT NOT NULL DEFAULT '',
                    failover_triggered  INTEGER NOT NULL DEFAULT 0,
                    downgrade_triggered INTEGER NOT NULL DEFAULT 0,
                    attempt_count       INTEGER NOT NULL DEFAULT 0,
                    ttft_ms             REAL,
                    e2e_ms              REAL NOT NULL DEFAULT 0.0,
                    input_tokens        INTEGER NOT NULL DEFAULT 0,
                    output_tokens       INTEGER NOT NULL DEFAULT 0,
                    total_cost_rmb      REAL NOT NULL DEFAULT 0.0,
                    cost_unknown        INTEGER NOT NULL DEFAULT 0,
                    task_passed         INTEGER,
                    response_preview    TEXT NOT NULL DEFAULT '',
                    created_at          TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS upstream_attempts (
                    attempt_id          INTEGER PRIMARY KEY AUTOINCREMENT,
                    request_id          TEXT NOT NULL,
                    attempt_index       INTEGER NOT NULL,
                    node_id             TEXT NOT NULL,
                    version_id          TEXT NOT NULL,
                    status              TEXT NOT NULL,
                    error_detail        TEXT NOT NULL DEFAULT '',
                    ttft_ms             REAL,
                    duration_ms         REAL NOT NULL DEFAULT 0.0,
                    input_tokens        INTEGER NOT NULL DEFAULT 0,
                    output_tokens       INTEGER NOT NULL DEFAULT 0,
                    cost_rmb            REAL NOT NULL DEFAULT 0.0,
                    created_at          TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS replay_runs (
                    run_id              TEXT PRIMARY KEY,
                    scenario_name       TEXT NOT NULL,
                    summary_json        TEXT NOT NULL,
                    created_at          TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_req_run ON request_logs(run_id, strategy_version);
                CREATE INDEX IF NOT EXISTS idx_req_tenant ON request_logs(tenant_id, created_at);
                CREATE INDEX IF NOT EXISTS idx_att_req ON upstream_attempts(request_id, attempt_index);
                """
            )

    def _seed_defaults(self) -> None:
        now = utc_now_str()
        with self.connect() as conn:
            cnt = conn.execute("SELECT COUNT(*) FROM model_versions").fetchone()[0]
            if cnt > 0:
                return

            conn.executemany(
                """INSERT INTO model_versions(
                    version_id, model_family, spec_tier, status, capabilities_json,
                    input_price_per_1k, output_price_per_1k, probe_passed, probe_note, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                [
                    ("bili-llm-v1.0", "Bili-Chat-Pro", "standard", "published",
                     json.dumps(["streaming", "json_mode", "safety"]), 0.008, 0.024, 1, "Baseline verified", now),
                    ("bili-llm-v2.0-rc", "Bili-Chat-Pro", "standard", "draft",
                     json.dumps(["streaming", "json_mode", "safety", "long_context"]), 0.010, 0.030, 0, "Pending probe", now),
                    ("bili-llm-lite-v1.0", "Bili-Chat-Lite", "lite", "published",
                     json.dumps(["streaming", "json_mode"]), 0.002, 0.006, 1, "Downgrade tier verified", now),
                ],
            )

            conn.executemany(
                """INSERT INTO service_aliases(alias_name, active_version, previous_version, fallback_version, updated_at)
                VALUES (?, ?, ?, ?, ?)""",
                [
                    ("danmaku-guard", "bili-llm-v1.0", "", "bili-llm-lite-v1.0", now),
                    ("video-summary", "bili-llm-v1.0", "", "bili-llm-lite-v1.0", now),
                ],
            )

            conn.executemany(
                """INSERT INTO upstream_nodes(
                    node_id, version_id, role, provider_type, base_ttft_ms, per_token_ms,
                    price_multiplier, inject_503, inject_ttft_timeout, inject_midstream_drop, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 0, 0, 0, ?)""",
                [
                    ("primary-a", "bili-llm-v1.0", "primary", "simulated", 28, 2, 1.0, now),
                    ("backup-b", "bili-llm-v1.0", "backup", "simulated", 42, 3, 1.25, now),
                    ("primary-v2", "bili-llm-v2.0-rc", "primary", "simulated", 24, 2, 1.0, now),
                    ("lite-fallback", "bili-llm-lite-v1.0", "downgrade", "simulated", 16, 1, 1.0, now),
                ],
            )

            conn.executemany(
                """INSERT INTO tenants(
                    tenant_id, display_name, api_key, priority_tier, allowed_aliases_json,
                    allow_downgrade, rpm_limit, tpm_limit, max_concurrency, reserved_slots, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                [
                    ("danmaku_audit", "弹幕审核（在线高优）", "sk-danmaku-online-001", "online",
                     json.dumps(["danmaku-guard", "video-summary"]), 1, 60, 12000, 3, 1, now),
                    ("video_summary", "投稿摘要（批量低优）", "sk-summary-batch-002", "batch",
                     json.dumps(["video-summary"]), 1, 12, 1200, 2, 0, now),
                ],
            )

            conn.execute(
                "INSERT INTO audit_logs(actor, action, target, detail_json, created_at) VALUES (?, ?, ?, ?, ?)",
                ("system", "seed_platform", "ModelOps Lab",
                 json.dumps({"tenants": 2, "models": 3, "nodes": 4, "shared_pool_slots": 3}, ensure_ascii=False), now),
            )

    def record_audit(self, actor: str, action: str, target: str, detail: Dict[str, Any]) -> None:
        with self.connect() as conn:
            conn.execute(
                "INSERT INTO audit_logs(actor, action, target, detail_json, created_at) VALUES (?, ?, ?, ?, ?)",
                (actor, action, target, json.dumps(detail, ensure_ascii=False), utc_now_str()),
            )

    def list_models(self) -> List[Dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute("SELECT * FROM model_versions ORDER BY created_at DESC, version_id ASC").fetchall()
            out = []
            for r in rows:
                d = dict(r)
                d["capabilities"] = json.loads(d.pop("capabilities_json"))
                out.append(d)
            return out

    def get_model(self, version_id: str) -> Optional[Dict[str, Any]]:
        with self.connect() as conn:
            r = conn.execute("SELECT * FROM model_versions WHERE version_id = ?", (version_id,)).fetchone()
            if not r:
                return None
            d = dict(r)
            d["capabilities"] = json.loads(d.pop("capabilities_json"))
            return d

    def list_aliases(self) -> List[Dict[str, Any]]:
        with self.connect() as conn:
            return [dict(r) for r in conn.execute("SELECT * FROM service_aliases ORDER BY alias_name").fetchall()]

    def get_alias(self, alias_name: str) -> Optional[Dict[str, Any]]:
        with self.connect() as conn:
            r = conn.execute("SELECT * FROM service_aliases WHERE alias_name = ?", (alias_name,)).fetchone()
            return dict(r) if r else None

    def list_nodes(self) -> List[Dict[str, Any]]:
        with self.connect() as conn:
            return [dict(r) for r in conn.execute("SELECT * FROM upstream_nodes ORDER BY node_id").fetchall()]

    def ver_nodes(self, version_id: str) -> List[Dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute(
                "SELECT * FROM upstream_nodes WHERE version_id = ? ORDER BY CASE role WHEN 'primary' THEN 0 WHEN 'backup' THEN 1 ELSE 2 END, node_id",
                (version_id,),
            ).fetchall()
            return [dict(r) for r in rows]

    def set_node_faults(self, node_id: str, inject_503: int, inject_ttft_timeout: int, inject_midstream_drop: int) -> bool:
        with self.connect() as conn:
            cur = conn.execute(
                """UPDATE upstream_nodes
                   SET inject_503=?, inject_ttft_timeout=?, inject_midstream_drop=?, updated_at=?
                   WHERE node_id=?""",
                (int(bool(inject_503)), int(bool(inject_ttft_timeout)), int(bool(inject_midstream_drop)), utc_now_str(), node_id),
            )
            return cur.rowcount > 0

    @staticmethod
    def _mask_key(key: str) -> str:
        if len(key) <= 10:
            return "***"
        return f"{key[:7]}...{key[-3:]}"

    def _pub_tenant(self, row: sqlite3.Row) -> Dict[str, Any]:
        d = dict(row)
        raw_key = d.pop("api_key", "")
        d["key_prefix"] = self._mask_key(raw_key)
        d["allowed_aliases"] = json.loads(d.pop("allowed_aliases_json"))
        return d

    def list_tenants(self) -> List[Dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute("SELECT * FROM tenants ORDER BY priority_tier DESC, tenant_id ASC").fetchall()
            return [self._pub_tenant(r) for r in rows]

    def tenant_by_key(self, api_key: str) -> Optional[Dict[str, Any]]:
        with self.connect() as conn:
            r = conn.execute("SELECT * FROM tenants WHERE api_key = ?", (api_key,)).fetchone()
            if not r:
                return None
            return self._pub_tenant(r)

    def tenant_by_id(self, tenant_id: str) -> Optional[Dict[str, Any]]:
        with self.connect() as conn:
            r = conn.execute("SELECT * FROM tenants WHERE tenant_id = ?", (tenant_id,)).fetchone()
            if not r:
                return None
            return self._pub_tenant(r)

    def update_tenant_quota(self, tenant_id: str, rpm_limit: int, tpm_limit: int, max_concurrency: int,
                            allowed_aliases: Optional[List[str]] = None, allow_downgrade: Optional[bool] = None) -> bool:
        t = self.tenant_by_id(tenant_id)
        if not t:
            return False
        new_aliases = allowed_aliases if allowed_aliases is not None else t["allowed_aliases"]
        new_down = int(allow_downgrade) if allow_downgrade is not None else int(t["allow_downgrade"])
        with self.connect() as conn:
            conn.execute(
                """UPDATE tenants
                   SET rpm_limit=?, tpm_limit=?, max_concurrency=?, allowed_aliases_json=?, allow_downgrade=?, updated_at=?
                   WHERE tenant_id=?""",
                (rpm_limit, tpm_limit, max_concurrency, json.dumps(new_aliases), new_down, utc_now_str(), tenant_id),
            )
        self.record_audit("admin", "update_tenant_quota", tenant_id, {
            "rpm_limit": rpm_limit, "tpm_limit": tpm_limit, "max_concurrency": max_concurrency,
            "allowed_aliases": new_aliases, "allow_downgrade": bool(new_down),
        })
        return True

    def create_model_draft(self, version_id: str, model_family: str, spec_tier: str,
                           capabilities: List[str], input_price: float, output_price: float) -> None:
        if (
            not math.isfinite(input_price)
            or not math.isfinite(output_price)
            or input_price < 0.0
            or output_price < 0.0
        ):
            raise ValueError("Prices must be finite non-negative numbers")
        now = utc_now_str()
        with self.connect() as conn:
            conn.execute(
                """INSERT INTO model_versions(
                    version_id, model_family, spec_tier, status, capabilities_json,
                    input_price_per_1k, output_price_per_1k, probe_passed, probe_note, created_at
                ) VALUES (?, ?, ?, 'draft', ?, ?, ?, 0, 'Created draft', ?)""",
                (version_id, model_family, spec_tier, json.dumps(capabilities), input_price, output_price, now),
            )
            conn.execute(
                """INSERT OR IGNORE INTO upstream_nodes(
                    node_id, version_id, role, provider_type, base_ttft_ms, per_token_ms,
                    price_multiplier, inject_503, inject_ttft_timeout, inject_midstream_drop, updated_at
                ) VALUES (?, ?, 'primary', 'simulated', 26, 2, 1.0, 0, 0, 0, ?)""",
                (f"node-{version_id}", version_id, now),
            )
        self.record_audit("admin", "create_draft", version_id, {"model_family": model_family, "spec_tier": spec_tier})

    def mark_model_probed(self, version_id: str, passed: bool, note: str) -> bool:
        with self.connect() as conn:
            cur = conn.execute(
                "UPDATE model_versions SET probe_passed=?, probe_note=? WHERE version_id=?",
                (1 if passed else 0, note, version_id),
            )
            ok = cur.rowcount > 0
        if ok:
            self.record_audit("admin", "probe_model", version_id, {"passed": passed, "note": note})
        return ok

    def set_model_status(self, version_id: str, status: str) -> Tuple[bool, str]:
        with self.connect() as conn:
            row = conn.execute("SELECT status, probe_passed FROM model_versions WHERE version_id=?", (version_id,)).fetchone()
            if not row:
                return False, "NOT_FOUND"
            if status == "published" and not row["probe_passed"]:
                return False, "PROBE_REQUIRED"
            if status == "deprecated":
                in_use = conn.execute(
                    "SELECT alias_name FROM service_aliases WHERE active_version=?",
                    (version_id,),
                ).fetchone()
                if in_use:
                    return False, f"MODEL_IN_ACTIVE_ALIAS:{in_use['alias_name']}"
            conn.execute("UPDATE model_versions SET status=? WHERE version_id=?", (status, version_id))
            conn.execute(
                "INSERT INTO audit_logs(actor, action, target, detail_json, created_at) VALUES (?, ?, ?, ?, ?)",
                ("admin", f"set_status_{status}", version_id, json.dumps({"status": status}, ensure_ascii=False), utc_now_str()),
            )
        return True, "OK"

    def switch_alias(self, alias_name: str, target_version: str) -> bool:
        with self.connect() as conn:
            cur_alias = conn.execute("SELECT * FROM service_aliases WHERE alias_name=?", (alias_name,)).fetchone()
            model = conn.execute("SELECT status FROM model_versions WHERE version_id=?", (target_version,)).fetchone()
            if not cur_alias or not model or model["status"] != "published":
                return False
            prev = cur_alias["active_version"]
            now = utc_now_str()
            conn.execute(
                "UPDATE service_aliases SET active_version=?, previous_version=?, updated_at=? WHERE alias_name=?",
                (target_version, prev, now, alias_name),
            )
            conn.execute(
                "INSERT INTO audit_logs(actor, action, target, detail_json, created_at) VALUES (?, ?, ?, ?, ?)",
                ("admin", "switch_alias", alias_name, json.dumps({"from": prev, "to": target_version}, ensure_ascii=False), now),
            )
        return True

    def rollback_alias(self, alias_name: str) -> Optional[str]:
        with self.connect() as conn:
            cur_alias = conn.execute("SELECT * FROM service_aliases WHERE alias_name=?", (alias_name,)).fetchone()
            if not cur_alias or not cur_alias["previous_version"]:
                return None
            prev = cur_alias["previous_version"]
            curr = cur_alias["active_version"]
            prev_model = conn.execute("SELECT status FROM model_versions WHERE version_id=?", (prev,)).fetchone()
            if not prev_model or prev_model["status"] != "published":
                return None
            now = utc_now_str()
            conn.execute(
                "UPDATE service_aliases SET active_version=?, previous_version=?, updated_at=? WHERE alias_name=?",
                (prev, curr, now, alias_name),
            )
            conn.execute(
                "INSERT INTO audit_logs(actor, action, target, detail_json, created_at) VALUES (?, ?, ?, ?, ?)",
                ("admin", "rollback_alias", alias_name, json.dumps({"rolled_back_from": curr, "restored": prev}, ensure_ascii=False), now),
            )
        return prev

    def save_req_log(self, req_row: Dict[str, Any], attempts: List[Dict[str, Any]]) -> None:
        with self.connect() as conn:
            conn.execute(
                """INSERT INTO request_logs(
                    request_id, run_id, tenant_id, alias_name, resolved_version, strategy_version,
                    status, error_code, final_node_id, failover_triggered, downgrade_triggered,
                    attempt_count, ttft_ms, e2e_ms, input_tokens, output_tokens, total_cost_rmb,
                    cost_unknown, task_passed, response_preview, created_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    req_row["request_id"], req_row.get("run_id", ""), req_row["tenant_id"], req_row["alias_name"],
                    req_row.get("resolved_version", ""), req_row.get("strategy_version", "failover_v1"),
                    req_row["status"], req_row.get("error_code", ""), req_row.get("final_node_id", ""),
                    int(req_row.get("failover_triggered", 0)), int(req_row.get("downgrade_triggered", 0)),
                    int(req_row.get("attempt_count", len(attempts))), req_row.get("ttft_ms"),
                    float(req_row.get("e2e_ms", 0.0)), int(req_row.get("input_tokens", 0)),
                    int(req_row.get("output_tokens", 0)), float(req_row.get("total_cost_rmb", 0.0)),
                    int(req_row.get("cost_unknown", 0)), req_row.get("task_passed"),
                    req_row.get("response_preview", ""), utc_now_str(),
                ),
            )
            for idx, a in enumerate(attempts, start=1):
                conn.execute(
                    """INSERT INTO upstream_attempts(
                        request_id, attempt_index, node_id, version_id, status, error_detail,
                        ttft_ms, duration_ms, input_tokens, output_tokens, cost_rmb, created_at
                    ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        req_row["request_id"], idx, a["node_id"], a["version_id"], a["status"],
                        a.get("error_detail", ""), a.get("ttft_ms"), float(a.get("duration_ms", 0.0)),
                        int(a.get("input_tokens", 0)), int(a.get("output_tokens", 0)),
                        float(a.get("cost_rmb", 0.0)), utc_now_str(),
                    ),
                )

    def get_request_trace(self, request_id: str) -> Optional[Dict[str, Any]]:
        with self.connect() as conn:
            r = conn.execute("SELECT * FROM request_logs WHERE request_id = ?", (request_id,)).fetchone()
            if not r:
                return None
            atts = conn.execute(
                "SELECT * FROM upstream_attempts WHERE request_id = ? ORDER BY attempt_index ASC", (request_id,)
            ).fetchall()
            d = dict(r)
            d["attempts"] = [dict(a) for a in atts]
            return d

    def list_recent_requests(self, limit: int = 40, run_id: Optional[str] = None) -> List[Dict[str, Any]]:
        with self.connect() as conn:
            if run_id:
                rows = conn.execute(
                    "SELECT * FROM request_logs WHERE run_id = ? ORDER BY rowid DESC LIMIT ?", (run_id, limit)
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM request_logs ORDER BY rowid DESC LIMIT ?", (limit,)
                ).fetchall()
            return [dict(r) for r in rows]

    def list_audit_logs(self, limit: int = 30) -> List[Dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute("SELECT * FROM audit_logs ORDER BY audit_id DESC LIMIT ?", (limit,)).fetchall()
            out = []
            for r in rows:
                d = dict(r)
                d["detail"] = json.loads(d.pop("detail_json"))
                out.append(d)
            return out

    def save_replay_run(self, run_id: str, scenario_name: str, summary: Dict[str, Any]) -> None:
        with self.connect() as conn:
            conn.execute(
                "INSERT INTO replay_runs(run_id, scenario_name, summary_json, created_at) VALUES (?, ?, ?, ?)",
                (run_id, scenario_name, json.dumps(summary, ensure_ascii=False), utc_now_str()),
            )

    def list_replay_runs(self, limit: int = 15) -> List[Dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute("SELECT * FROM replay_runs ORDER BY rowid DESC LIMIT ?", (limit,)).fetchall()
            out = []
            for r in rows:
                d = dict(r)
                d["summary"] = json.loads(d.pop("summary_json"))
                out.append(d)
            return out

    def copy_run_from(self, src_db: "MaasDB", run_id: str) -> None:
        with src_db.connect() as sconn:
            reqs = [dict(r) for r in sconn.execute("SELECT * FROM request_logs WHERE run_id = ? ORDER BY rowid ASC", (run_id,)).fetchall()]
            atts = [
                dict(a)
                for a in sconn.execute(
                    """SELECT a.* FROM upstream_attempts a
                       JOIN request_logs r ON a.request_id = r.request_id
                       WHERE r.run_id = ? ORDER BY a.attempt_id ASC""",
                    (run_id,),
                ).fetchall()
            ]
            run_row = sconn.execute("SELECT * FROM replay_runs WHERE run_id = ?", (run_id,)).fetchone()
        with self.connect() as conn:
            for r in reqs:
                conn.execute(
                    """INSERT OR REPLACE INTO request_logs(
                        request_id, run_id, tenant_id, alias_name, resolved_version, strategy_version,
                        status, error_code, final_node_id, failover_triggered, downgrade_triggered,
                        attempt_count, ttft_ms, e2e_ms, input_tokens, output_tokens, total_cost_rmb,
                        cost_unknown, task_passed, response_preview, created_at
                    ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        r["request_id"], r["run_id"], r["tenant_id"], r["alias_name"], r["resolved_version"],
                        r["strategy_version"], r["status"], r["error_code"], r["final_node_id"],
                        r["failover_triggered"], r["downgrade_triggered"], r["attempt_count"],
                        r["ttft_ms"], r["e2e_ms"], r["input_tokens"], r["output_tokens"],
                        r["total_cost_rmb"], r["cost_unknown"], r["task_passed"], r["response_preview"],
                        r["created_at"],
                    ),
                )
            for a in atts:
                conn.execute(
                    """INSERT INTO upstream_attempts(
                        request_id, attempt_index, node_id, version_id, status, error_detail,
                        ttft_ms, duration_ms, input_tokens, output_tokens, cost_rmb, created_at
                    ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        a["request_id"], a["attempt_index"], a["node_id"], a["version_id"], a["status"],
                        a["error_detail"], a["ttft_ms"], a["duration_ms"], a["input_tokens"],
                        a["output_tokens"], a["cost_rmb"], a["created_at"],
                    ),
                )
            if run_row:
                conn.execute(
                    "INSERT OR REPLACE INTO replay_runs(run_id, scenario_name, summary_json, created_at) VALUES (?, ?, ?, ?)",
                    (run_row["run_id"], run_row["scenario_name"], run_row["summary_json"], run_row["created_at"]),
                )

    def get_replay_run(self, run_id: str) -> Optional[Dict[str, Any]]:
        with self.connect() as conn:
            r = conn.execute("SELECT * FROM replay_runs WHERE run_id = ?", (run_id,)).fetchone()
            if not r:
                return None
            d = dict(r)
            d["summary"] = json.loads(d.pop("summary_json"))
            return d
