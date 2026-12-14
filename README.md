# ModelOps Lab · MaaS 模型治理与可用性实验台

面向内容社区多租户大模型中台治理场景的离线可复现 MaaS 网关与交互控制台，采用 **FastAPI + SQLite WAL + 零依赖同源 Web 控制台** 构建，围绕「**弹幕审核（在线高优）**」与「**投稿摘要（批量低优）**」双租户端到端验证模型治理、配额防抢占、熔断与流式 Failover、SLO 与 Token 成本评测闭环。

## 系统架构

```mermaid
flowchart LR
    UI["同源 Web 控制台 (零 innerHTML 防 XSS)"] --> API["FastAPI 控制面 (/api/* Admin 鉴权 + 密钥脱敏)"]
    Client["业务租户调用 (/v1/chat/completions JSON / 真逐块 SSE)"] --> Guard["RuntimeGuard (RPM/TPM 原子预占 + 3 槽防抢占 + 代次熔断器)"]
    Guard --> GW["MaasGateway (能力匹配路由 + 单调总超时预算 + SafeSSE 清理)"]
    GW --> Up["SimAdapter 离线仿真上游 / OpenAI · Gemini · MiniMax 适配接口"]
    GW --> DB["SQLite WAL (配置 / 审计 / 请求与上游尝试日志)"]
    API --> Replay["独立沙箱演练引擎 (3 大演练 + Google SRE SLO + CSV 复算)"]
```

## 核心能力

1. **模型版本全生命周期治理**：草稿创建（有限非负价格原子校验）→ 真实适配器带延迟预算探针验收 → 发布 → 服务别名一键切换 → 一键回滚 + 审计日志；严格禁止弃用活跃版本与回滚至已弃用版本。
2. **多租户鉴权、配额与防抢占**：控制面与推理面权限隔离（匿名 `401` / 租户越权管理接口 `403` / 响应密钥脱敏）；共享 3 并发槽（在线高优保留 1 槽、批量低优上限 2 槽）、滑动窗口 RPM/TPM 原子预占与按实结算、越权模型调用返回 `403` 且 0 上游调用。
3. **高可用网关与真流式一致性**：逐节点代次校验熔断器（`CLOSED → OPEN → HALF_OPEN` 单探针恢复，防止迟到成功提前关熔断）；首包前自动 Failover 与能力匹配降级；真逐块 SSE 转发且严守「**首包后断流/超时绝不切备**」红线，覆盖 `http.response.start` 失败与任意取消场景的幂等槽位回收。
4. **独立沙箱演练与 SLO/成本复算**：3 套内置演练均运行在隔离临时沙箱，绝不干扰在线流量或篡改线上节点状态；支持固定 100 条流量 A/B 回放对比单主（90.00%）vs 主备（100.00%）的可用率、TTFT P95、TP99 与单成功成本（+2.40%），支持导出 CSV 独立复算与 `request_id` 逐次尝试下钻。

## 环境要求与快速上手

### 1. 安装依赖（Python 3.10+）

```powershell
pip install fastapi uvicorn httpx pytest pydantic
```

### 2. 启动本地交互控制台（Windows 可直接双击 `demo.cmd`）

```powershell
python -m uvicorn backend.app:app --host 127.0.0.1 --port 8090
```

启动后浏览器访问：**http://127.0.0.1:8090**

> 默认本地演示管理员密钥为 `admin-modelops-demo-001`（可通过环境变量 `MAAS_ADMIN_KEY` 覆盖），控制台右上角已预填，直接点击「一键执行演练一 / 二 / 三」或「在线推理试调台」即可体验。

### 3. 常用接口速查

| 端点 | 鉴权头 | 说明 |
| :--- | :--- | :--- |
| `GET /` | 无 | 打开离线交互治理控制台 |
| `GET /health` | 无 | 查看服务健康状态与实时并发/熔断快照 |
| `POST /v1/chat/completions` | `X-API-Key` | 统一推理接口（支持 `stream: true` 真逐块 SSE、`required_capabilities`、`allow_downgrade`） |
| `GET /api/overview` | `X-Admin-Key` | 获取模型、别名、节点、脱敏租户、审计日志与历史回放 |
| `POST /api/models/{version_id}/probe` | `X-Admin-Key` | 执行带 TTFT 与总预算约束的实时节点探针 |
| `POST /api/scenarios/{1\|2\|3}` | `X-Admin-Key` | 独立沙箱运行 Failover / 配额隔离 / 100 条 A/B 回放演练 |
| `GET /api/replays/{run_id}/csv` | `X-Admin-Key` | 导出指定回放的可复算 CSV 报表（不存在返回 `404`） |

内置演示租户 Key（仅用于本地推理调试）：
- 在线高优（弹幕审核）：`sk-danmaku-online-001`（授权 `danmaku-guard`、`video-summary`）
- 批量低优（投稿摘要）：`sk-summary-batch-002`（仅授权 `video-summary`）

### 4. 运行自动化测试与仓库门禁

```powershell
# 运行全部 21 项自动化测试（含权限矩阵、真实 uvicorn SSE 到达时序、取消清理、代次熔断、SLO 与 CSV 复算）
pytest -v

# 一键校验全部 6 项仓库工程门禁（零注释、短命名、无 DOM XSS、分层边界、洁净度、全量单测）
python scripts/check_repo.py
```

## 目录导航

- `backend/db.py`：SQLite WAL 持久层与原子配置事务
- `backend/providers.py`：确定性流式仿真上游（含 `max_tokens` 截断与单调计量）及多厂商适配接口
- `backend/runtime.py`：原子 RPM/TPM 窗口、共享并发槽防抢占与代次校验熔断器
- `backend/gateway.py`：能力匹配路由、全链路单调截止时间、真流式 `StreamSession` 与常规调用
- `backend/replay_eval.py`：独立沙箱 3 大演练执行器、Google SRE SLO 汇总与 CSV 导出
- `backend/app.py`：FastAPI 路由、管理员鉴权依赖与 `SafeSSE` 响应包装
- `frontend/index.html`：零外网依赖同源交互控制台
- `tests/test_maas_platform.py`：21 项多维度自动化验收测试
- `scripts/check_repo.py`：6 项仓库自动化校验门禁脚本
- `docs/maas_slo_and_competitor_report.md`：MaaS 行业竞品横向对比与 SLO/成本评测报告
- `docs/repo_spec.md`：仓库目录职责、模块调用边界与迭代规范
