# ModelOps Lab 仓库工程规范

本文档定义本仓库的目录职责、分层调用边界、代码风格约束、自动化校验门禁及后续小任务迭代标准。

---

## 1. 目录职责

| 目录 / 文件 | 唯一职责 | 禁止事项 |
| :--- | :--- | :--- |
| `backend/` | FastAPI 网关、SQLite WAL 存储、并发与熔断状态机、流式适配层与 A/B 评测回放 | 禁止反向导入；禁止硬编码真实外部 API Key |
| `frontend/` | 零外网依赖同源治理控制台（`index.html`） | 严禁使用 `innerHTML` / `insertAdjacentHTML` / 内联事件属性渲染动态接口数据 |
| `tests/` | 独立 `pytest` 自动化回归与并发/安全/流式验收测试 | 测试数据库必须使用 `tmp_path` 隔离，禁止污染 `data/` |
| `scripts/` | 仓库自动化校验门禁脚本（`check_repo.py`） | 禁止在脚本内改写线上业务逻辑 |
| `data/` | 本地演示 SQLite 数据库（`maas_platform.db`） | 禁止提交 `.db-wal`、`.db-shm` 及 `test_*` 临时文件 |
| `docs/` | 行业竞品分析、SLO/成本评测报告与工程规范文档 | 禁止放置可执行脚本或过程草稿 |
| `demo.cmd` | Windows 一键启动本地控制台脚本 | 禁止写死个人绝对路径 |

---

## 2. 模块调用边界

本仓库采用**严格单向分层架构**，由 `scripts/check_repo.py` 静态强制拦截：

```mermaid
flowchart TD
    UI["frontend/index.html (同源治理控制台)"] --> APP["backend/app.py (FastAPI 路由、Admin 鉴权、SafeSSE)"]
    APP --> REP["backend/replay_eval.py (隔离沙箱演练、SLO 统计与 CSV)"]
    APP --> GW["backend/gateway.py (能力路由、超时预算、流式与常规调用)"]
    APP --> DB["backend/db.py (SQLite WAL 持久层与事务隔离)"]
    REP --> GW
    REP --> DB
    GW --> RT["backend/runtime.py (原子配额、槽位防抢占、代次熔断器)"]
    GW --> PRV["backend/providers.py (确定性仿真上游与真实厂商适配)"]
    GW --> DB
    RT --> DB
```

| 模块 | 允许导入的同包模块 | 明确禁止 |
| :--- | :--- | :--- |
| `backend/providers.py` | 无 | 禁止导入 `db`、`runtime`、`gateway`、`app` 或 `sqlite3` |
| `backend/db.py` | 无 | **唯一允许直接 `import sqlite3` 的生产模块**；禁止依赖策略与路由层 |
| `backend/runtime.py` | `db` | 禁止依赖 `gateway`、`providers`、`app` |
| `backend/gateway.py` | `db`, `providers`, `runtime` | 禁止直接操作 `sqlite3` 或导入 `app` / `replay_eval` |
| `backend/replay_eval.py` | `db`, `gateway` | 禁止修改线上 `gw` 运行态或共享节点故障开关，演练须在独立临时沙箱执行 |
| `backend/app.py` | `db`, `gateway`, `replay_eval` | 禁止在控制面接口中返回原始租户 `api_key`；所有 `/api/*` 路由必须挂载 `require_admin` |

---

## 3. 代码风格约束

1. **零注释**：`backend/*.py`、`tests/*.py`、`scripts/*.py`、`frontend/index.html` 保持 0 注释与 0 文档字符串，通过清晰分层与短命名自解释。
2. **短命名**：自定义类、函数、方法、变量名不超过 3 个英文单词且长度 ≤ 21 字符，使用工程化自然缩写（如 `SimAdapter`、`PreTokenErr`、`RuntimeGuard`、`save_req_log`、`ver_nodes`）。对外 HTTP JSON/SSE 字段与 SQL 列名保持稳定契约。
3. **无 DOM XSS**：前端动态表格、徽章与操作绑定一律使用 `createElement` + `textContent` + `addEventListener`。

---

## 4. 自动化校验门禁

每次合入 `main` 前必须执行并通过全部 6 项门禁：

```powershell
python scripts/check_repo.py
```

| 编号 | 门禁项 | 判定标准 |
| :---: | :--- | :--- |
| G1 | 零注释检查 | Python 注释、docstring、HTML 注释数均为 `0` |
| G2 | 短命名检查 | 自定义标识符超 3 词或 ≥22 字符数 == `0` |
| G3 | 前端 XSS 检查 | `frontend/index.html` 无 `innerHTML` / `insertAdjacentHTML` / 内联 `on*=` |
| G4 | 分层边界检查 | `backend/*.py` 包内导入符合第 2 节白名单，且仅 `db.py` 引入 `sqlite3` |
| G5 | 洁净度检查 | 无个人路径或敏感密钥泄露，无 `data/test_*` 残留 |
| G6 | 自动化测试 | `pytest -q` 全部通过（0 失败） |

---

## 5. 后续任务拆解与验收标准

后续新增功能或修复缺陷必须拆分为单一目标的小任务：
1. 从干净 `main` 切出语义分支（`feat/`、`fix/`、`refactor/`、`docs/`）。
2. 明确改动范围与不可破坏的对外接口契约（`/v1/chat/completions`、`/api/*`、SQL 表结构）。
3. 改前确认 `python scripts/check_repo.py` 全绿；改动后补充对应 `pytest` 用例并再次全量跑通 6/6 门禁；异常立即回滚分支，严禁带故障合入 `main`。
