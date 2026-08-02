# 绩效月结到数编排助手

> 月结源表迟到或调度失败时，给出可核对的最小重跑方案；未双签不落盘，两签齐全仅生成执行补丁。

绩效月结到数编排助手面向医院运营办绩效统计员与信息科调度运维，把到数不齐的"人工逐节点查、手排重跑顺序、复制结果到工单"三件重复劳动，替换为固定历史到数回放集上的干跑（dry-run）候选生成、硬约束即时淘汰、可重放决策日志与统计员/运维双签门禁。30 秒内返回未齐读取为 0 的最小重跑方案；任何一方未签字，promote 一律返回 403。

## 适用场景 / 目标岗位

| 岗位 | 触发时刻 | 本工具给出 |
|------|----------|------------|
| 运营办绩效统计员 | 月结高峰源表迟到、调度触发失败时 | 30 秒内的最小重跑方案 + 可贴工单的 keep/discard 摘要 |
| 信息科调度运维 | 收到失败 webhook、需决策是否重跑 | 候选补丁 dry-run + 硬约束淘汰印章 + 双签门禁 |
| 运营办 / 信息科会签 | 统计员与运维完成复核时 | 计划哈希校验、OA 审批附件、企业微信短卡通知 |
| 数据仓 / BI 值班 | 排查到数不齐根因 | 首个分叉事件日志、回放哈希与基线对比报告 |

## 能力要点

- 固定回放集：仅在窗口切片、源表白名单与 max_events 上限内回放，验证切片不进入候选生成；corpus 由 SHA256 锁定。
- 单变更候选：基准 DAG 与候选 DAG 仅允许一键一改（wait_seconds / retry_edge / skip_until），多键多节点越权直接拒绝。
- 硬约束即时淘汰：未齐读取、依赖回环、缺失节点三类硬约束任一触发即停，并盖淘汰印章（reason + first_divergence_event + violation_count）。
- 多目标评分：score = 0.5·准时率 − 0.3·扫描量 − 1e6·未齐读取，U > 0 强制 discard，硬约束优先级高于加权分数。
- 双签门禁：draft → statistician_signed → ops_signed → approved；缺任一签名或计划哈希变化时 promote 返回 403。
- 可重放决策链：runs/<trial_id>/keep_discard.log 以 JSON Lines 落盘，含候选键值、评分分解、决策理由、首个分叉与进度；相同输入必出相同 decision 与 plan_hash。

## 快速开始

### 一键演示（推荐）

```bash
# Phase 4 后续 task 补齐 scripts/demo.sh 后填写真实命令
bash scripts/demo.sh
```

### 分步安装 → 配置 → 运行 → 验证

```bash
# 1. 安装 Go（≥1.22）、Python（≥3.11）、Node（≥20）
# 2. 复制配置模板
cp .env.example .env
cp config.yaml.example config.yaml
# 3. 启动后端服务（Go API + Python worker）
make build && make up
# 4. 验证
curl -sS http://127.0.0.1:8080/health
curl -sS http://127.0.0.1:8080/ready
# 5. 跑一次 trial
curl -sS -X POST http://127.0.0.1:8080/v1/trials \
  -H "Content-Type: application/json" \
  -d @samples/trial_request.json
```

## 命令 / API / 配置说明

完整契约见 `GET /openapi.json`（OpenAPI 3.0 JSON）与 `GET /docs`（Swagger UI）。

| 路径 / 命令 | 说明 |
|-------------|------|
| `GET /health` | 进程级健康检查（liveness） |
| `GET /ready` | 依赖组件就绪检查（readiness，含调度器适配器解析） |
| `POST /v1/trials` | 提交一次候选生成 trial |
| `GET /v1/trials/` | 列表 + 筛选（state / trigger / gate / score 区间）+ 排序 + 分页 |
| `GET /v1/trials/{id}` | 查询 trial 状态与评分 |
| `GET /v1/trials/{id}/patch` | 查询 dry-run 补丁与计划哈希 |
| `GET /v1/trials/{id}/log` | 读取 keep/discard 日志（每行 JSON 合法） |
| `GET /v1/trials/{id}/dryrun` | 通过适配器渲染 dry-run 视图 |
| `POST /v1/trials/{id}/sign` | 记录统计员或运维单方签名（计划哈希必填） |
| `POST /v1/trials/{id}/promote` | 双签门禁通过后生成执行 patch（缺签 → 403） |
| `GET /v1/schedulers` | 列出全部已知调度器（含 unsupported stub） |
| `GET /docs` | Swagger UI（OpenAPI 3 契约） |
| `GET /openapi.json` | OpenAPI 3 JSON 文档 |

配置项（`config.yaml`）：`time_budget.default_seconds`、`max_candidates.default`、`hard_constraints.{unready_read,cycle,missing_node}`、`shared_volume.runs_dir`、`scheduler.target/base_url`、`promote_gate.required_signers`、`logging.level`、`auth.{api_key,statistician_api_key,ops_api_key}`。

环境变量覆盖（`KCO_*` 前缀见 `.env.example`）：`KCO_API_PORT`、`KCO_RUNS_DIR`、`KCO_MOCK_MODE`、`KCO_LOG_LEVEL`、`KCO_API_KEY`、`KCO_API_KEY_STATISTICIAN`、`KCO_API_KEY_OPS`、`KCO_SCHEDULER_TARGET`、`KCO_WECOM_WEBHOOK_URL`。

CLI 验证：`python -m worker.config [--config path.yaml]` 加载并打印归一化后的配置；启动期 schema 校验失败时进程退出码 **2**，配套诊断信息落到 stderr。Go API 端启动期校验失败时进程退出码 **1** 并写 `kco.api: config validation failed: ...` 到 stderr。

## 部署与配置

### 本地分步启动

```bash
# 1. 安装 Go（≥1.22）、Python（≥3.11）、Node（≥20）
# 2. 复制配置模板
cp .env.example .env
cp config.yaml.example config.yaml
# 3. 校验配置（Python 与 Go 共享同一 schema）
python -m worker.config
# 4. 启动 Go API（默认 KCO_MOCK_MODE=true，启动日志会显式打印 mock=true）
go run ./cmd/api
# 5. 启动 Vite dev server（可选，浏览器巡检用）
cd web && npm install && npm run dev
# 6. 验证
curl -sS http://127.0.0.1:8080/health
curl -sS http://127.0.0.1:8080/ready
curl -sS http://127.0.0.1:8080/openapi.json | head -20
curl -sS http://127.0.0.1:8080/docs | head -5
```

### Docker Compose 双进程部署

```bash
# 仅 API（worker exec 进 Python 镜像，按需启动）
docker compose build api
docker compose up -d api
docker compose ps

# 启用 worker / web 端点
docker compose --profile worker --profile web up -d
```

镜像要点：

- `Dockerfile.api` — 多阶段构建：builder 编译静态二进制，runtime 使用 distroless/static + 非 root 用户（uid 65532）。`/app/runs` 是 shared volume 的挂载点。
- `Dockerfile.worker` — builder 安装 `requirements.txt` 到 `/opt/venv`，runtime 是 slim Python + venv。Go API 通过 `python -m worker.cli run-trial` exec 进该镜像。
- `docker-compose.yml` — `api` 服务声明 `/health` healthcheck（`wget -qO- http://127.0.0.1:8080/health`）；`worker` / `web` 用 profile 显式启用；`runs` volume 同时挂到 `api` 与 `worker` 容器，`runs/<trial_id>/keep_discard.log` 在两边都能读到。
- 环境变量通过 `.env` 注入：`KCO_MOCK_MODE=true` 为测试模式；上线时切到 `false` 并填齐 `KCO_API_KEY_STATISTICIAN` / `KCO_API_KEY_OPS`，否则启动期 `config.Validate()` 直接拒绝。

### 上线前自检

```bash
# 配置校验（任意一项失败即拒绝启动）
python -m worker.config --config config.yaml
# 启动后 smoke
curl -sS http://127.0.0.1:8080/health | jq .
curl -sS http://127.0.0.1:8080/ready  | jq .
curl -sS http://127.0.0.1:8080/openapi.json | jq '.paths | keys'
curl -sSI http://127.0.0.1:8080/docs      # 期望 200 text/html
# 跑一次 trial
curl -sS -X POST http://127.0.0.1:8080/v1/trials \
  -H "Content-Type: application/json" \
  -d '{"target_scheduler":"airflow","op":"patch_dag_node","baseline_node_id":"n1","candidate_node_id":"n1","mutation_key":"wait_seconds","mutation_value":45}'
```

## 演示路径

运行 `bash scripts/demo.sh` 会重新生成脱敏回放集，执行 worker 单元测试、端到端场景 A–E，并对 Go API 的健康检查与 OpenAPI 契约做 smoke 验证。完整输出写入 `runs/demo/demo.log`；最近一次演示以 1,050 条事件、12 个节点的固定回放集提交了一个 Airflow dry-run trial，返回 `KEEP`、`未齐读取=0`、得分 `0.4600` 和可校验的计划哈希。下面的示意报告（`docs/trial-detail.svg`）与该演示结果一致，展示统计员在 30 秒内可以核对的关键信息：

![试验详情示意：回放指标、dry-run 补丁与双签门禁](docs/trial-detail.svg)

30 秒 demo 故事线：

1. 统计员运行演示脚本或打开 SPA，在「TrialList」筛选 `trigger=fail_webhook`，挑中分数最高的一条 trial；
2. 进入「TrialDetail」下钻，看到 keep/discard 日志、首个分叉、评分分解与候选 diff；
3. 统计员点「统计员签名」→ 计划哈希与签名状态实时更新；
4. 运维在另一端点「运维签名」→ 状态进入 `approved`；
5. 任意一方未签时点「promote」，页面立即出现红色 403 提示，并指引人工复核路径；
6. 双签齐全后仅生成执行 patch，写入 OA 审批附件与企业微信短卡通知。

## 架构与数据流

（Phase 4 后续 task 补齐）

```
┌──────────────┐  POST /v1/trials   ┌──────────────────┐
│  React SPA   │ ─────────────────► │   Go API (REST)  │
│ (统计员/运维)│ ◄───────────────── │   + 双签门禁     │
└──────────────┘   GET /patch        └────────┬─────────┘
                                                │ thin CLI/REST
                                                ▼
                              ┌──────────────────────────────┐
                              │  Python worker                │
                              │  ┌──────────┐  ┌────────────┐ │
                              │  │ DAG IR   │→ │ constraints│ │
                              │  └──────────┘  └────────────┘ │
                              │  ┌──────────┐  ┌────────────┐ │
                              │  │ replay   │→ │ multi-obj  │ │
                              │  │ corpus   │  │  scoring   │ │
                              │  └──────────┘  └────────────┘ │
                              │  ┌──────────────────────────┐ │
                              │  │ dry-run patch + plan_hash│ │
                              │  └──────────────────────────┘ │
                              └─────────────┬────────────────┘
                                            ▼
                          runs/<trial_id>/keep_discard.log
                                            │
              ┌─────────────────────────────┼──────────────────────────────┐
              ▼                             ▼                              ▼
     调度器 (Airflow / DS / TDS)   企业微信 webhook                OA 审批附件
```

## 安全与合规边界

- **不直接执行调度**：所有产出默认为 dry-run 补丁，必须双签通过 promote 接口才生成执行 patch；禁止跳过门禁直接落到调度器。
- **不输出诊疗建议**：仅服务于绩效统计与月结编排场景，不涉及病历文本、诊断或治疗建议。
- **不读取患者级字段**：回放集与样例数据仅含脱敏的到数事件（节点 ID、时间戳、源表白名单键），不含患者标识或诊疗明细。
- **API Key 占位 + 扩展路径**：当前为 API Key 占位 middleware，README 给出扩展到 JWT/OAuth 的接入点说明。
- **审计留痕**：keep/discard 日志、promote 操作、签名动作全部落盘；飞检/内审可按 trial_id 与计划哈希回放。
- **本地 mock 默认显式标注**：缺失密钥时切换本地 mock 模式，启动日志明显标注 `mock=true`，禁止静默默认为生产可执行。

## 扩展鉴权到 JWT/OAuth

> 本节面向院内信息安全组与信息科工程师，记录当前鉴权 stub 的扩展点；生产环境上线前请按下表推进。

当前实现为**单 API Key 占位**（中间件 + 启动校验），未引入 JWT/OAuth 依赖，便于院内部署先在测试环境跑通；扩展时只需替换 `cmd/api/internal/auth` 下的中间件实现，**业务路由与双签门禁零改动**。

| 维度 | 当前 stub | JWT 扩展目标 | OAuth 2.0 扩展目标 |
|------|-----------|--------------|---------------------|
| 鉴权凭证 | `X-API-Key: <issued key>` 常量时间比对 | `Authorization: Bearer <jwt>` 验签 + 过期/签发方校验 | `Authorization: Bearer <access_token>` + 内网 IdP 颁发 |
| 身份识别 | 仅区分"持密钥"与"不持" | `sub` 声明映射到 `User`（统计员 / 运维 / 只读审计） | scope → role 映射（`kpi:sign:statistician` / `kpi:sign:ops` / `kpi:audit`） |
| 密钥轮换 | 启动时读 `.env`；轮换需重启 | 短 TTL access token + 院内 KMS 颁发的 refresh token；可热加载 | 依赖 IdP；本服务仅做 resource server |
| 双签门禁接口 | API Key 由 header 传入，统计员 / 运维分别持不同 key | JWT 的 `sub` 或 `roles` 声明驱动 `RoleStatistician` / `RoleOps` 校验 | OAuth scope 驱动签名动作与 promote 调用 |
| 中间件扩展点 | `cmd/api/internal/auth` 包：替换 `Middleware` 实现即可 | 同上；增加 JWT 解码 + 验签中间件 | 同上；增加 token introspection 中间件 |
| 审计落盘 | `runs/<trial_id>/audit.log` 仍由本服务写，鉴权变更不影响审计链 | 同上 | 同上 |

**最小落地动作**（扩展到 JWT 时按此顺序）：

1. 在 `cmd/api/internal/auth` 下新增 `jwt_middleware.go` 与 `jwt_verifier.go`（验签 + `sub`/`roles` 解析），保留 `Middleware` 接口形状。
2. 在 `cmd/api/main.go` 启动时根据 `KCO_AUTH_MODE=api_key|jwt` 决定加载哪个中间件；`.env.example` 与 `config.yaml.example` 同步新增 `KCO_JWT_*`。
3. 在 `internal/gate/gate.go` 的 `Sign` 方法中把"按 key 找 role"改为"按 `sub` 或 `roles` 声明找 role"，**保持状态机方向不变**。
4. 在 `Promote` 中保留 plan_hash 校验、API Key → JWT bearer 仅为传输替换；403 拒绝路径文案与人工确认提示不需改动。
5. 端到端验证：保留现 13 路径 curl 烟测，新增 `KCO_AUTH_MODE=jwt` 模式下的 token 颁发与过期/篡改测试。

**OAuth 2.0**：建议复用院内既有 IdP（如 LDAP/SAML 网关或统一身份认证平台），本服务只承担 resource server 角色；scope 命名建议 `kpi:sign:statistician` / `kpi:sign:ops` / `kpi:audit`，与本项目 promote 三种动作一一对应。

**审计日志字段与保留时长**：

| 字段 | 来源 | 必填 | 备注 |
|------|------|------|------|
| `ts` | 注入时钟 | 是 | UTC ISO 8601 毫秒精度；与日志契约对齐 |
| `level` | DEBUG/INFO/WARNING/ERROR/CRITICAL | 是 | 与 `worker.logging_setup` 同一份白名单 |
| `trial_id` | 路由参数或 `runs/<id>/` 路径段 | 是 | 缺位时用 `-` 占位 |
| `round` | 试验轮次 | 整型 0+ | -1 表示"非 trial 上下文" |
| `component` | `kco.api` / `kco.worker.trial` / `kco.api.gate` 等 | 是 | 一级模块名 |
| `event` | 事件名（`trial_started` / `gate_signed` / `promote` / `auth_failed` 等） | 是 | 短小、动词名词结构 |
| `payload` | dict / list / str 序列化 | 是 | 不写患者号/批号/效期；payload 内也禁止 |

**保留时长建议**（按医院档案与等保要求的中位惯例给出，需由信息科 / 医保办按本院实际规定复核）：

- `keep_discard.log` / `audit.log` / `first_divergence.json` / `wecom_card.json` / `oa.html` / `oa.md`：建议 **至少 180 天** 在线可查 + 冷归档 ≥ 1 年（与院内接口日志保留策略一致）。
- `runs/<trial_id>/input.json` 与 `worker_output.json`（含 plan_hash 与 payload）：同上。
- SQLite gate 库（trial 状态、签名人、plan_hash）：建议 **至少 365 天** 在线，配合 `KCO_GATE_RETENTION_DAYS` 启动期校验。
- 清理策略：cron 或 `scripts/cleanup_runs.py`（Phase 4 后续 task 补齐）按 trial_id 滚动删除超过保留期的 trial 目录与 gate 行；删除前必须先验证 SQLite `gate` 表已无活跃记录。

## 项目结构

```
kpi-collect-order/
├── README.md
├── .gitignore
├── .env.example
├── config.yaml.example
├── Dockerfile.api            # Go API 多阶段镜像（distroless + 非 root）
├── Dockerfile.worker         # Python worker 镜像（venv 复制）
├── docker-compose.yml        # 双进程 / 共享 runs volume / healthcheck
├── cmd/                      # Go API 入口（main.go + adapters/ + internal/）
│   ├── adapters/             # Airflow / DolphinScheduler / TDS Adapter
│   └── internal/             # server / auth / gate / notify / config 子包
├── internal/                 # gate 状态机 + notify 工单渲染
├── worker/                   # Python worker：config / constraints / 评分 / 回放 / dryrun / CLI
├── web/                      # React + Vite + TypeScript SPA（TrialList / TrialDetail / Promote）
├── tests/                    # pytest 与 go test 用例 + 端到端场景 + test_config.py
├── scripts/                  # demo.sh、seed_replay.py 等
├── runs/                     # trial 决策日志与基线对比输出（共享 volume）
├── samples/                  # 脱敏样例：DAG、到数事件、trial 请求
├── docs/                     # 演示截图与开发文档
└── qrcode.jpg
```

## License

MIT

---

## 关注我们

欢迎扫码关注公众号，获取项目更新与交流加群：

![关注我们](qrcode.jpg)