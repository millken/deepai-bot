# Project Findings：`deepai-app` 旁路问题发现与一键治理闭环架构设计（v5.1 精简实战版）

> 状态：**草案 v5.1（已闭环对抗式自审 `V5-H1..H4`、`V5-M1..M4`，见 §9.2）**。日期：2026-12-26。
> 目标：在 `deepai-app` 日常多项目使用中，以**零主上下文税、极低前台开销、宁缺毋滥高信噪比**的方式捕获真正有价值的项目隐患与避坑规则，沉淀于独立 SQLite 问题池，并通过**一键行动闭环（`/swarm` 修复、`gh issue`、项目 Skill、解决/忽略）**直接完成消费；用两周真实采纳率验证价值后，再决定是否扩展离线批量治理。
> 参照：`google-research/harness2`（arXiv:2610.14224）、`deepai-app` 运行时（`internal/bot`、`internal/swarm`、`internal/wfsvc`、`internal/schedule`、`internal/store`、`internal/memory`、`internal/bot/training.go`）及 `millken/deepai-eval`（`internal/evalcmd/evolve.go`）。
> 不在本文范围：在线热路径自动改写系统提示词、未经人工确认静默提交/推送业务代码、内置自动化双臂对照试修引擎（`--mode verify`）。

---

## 0. 结论与设计哲学

v4 在并发安全、日志轮转与故障恢复上打磨得像数据库内核，但**60% 的复杂度在为“无锁 JSONL 文件”自造事务引擎**，同时通道 A 噪音淹没用户信任、观察员因剥离文本而“半失明”、终态停在静态报告导致“看一眼吃灰”。v5 回归第一性原理，做出**四项根本取舍**：

1. **用独立 SQLite（`~/.deepai/app/findings.db`，WAL 模式）取代 JSONL 事务基建**：直接淘汰字节游标、`ExpectedCursor` / `StartOffset` 轮转 CAS、`staging/`、`pending_commit.json` 两阶段文件封条与双 `flock`；用单库 WAL 与原生 `BEGIN IMMEDIATE ... COMMIT` 解决原子提交与跨进程互斥。
2. **热路径只投递 `< 2 KiB` 纯标量引用信封（`EventRef` + `[]ToolMetricSummary`）**：不再在回调里做 `32 MiB` 内存会计与 `StepSample` 裁剪。会话消息与 Swarm 讨论本就已持久化在 `app.db` 与 `swarms/<id>/board.jsonl`，后台 Worker 命中高价值条件时按需回读完整原文，**先完整脱敏再裁剪分析**，既把前台开销压到近乎为零，又彻底治好观察员“失明”。
3. **宁缺毋滥收紧采集源**：普通单次编译/测试/编辑失败是 TDD 与开发的绝对常态，**一律不入池**；显式「📌 记入项目问题池」升为一等公民；通道 B 砍掉盲目的 `>= 15` 步绕路猜想与宽泛高频词，聚焦 **Swarm `reviewer` 遗留、带代码坐标的顺手隐患、用户 `steer` 纠偏**。
4. **砍掉 `--mode verify` 自动试修，转向一键行动闭环与两阶段演进**：不造缩水版自动编码引擎，直接把问题池接上现有最强的 **`/swarm` 修复**、`gh issue create` 与 `.deepai/skills/` 写入；先落地轻量 MVP 跑两周，以真实采纳率指标决定是否投入 Phase 2 离线批量 Triage。

五条核心不变量：

1. **前台零 I/O、零原始正文拷贝、满载即弃**：结算回调仅构造 `< 2 KiB` 纯标量 `EventRef` 并执行非阻塞 `select`，不碰磁盘、锁、`git` 子进程或任何 `models.Message` 正文切片。
2. **单库 SQLite WAL 原生 ACID、`--dry-run` 零写入、零业务仓污染**：状态集中于 `~/.deepai/app/findings.db`；预演绝不执行任何写库；未获用户明确确认绝不向业务仓库写入文件或执行 `git commit/push`。
3. **先完整原文脱敏再外发 + Fail-Closed**：后台回读原文后，先执行 `SecretStore` 当前 Bot 全部明文替换与凭据正则清洗，再做安全裁剪（不切裂 `[REDACTED:*]`）；`SecretStore` 读取失败直接跳过外部 LLM 调用，默认同源复用当前回合模型。
4. **宁缺毋滥 + 同日窗口聚合去重**：硬故障按 `(project_id, signal_kind, target_key, YYYY-MM-DD)` 原地累加 `occurrence_count`，杜绝重复刷屏毁掉用户信任。
5. **全派生链路 `DisableFindings` 防自激递归 + 人工一键确认**：所有派生执行跃点持久化传递 `DisableFindings`；所有落地动作（提 Issue、写 Skill、拉起 `/swarm`）均由人工触发确认（Human-in-the-Loop）。

---

## 1. 背景定位与现有子系统边界分工

### 1.1 日常真正值得留住的三类信号

1. **顺手发现的周边隐患与评审遗留**：主 Agent 或 Swarm `reviewer` 在排查 A 任务时顺带指出“某文件某行存在未加锁/边界漏洞，不在本次范围故未改”。这类信号自带代码坐标与推理依据，**信息密度最高**。
2. **人机 `steer` 纠偏暴露的项目暗坑**：Agent 反复调错构建命令、漏跑生成脚本或违反仓库约定，用户中途发 `steer` 纠偏。此类信号最适合沉淀为**按需加载的项目 Skill（`.deepai/skills/`）**。
3. **真实运行时故障**：单回合同一工具连续失败 `>= 3` 次、`run_code` 退化、Turn 崩溃/超时、Swarm Alert、Workflow 失败或 Schedule 退化。

### 1.2 对 `Harness²` 经验的取舍

- **保留三点核心启发**：① **双层解耦不污染主 Prompt**（经验不无脑塞进常驻系统提示词）；② **休眠按需组件优先**（项目规约优先落为按需 `.deepai/skills/`）；③ **`project_domain` vs `agent_invariant` 双轴拆分**（业务仓库缺陷留项目池，底层 Agent 共性短板导出给 `deepai-eval evolve`）。
- **放弃照搬自动试修 Contrastive Probe**：论文是在固定评测基准上比较 Harness 改前/改后得分；开放多语言业务仓库中让后台无交互 Agent 拆 test hunk + fix hunk 跑红绿单测，大量环境/规范类问题根本无法单测验证，80% 会落入 `inconclusive`，性价比极低，且与 `deepai-app` 现有的异构 `/swarm` 严重重叠。

### 1.3 与现有子系统的边界分工

| 子系统 | 职责定位 | 作用范围 | 是否在线注入主上下文 |
|---|---|---|---|
| `internal/memory` | 用户偏好、对话事实与历史记忆 | 用户 / 会话级 | 是（按相关性注入） |
| `internal/bot/training.go` | Bot 人设与跨项目通用技能（`SaveBotSkillTool` / `UpdateBotPersonaTool`） | Bot 级（跨项目） | 按需加载通用 Skill |
| **`internal/findings`（本设计）** | **项目待治理问题池、项目避坑 Skill 候选与一键行动闭环** | **项目 / Repo 级** | **否（旁路沉淀，仅人工确认落盘）** |
| `millken/deepai-eval evolve` | 上游 `deepai` CLI 核心引擎演进 | 引擎仓库级 | 否（按需消费 `agent_invariant` 导出） |

---

## 2. 现状约束（基于当前源码核实）

| # | 代码事实 | 源码位置 | 架构约束与决策 |
|---|---|---|---|
| **F1** | `m.global` 不承载 `tool_call_end` / `steer_applied`（且 `translateAgentEvent` 置空 `te.Result`），`1024` 缓冲满时直接断开订阅者 | `internal/bot/manager.go:1593-1598`、`internal/bot/bus.go:17,95-101` | 不经 `SubscribeAll` 反向拼装轨迹；在各结算边界直挂轻量化非阻塞 `Tap` |
| **F2** | 会话新增消息在 `EventTurnEnd` 发布前已写入 `app.db`（`m.opts.Store.AppendMessage`），但 `messages` 表**无 `turn_id` 列**（仅 `(id, session_id, seq, ...)`）；Swarm 讨论已持久化于 `swarms/<id>/board.jsonl` | `internal/bot/manager.go:1566-1570`、`../deepai/pkg/chat/session.go:51-62`、`internal/swarm/board.go:49-60` | 前台 `EventRef` 携带精确 `MsgSeqStart`/`MsgSeqEnd`，后台经 `SessionMessageLoader.LoadRange` 回读完整原文（兼适配 `MemoryStore`） |
| **F3** | `agentConversation.RunTurn` 构造 `agent.AgentConfig` 时尚未传入 `Metrics` | `internal/bot/agentruntime.go:286-312` | 补挂回合级内存 `turnMetricsCollector` 回传标量 `[]ToolResultMetric` |
| **F4** | 多工作区已有 `canonicalDir` 归一化；`SwarmState.WorkDir` 与 `wfsvc.RunView.WorkDir` 均保留宿主项目根路径 | `internal/bot/workspaces.go:14-35`、`internal/swarm/board.go:70-73`、`internal/wfsvc/manager.go:118` | 后台 Worker 统一还原宿主项目根路径，确保多平面记录归入同一 `project_id` |
| **F5** | `POST /v1/swarms` 已支持接收 `{work_dir, title, prompt}` 自动建会话、`EnsureSwarm` 并提交 `/swarm` 任务 | `internal/bot/swarm_bridge.go:313-375` | 一键「拉起 `/swarm` 修复」直接复用既有编排链路，零重复造轮子 |
| **F6** | `SecretStore` 存第三方明文密钥；`training.go` 的 `hasHiddenOrControlUnicode`、`validateTrainingTextSafety` 与 `rejectStoredBotSecrets` 均为 `package bot` **未导出函数** | `internal/bot/secrets.go:38-45`、`internal/bot/training.go:40-77,169-205` | 由 `bot` 桥接层向 `findings` 注入校验回调（`SkillValidator`），避免循环依赖并复用动态 Shell 块拦截 |
| **F6b** | **项目 Skill 仅在进程启动时按单一 `workDir` 加载进 `BaseSkills`**，`agentConversation.RunTurn` 每回合只克隆 `BaseSkills` + `botSkillsDir`，未按 `in.WorkDir` 动态加载项目目录 | `cmd/deepai-app/runtime.go:199-200`、`internal/bot/agentruntime.go:233-249` | Task 3 同步补齐 `agentruntime.go` 按回合动态加载 `<in.WorkDir>/.deepai/skills/`，保证多工作区写入即热生效 |
| **F7** | Workflow 真实终态枚举为 `OutcomeError` / `OutcomeStalled` / `OutcomeTimeout` / `OutcomeMemory`（不存在 `"failed"`） | `../deepai/pkg/workflow/runstore.go:19-28`、`internal/wfsvc/manager.go:938-966` | Phase 2 通道 A 精确匹配该四态，排除 `OutcomeOK`、`OutcomeRunning` 与 `OutcomeCancelled` |
| **F8** | 派生执行会重建 `SendOptions` 或派生子 `Run`（队列、未消费 `steer`、`WakeCoordinator`、Schedule `TriggerChain`、`wfsvc`）；`appHomeFn` 支撑测试隔离；HTTP 非 `GET/HEAD` 自动校验 `CanWrite()`；`go.mod` `replace` 指向 `../deepai` | `internal/bot/queue.go`、`internal/bot/manager.go:1615-1621`、`internal/bot/swarm_bridge.go`、`internal/swarm/tools.go`、`internal/schedule/service.go`、`internal/schedule/automation.go`、`internal/wfsvc/manager.go`、`internal/wfsvc/tools.go`、`cmd/deepai-app/runtime.go:85-97`、`internal/bot/server.go:262-326`、`go.mod:7,117` | 持久化传递 `DisableFindings`；测试用 `t.TempDir()`；写接口复用 `CanWrite()`；实施 PR 前同步 `deepai` 依赖版本 |

---

## 3. 总体架构与模块拓扑

### 3.1 轻量化全异步数据流

```text
┌──────────────────────────────────────────────────────────────────────────────┐
│ [在线结算点] — 零 I/O、零文本拷贝、仅投递 < 2 KiB 纯标量 EventRef             │
│   Phase 1: Chat Turn (manager.runTurn) · Swarm (PublishSwarmEvent)           │
│   Phase 2: Workflow (wfsvc)            · Schedule (RunChanged)               │
└───────────────────────────────────┬──────────────────────────────────────────┘
                                    │ DisableFindings==true 或满载 → 立即返回
                                    │ 非阻塞 select → eventCh (cap=256, <512KiB)
                                    ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│ [后台单 Ingest Worker] (internal/findings/tap.go)                            │
│  1. canonicalDir 归一化 + Worktree 溯源宿主项目根路径                         │
│  2. 后台 5s TTL + 500ms 超时 git status --porcelain=v2 --branch -uno 快照    │
│  3. [通道 A 严格硬故障] → dedup_key 同日窗口 upsert 写入 findings.db         │
│  4. [命中通道 B 高信噪比门控] → 按需回读 app.db / swarms/<id>/board.jsonl     │
│     → Stage-0 ScrubFullText (SecretStore 明文+正则, 失败 Fail-Closed)        │
│     → CropSanitizedText (<=16 KiB) → 非阻塞投递 observerCh (cap=64)          │
└───────────────────┬──────────────────────────────────────┬───────────────────┘
                    │ 通道 A 直接入库                       │ 已脱敏 ObserveJob
                    │                                      ▼
                    │            ┌─────────────────────────────────────────────┐
                    │            │ [后台 Observer Worker] (observer.go)        │
                    │            │  • 默认同源模型 · 6 次/min 限流             │
                    │            │  • <untrusted_trajectory_data> 定界提取     │
                    │            │  • Stage-1 二次清洗 → 空数组零落盘          │
                    │            └─────────────────────────┬───────────────────┘
                    └──────────────────┬───────────────────┘
                                       ▼ 单库原生 SQLite WAL 写入
┌──────────────────────────────────────────────────────────────────────────────┐
│ [存储层] ~/.deepai/app/findings.db (SQLite WAL, 物理独立于 app.db)            │
│   表: projects · findings · clusters · triage_runs · triage_leases           │
└──────────────────────────────────────┬───────────────────────────────────────┘
                                       │
          ┌────────────────────────────┴────────────────────────────┐
          ▼                                                         ▼
┌────────────────────────────────────┐    ┌────────────────────────────────────┐
│ [Phase 1 核心] 一键行动闭环         │    │ [Phase 2 可选] 轻量集中 Triage      │
│  • 拉起 /swarm 修复 (复用 bridge)  │    │  • triage_leases 租约防并发         │
│  • 创建 GitHub Issue (gh CLI)      │    │  • target_head 只读 worktree 核实   │
│  • 写入 .deepai/skills/<n>/SKILL.md│    │  • 聚类 + gh issue 查重 + --dry-run │
│  • 标记 resolved / dismissed       │    │  • 单 SQLite 事务提交 + 导出不变量  │
└────────────────────────────────────┘    └────────────────────────────────────┘
```

### 3.2 包与文件布局

```text
internal/findings/
  types.go       — EventRef、ToolMetricSummary、Finding、Cluster、TriageRun、ActionReq 等模型与枚举
  store.go       — findings.db (WAL) 初始化与迁移、projects/findings/clusters/triage_runs/triage_leases CRUD、dedup_key upsert、Worktree 溯源、5s TTL Git 快照
  tap.go         — Service 生命周期、非阻塞 EventRef 入队、Ingest Worker、通道 A 硬故障规则、app.db / board.jsonl 按需回读与 Stage-0 脱敏裁剪管道
  observer.go    — 通道 B 2 类高信噪比门控、observerCh (cap=64)、令牌桶限流、受信模型校验、JSON 提取与 Stage-1 二次清洗
  actions.go     — 一键行动执行器（拉起 /swarm、gh issue create、安全写入 .deepai/skills/、resolved/dismissed）
  triage.go      — [Phase 2] 轻量离线集中治理（triage_leases、target_head 分离只读视图、聚类销账、--dry-run、单事务提交、export-invariants）
internal/bot/
  findings_bridge.go — 结算钩子接线、DisableFindings 传递、/v1/findings/* HTTP 路由与 /metrics 指标
cmd/deepai-app/
  findings_cmd.go    — CLI 子命令：status | list | add | resolve | dismiss | fix | triage | export-invariants
```

---

## 4. 宁缺毋滥的旁路采集规格与防递归隔离

### 4.1 热路径纯引用信封（`EventRef`）

前台回调不接收、不克隆任何 `models.Message`，总常驻队列预算 `256 * ~2 KiB < 512 KiB`：

```go
type ToolMetricSummary struct {
    ToolName   string // bash / edit_file / run_code / ...
    Status     string // completed / failed / ...
    Outcome    string // run_code: ok / error / timeout / call_limit / memory / cancelled
    TargetKey  string // 文件类工具取 ToolResultMetric.Path，其余（含 bash）取 ToolResultMetric.ArgsHash（零命令明文泄漏）
    DurationMs int64
}

type EventRef struct {
    Plane           string              // chat | swarm | workflow | schedule
    BotID           string
    WorkDir         string              // 原始工作区路径（后台 Worker 统一归一化）
    SessionID       string
    TurnID          string
    MsgSeqStart     int                 // 本回合落库消息起始 seq（含），供 LoadRange 精确切片
    MsgSeqEnd       int                 // 本回合落库消息结束 seq（含）
    SwarmID         string
    CompletedEdge   bool                // Swarm 仅在 prevStatus!=Completed && newStatus==Completed 单次跃迁边沿置 true
    RunID           string              // Workflow / Schedule 运行 ID
    Model           string              // 当前回合模型别名（供观察员默认同源复用）
    TurnStatus      string              // completed | failed | timed_out | cancelled
    CancelSource    string              // client | shutdown | ...
    ErrorKind       string              // swarm alert: error | stall | worktree | quota
    WorkflowOutcome string              // error | stalled | timeout | memory | ok | cancelled
    ScheduleStatus  string              // failed | timed_out | ...
    AutoAnswers     int
    HadSteer        bool                // runTurn 的 emit 包装器收到 EventSteerApplied 时置 true
    HasReviewerPost bool                // Swarm 完结时是否含 role=="reviewer" 发言
    SideHintLikely  bool                // 只读扫描本回合 out.Messages[len(history):] 全部 RoleAI 文本（零拷贝）
    Metrics         []ToolMetricSummary // 最多保留 32 项标量摘要
    DisableFindings bool
    OccurredAt      time.Time
}
```

### 4.2 显式侧信道（一等公民）

用户顺手标记的信噪比是 **100%**，作为最核心入口：

- Web 消息气泡操作栏提供 **「📌 记入项目问题池」**（预填该条消息摘要与当前 `work_dir`，允许一句话补充）；
- HTTP `POST /v1/findings` 与 CLI `deepai-app findings add -w <proj> "..."`；
- 请求体上限 **`8 KiB`**（超长直接返回 `400 Bad Request`，绝不静默截断），经后台 `ScrubFullText` 完整脱敏后以 `source="manual"`、`signal_kind="manual_note"` 直接写入 `findings.db`。

### 4.3 通道 A：严格收紧的确定性硬故障（零 Token）

> **明确不收录白名单（防噪音铁律）**：普通的单次或偶发 `bash` 编译报错、单测失败（TDD 先红后绿）、`edit_file` 匹配未命中、`grep` 无结果——**一律不入池**。

| 阶段 | `signal_kind` | 触发条件（精确对齐运行时枚举） | 默认 `axis` |
|---|---|---|---|
| **Phase 1** | `repeated_tool_failure` | 单回合内**同一工具连续失败 `>= 3` 次**，或回合结束时同一 `(ToolName, TargetKey)` 失败 `>= 2` 次且仍未恢复 | `agent_invariant`（内置工具）或 `project_domain`（`bash`） |
| **Phase 1** | `runcode_degradation` | `run_code` 的 `Outcome` ∈ `{call_limit, timeout, memory, error}` 且同回合后续出现 `>= 3` 次串行 `bash`/单文件读调用 | `agent_invariant` |
| **Phase 1** | `turn_abnormal_end` | `TurnStatus` ∈ `{failed, timed_out}`（排除 `CancelSource` 为 `client` / `shutdown`） | `agent_invariant` |
| **Phase 1** | `swarm_member_alert` | Swarm 告警 `ErrorKind` ∈ `{error, stall, worktree}`（排除外部限额 `quota`） | `project_domain` / `agent_invariant` |
| **Phase 2** | `workflow_run_failed` | `WorkflowOutcome` ∈ `{OutcomeError, OutcomeStalled, OutcomeTimeout, OutcomeMemory}`（排除 `OutcomeOK`、`OutcomeRunning`、`OutcomeCancelled`） | `project_domain` |
| **Phase 2** | `schedule_run_degraded` | `ScheduleStatus` ∈ `{failed, timed_out}` 或 `AutoAnswers > 0` | `project_domain` |

**同日窗口聚合与 `dismissed` 防复弹**：对所有通道 A 记录计算 `dedup_key = sha256(project_id + "|" + signal_kind + "|" + target_key + "|" + YYYY-MM-DD)`。入库前在单事务内先查同 `dedup_key` 当日是否已存在 `status = 'dismissed'` 的记录——若已存在则仅累加 metrics、**当日不再新建 `open` 行**（次日新日期键才重新评估）；否则执行：
`INSERT ... ON CONFLICT(dedup_key) WHERE dedup_key IS NOT NULL AND status = 'open' DO UPDATE SET occurrence_count = occurrence_count + 1, updated_at = excluded.updated_at, git_head = excluded.git_head`。

### 4.4 通道 B：高信噪比语义观察员（按需回读完整上下文 + 先脱敏后裁剪）

> **明确移除**：无针对性的 `>= 15` 步绕路猜想、以及 `TODO` / `FIXME` / `race` / `leak` 等在 Go/Zig/Rust 对话中极易误中的宽泛高频词。

仅保留 **2 类高信噪比门控**：

1. **`side_observation`（Swarm `reviewer` 遗留 & 带代码坐标的顺手隐患）**：
   - Swarm 仅在 **`CompletedEdge == true`**（`Active → Completed` 单次状态跃迁边沿）且 `HasReviewerPost == true` 时触发（忽略后续重复 `swarm_updated`）：后台读取 `swarms/<id>/board.jsonl` 中评审与收尾消息，仅提取明确未被本次合入的遗留隐患；
   - 普通 Chat Turn 命中 `SideHintLikely`（`runTurn` 零拷贝只读扫描 `out.Messages[len(history):]` 中**全部 `RoleAI` 文本 `Content`**，不限于最后一句 `FinalOutput`；要求**同时**包含“范围外顺手提示”短语如 `顺便发现` / `另外注意` / `不在本次` / `未修改` 与明确文件路径/行号坐标如 `foo.go:123` 或 `src/...`）：后台通过注入的 **`SessionMessageLoader.LoadRange(ctx, sessionID, msgSeqStart, msgSeqEnd)`**（同时适配 `SQLiteSessionStore` 与 `MemoryStore`）精确回读本回合消息，杜绝排队续跑读串回合。
2. **`user_steer_correction`（用户中途 `steer` 纠偏）**：
   - `runTurn` 的 `emit` 包装器捕获到 `EventSteerApplied` 后置 `HadSteer == true`：后台同样经 `SessionMessageLoader.LoadRange` 精确回读本回合完整消息（包含被纠偏前的操作与用户插话），专门判断是否暴露出**可复用的项目工程约定/构建命令/禁区规则**（`target_hint="project_skill"`）。若只是临时需求变更或一次性偏好，提示词要求直接返回 `{"findings": []}`（零落盘）。

**两步脱敏安全管道与模型信任边界**：

1. **Stage-0 `ScrubFullText(raw, botSecretValues)`**：在后台对回读的**完整原文**执行当前 `botID` `SecretStore` 全部非空明文密钥降序字面量替换为 `[REDACTED:BOT_SECRET]`，剥离隐藏/双向 Unicode 控制字符，正则掩码 `Bearer`、`sk-`、`gh[pousr]_`、`enc:v1:`、`token|api_key|secret|password = ...` 及 URL 内嵌凭据。**`SecretStore` 读库报错时严格 Fail-Closed**：跳过本次外部 LLM 观察并记入 `secret_store_err` 指标。
2. **`CropSanitizedText(sanitized, 16 KiB)`**：仅在脱敏完成后按 UTF-8 rune 边界裁剪，且绝不切裂 `[REDACTED:...]` 占位符。
3. **定界隔离与模型约束**：输入包裹于 `<untrusted_trajectory_data>...</untrusted_trajectory_data>`；默认同源复用 `EventRef.Model`（若配置 `findings_model`，启动时校验其已注册于 `cfg.Models`，否则启动报错）；`observerCh cap=64` 满载即弃，`6 次/分钟` 令牌桶限流；模型返回结果入库前经 Stage-1 二次清洗（`title <= 200B`、`detail <= 2 KiB`、`evidence <= 2 KiB`）。

### 4.5 派生执行防自激递归矩阵

| 阶段 | 执行平面 / 跃点 | 持久化载体 | 传播路径 | 短路点 |
|---|---|---|---|---|
| **Phase 1** | `Session` / `Queue` / `Steer` / 工具 `ctx` | `sessions.disable_findings`、`QueuedMessage.DisableFindings`、`tools.WithDisableFindings(ctx, ...)` | `prepareTurnLocked` 合并 `s.disableFindings \|\| opts.DisableFindings`；入队、未消费 `steer` 转队列及出队全程透传 | `Tap.OnTurnSettled` |
| **Phase 1** | `Swarm` / `WakeCoordinator` | `SwarmState.DisableFindings` | 闭合全部 3 处 `EnsureSwarm` 入口（HTTP `POST /v1/swarms`、`/swarm`、盘中 `swarm` 工具，单调或更新 `\|=`）；`RunNativeWorkerTurn`、`WakeCoordinator` 与 `PublishSwarmEvent` 透传 | `Tap.OnSwarmEvent` |
| **Phase 2** | `Schedule` 与 `TriggerChain` 下游 | `schedule.Options.DisableFindings`、`runs.work_dir`、`runs.disable_findings` | `triggerDownstreamChainsLocked` 强制 `child.DisableFindings = upstream.DisableFindings \|\| ds.Options.DisableFindings`；`ScheduleDispatcher.Fire` 消费 `run.DisableFindings \|\| sch.Options.DisableFindings`（仅当 `sch.Options` 为真才永久污染下游专属会话） | `Tap.OnScheduleFinished` |
| **Phase 2** | `wfsvc` `.dwf.js` 工作流 | `RunRequest.DisableFindings` → `RunView.DisableFindings` | 闭合全部 3 处 `StartRun` 入口（`fireWorkflow`、HTTP/CLI、`workflow_run` `ctx`） | `Tap.OnWorkflowFinished` |
| **全部** | `Observer` 异步推理 | 直调底层 `llm.LLMProvider` | 不建会话、不发总线事件、不挂工具 | 天然不触发 `Tap` |

---

## 5. SQLite 存储模型（`~/.deepai/app/findings.db`）

### 5.1 选型与运行时隔离

- **物理独立于 `app.db` 与 `modernc.org/sqlite` DSN 规范**：避免与高频对话消息持久化争夺写锁；打开 DSN 统一对齐 `app.db`：`dbPath + "?_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)&_pragma=busy_timeout(5000)&_txlock=immediate"`（确保连接池每条新连接均生效，而非单次 `db.Exec("PRAGMA ...")`），写连接池固定 `SetMaxOpenConns(1)`。
- **跨进程原生协同**：后台守护进程单写者 Worker 负责异步采集写入；CLI 子命令通过 SQLite WAL + `busy_timeout` 原生读写，无需手写 `flock` 或字节游标。
- **测试与临时模式**：`findings.Service` 显式接收 `DBPath string`（生产为 `filepath.Join(appHome(), "findings.db")`，单测为 `t.TempDir()`，`--ephemeral` 模式不启用）。
- **Worktree 反向溯源与后台 Git 快照**：Swarm 直接取 `SwarmState.WorkDir`（手动补录命中 `<appHome>/worktrees/...` 时后台执行 `500ms` 超时 `git rev-parse --path-format=absolute --git-common-dir` 还原）；Workflow 路径剥离 `/.worktrees/<name>`。后台按 `project_id` 缓存 `5s` TTL 的 `git status --porcelain=v2 --branch --untracked-files=no`（`500ms` 超时），记录 `git_head` 与三态 `git_dirty`。

### 5.2 表结构（Schema）

```sql
CREATE TABLE IF NOT EXISTS projects (
    id                TEXT PRIMARY KEY,               -- <slug>-<sha256(canon_dir)[:8]>
    canon_dir         TEXT NOT NULL UNIQUE,
    display_name      TEXT NOT NULL,
    last_git_head     TEXT NOT NULL DEFAULT '',
    created_at        INTEGER NOT NULL,
    updated_at        INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS clusters (
    id                TEXT PRIMARY KEY,               -- [Phase 2]
    project_id        TEXT NOT NULL REFERENCES projects(id),
    status            TEXT NOT NULL DEFAULT 'active', -- active | resolved_upstream | dismissed
    title             TEXT NOT NULL,
    summary           TEXT NOT NULL DEFAULT '',
    axis              TEXT NOT NULL,
    issue_url         TEXT NOT NULL DEFAULT '',
    last_checked_head TEXT NOT NULL DEFAULT '',
    workdir_dirty     INTEGER NOT NULL DEFAULT 0,
    updated_at        INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_clusters_proj_status
    ON clusters(project_id, status, updated_at DESC);

CREATE TABLE IF NOT EXISTS findings (
    id                TEXT PRIMARY KEY,               -- fnd_<hex>
    project_id        TEXT NOT NULL REFERENCES projects(id),
    source            TEXT NOT NULL,                  -- manual | hard_signal | observer
    plane             TEXT NOT NULL,                  -- chat | swarm | workflow | schedule | manual
    signal_kind       TEXT NOT NULL,                  -- manual_note | repeated_tool_failure | side_observation | user_steer_correction | ...
    axis              TEXT NOT NULL,                  -- project_domain | agent_invariant
    target_hint       TEXT NOT NULL,                  -- code_or_issue | project_skill | workflow_guard | global_harness
    severity          TEXT NOT NULL DEFAULT 'medium', -- low | medium | high
    status            TEXT NOT NULL DEFAULT 'open',   -- open | actioning | actioned | resolved | dismissed
    title             TEXT NOT NULL,
    detail            TEXT NOT NULL,
    files_json        TEXT NOT NULL DEFAULT '[]',     -- JSON string[]
    evidence          TEXT NOT NULL DEFAULT '',
    provenance_json   TEXT NOT NULL DEFAULT '{}',     -- session_id / turn_id / swarm_id / run_id / model
    git_head          TEXT NOT NULL DEFAULT '',
    git_dirty         INTEGER,                        -- NULL=未知, 0=clean, 1=dirty
    dedup_key         TEXT,                           -- 仅通道 A 硬故障填充（同日窗口聚合）
    occurrence_count  INTEGER NOT NULL DEFAULT 1,
    cluster_id        TEXT REFERENCES clusters(id),
    action_type       TEXT NOT NULL DEFAULT '',       -- swarm | issue | skill | resolved | dismissed
    action_ref_json   TEXT NOT NULL DEFAULT '{}',     -- {"swarm_id":...} / {"issue_url":...} / {"skill_path":...}
    action_started_at INTEGER,                        -- 置 actioning 的抢占时间戳（供超时核对/恢复）
    dismiss_reason    TEXT NOT NULL DEFAULT '',
    exported_at       INTEGER,                        -- agent_invariant 幂等导出时间戳
    created_at        INTEGER NOT NULL,
    updated_at        INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_findings_proj_status
    ON findings(project_id, status, updated_at DESC);
CREATE UNIQUE INDEX IF NOT EXISTS idx_findings_dedup_open
    ON findings(dedup_key)
    WHERE dedup_key IS NOT NULL AND status = 'open';
CREATE INDEX IF NOT EXISTS idx_findings_export
    ON findings(axis, exported_at)
    WHERE axis = 'agent_invariant' AND exported_at IS NULL;

CREATE TABLE IF NOT EXISTS triage_runs (
    id                TEXT PRIMARY KEY,               -- [Phase 2]
    project_id        TEXT NOT NULL REFERENCES projects(id),
    target_head       TEXT NOT NULL DEFAULT '',
    status            TEXT NOT NULL,                  -- ok | error
    summary_md        TEXT NOT NULL DEFAULT '',
    finding_count     INTEGER NOT NULL DEFAULT 0,
    resolved_count    INTEGER NOT NULL DEFAULT 0,
    created_at        INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS triage_leases (
    project_id        TEXT PRIMARY KEY REFERENCES projects(id),
    owner_id          TEXT NOT NULL,
    expires_at        INTEGER NOT NULL
);
```

---

## 6. 一键行动闭环（Phase 1 核心）与轻量集中治理（Phase 2）

### 6.1 一键行动执行器（打破“报告吃灰”）

Web 抽屉与 CLI 直接对每条 `open` Finding 提供 **4 个即时闭环动作**（全部要求 `CanWrite()` 与人工确认）：

> **防双击/并发原子抢占状态机（`V5-H3`）**：执行任何外部副作用（`/swarm`、`gh issue create`、写入 `SKILL.md`）**之前**，必须在 SQLite `BEGIN IMMEDIATE` 事务中原子执行 `UPDATE findings SET status = 'actioning', action_started_at = ?, action_type = ? WHERE id = ? AND status = 'open'`。若影响行数为 `0`，直接返回 `409 Conflict`（附当前状态与已有 `action_ref`）；动作明确失败则回退 `status = 'open'`，成功则置 `status = 'actioned'` 并回填 `action_ref_json` 与计入北极星采纳指标。进程崩溃遗留的超时 `actioning` 行允许人工核对后通过 `PATCH` 重置回 `open` 或标为 `actioned`/`resolved`。

1. **拉起 `/swarm` 修复（`POST /v1/findings/{id}/actions/swarm`）**：
   - 抢占成功后复用 `swarm_bridge.go`（`POST /v1/swarms` 内部逻辑）在 `project.canon_dir` 创建新会话与 Swarm，自动拼装包含 Finding 标题、详情、`files` 坐标、脱敏 `evidence` 及来源会话 ID 的修复提示词（`DisableFindings: false`，以便修复过程中顺手发现的新隐患仍可入池；若由 Phase 2 Triage 衍生则置 `true`）；
   - 成功后更新 `status='actioned'`、`action_ref={"session_id":...,"swarm_id":...}`。
2. **创建 GitHub Issue（`POST /v1/findings/{id}/actions/issue`）**：
   - 支持 `preview: true` 先返回可编辑的 `title` / `body` 草案并可选执行 `gh issue list --state open --search` 查重提示（预览不抢占状态）；
   - 用户确认（`preview: false`）抢占成功后在 `project.canon_dir` 调用 `gh issue create --title ... --body ...`，解析返回 URL 后更新 `status='actioned'`、`action_ref={"issue_url":...}`。
3. **沉淀为项目 Skill（`POST /v1/findings/{id}/actions/skill`）**：
   - 面向 `target_hint='project_skill'`（典型如 `user_steer_correction` 提炼的构建命令/规范），生成带 frontmatter 的 Skill Markdown 草案；
   - 写入前**强制校验**：① 名称校验（`^[a-z0-9][a-z0-9_-]{0,47}$`）与路径穿越防线，严格限定目标路径在 `<canon_dir>/.deepai/skills/<name>/SKILL.md` 内；② 通过 `bot` 桥接层注入的 `SkillValidator` 回调复用 `validateTrainingTextSafety`、`rejectStoredBotSecrets` 与动态 Shell 块（``!`...` ``）拦截（`V5-H1`）；③ **防静默覆盖**：目标 `SKILL.md` 已存在时默认返回 `409 Conflict`，仅当请求显式传 `overwrite: true` 时覆写（`V5-H3`）；
   - **热加载配套**：同步在 `internal/bot/agentruntime.go:233-249` 按回合动态加载 `<in.WorkDir>/.deepai/skills/`（`!in.Extensions.IsolatedPrompt && in.WorkDir != ""`），确保写入后下一回合立刻生效（`V5-H1`）。
4. **标记已解决 / 忽略（`PATCH /v1/findings/{id}`）**：
   - 一键设为 `resolved` 或 `dismissed`（可选附 `dismiss_reason`），也支持将超时卡死的 `actioning` 手工核对后重置回 `open`。

### 6.2 轻量集中治理 Triage（Phase 2，砍掉 `--mode verify`）

当日常采纳率证明问题池长期值得批量整理时，再启用轻量 Triage：

1. **触发条件**：项目存在 `status='open'` 且未归簇记录，**或**存在 `clusters.status='active'` 且当前已提交 `HEAD != last_checked_head`。
2. **租约防并发与心跳续期（`V5-M1`）**：在 `triage_leases` 中通过 SQLite `BEGIN IMMEDIATE` 获取租约（支持 `expires_at` 防死进程残留；已被占用则返回 `409 Conflict`）；持租约期间后台按 **`TTL/3` 心跳续期 `expires_at`**，防止慢 Triage 被误抢占。
3. **固定 `target_head` 只读快照核实（`V5-M2`）**：若目标目录**非 Git 仓或尚无提交（unborn `HEAD`）**，跳过临时 worktree 检出并禁用 `resolved_upstream` 自动销账；否则创建临时分离 worktree（`~/.deepai/app/tmp/triage-<project_id>`）前先 `os.RemoveAll` 清理残留目录并执行 `git -C <canon_dir> worktree prune`（清除 `SIGKILL` 死引用），再执行 `git worktree add --detach`（`defer` 清理），避免业务工作区未提交修改导致误判 `resolved_upstream`。
4. **只读聚类与查重**：启动锚定只读视图的 Triage Agent（`DisableFindings: true`），联合新记录与存量 `active` 簇去重、核查源码是否已在 `target_head` 修复、并调用 `gh issue list --state open` 关联既有 Issue。
5. **`--dry-run` 与带租约 CAS 的单事务提交（`V5-M1`）**：`--dry-run` 清理临时视图后直接返回内存预览（**零写库**）；正式运行在**单个原生 SQLite `BEGIN IMMEDIATE ... COMMIT` 事务**首句校验 `SELECT 1 FROM triage_leases WHERE project_id = ? AND owner_id = ? AND expires_at > ?`（失守则立即回滚报错，杜绝并发双写覆盖），通过后原子写入 `triage_runs`、更新 `clusters` 与 `findings`，并释放 `triage_leases`。
6. **不变量导出**：`deepai-app findings export-invariants` 按 `axis='agent_invariant' AND exported_at IS NULL` 输出 JSONL 供 `deepai-eval evolve` 消费，并在同一 SQLite 事务中回填 `exported_at`。

---

## 7. HTTP API、CLI 与北极星可观测性指标

### 7.1 HTTP API（挂载于 `internal/bot/server.go`，继承 Token 与 RBAC）

| 阶段 | 方法与路径 | 权限 | 说明 |
|---|---|---|---|
| **P1** | `GET /v1/findings/projects` | Read | 列出所有项目及 `open` 数量、各动作计数与最近更新 |
| **P1** | `GET /v1/findings?work_dir=<p>&status=open\|all&limit=100` | Read | 按项目分页读取 Findings 列表 |
| **P1** | `POST /v1/findings` | Write | 手动补录一条问题（`<= 8 KiB`，脱敏入库，返回 `202 Accepted`） |
| **P1** | `PATCH /v1/findings/{id}` | Write | 标记 `resolved` / `dismissed`（可附 `dismiss_reason`） |
| **P1** | `POST /v1/findings/{id}/actions/swarm` | Write | 一键拉起 `/swarm` 修复并返回 `session_id` / `swarm_id` |
| **P1** | `POST /v1/findings/{id}/actions/issue` | Write | 预览（`preview: true`）或创建 GitHub Issue 并回填 URL |
| **P1** | `POST /v1/findings/{id}/actions/skill` | Write | 预览或安全写入 `<canon_dir>/.deepai/skills/<name>/SKILL.md` |
| **P2** | `POST /v1/findings/triage` | Write | 触发轻量批量治理（`dry_run: true/false`；租约冲突 `409 Conflict`） |
| **P2** | `GET /v1/findings/triage?work_dir=<p>` | Read | 查询 `triage_runs` 历史与 `clusters` 列表 |

### 7.2 CLI 子命令（`cmd/deepai-app/findings_cmd.go`）

```bash
# Phase 1
deepai-app findings status                                  # 汇总各项目 open 数与采纳率概览
deepai-app findings list [-w ~/proj] [--all] [--json]       # 查看项目问题池
deepai-app findings add [-w ~/proj] "一句话问题描述"         # 手动记入项目池
deepai-app findings fix <id> [--action swarm|issue|skill]   # 触发一键闭环动作
deepai-app findings resolve <id>                            # 标记已解决
deepai-app findings dismiss <id> [--reason "..."]           # 标记忽略

# Phase 2
deepai-app findings triage [-w ~/proj] [--dry-run]          # 轻量批量聚类与 HEAD 核实
deepai-app findings export-invariants [-o out.jsonl]        # 幂等导出 agent_invariant
```

### 7.3 Prometheus `/metrics` 指标（含北极星采纳率指标）

- **`deepai_findings_action_total{action="swarm|issue|skill|resolved|dismissed"}`**（**北极星指标**：直接衡量问题池是“真有用”还是“全是噪音”）
- `deepai_findings_recorded_total{source="manual|hard_signal|observer", axis="project_domain|agent_invariant"}`
- `deepai_findings_dropped_total{reason="event_queue_full|observer_queue_full|rate_limited|secret_store_err|write_error"}`
- `deepai_findings_observer_runs_total{status="ok|empty|error"}`

---

## 8. 两阶段务实实施计划与验证门槛

### Phase 1（MVP — 先落地、日常跑两周验证真实价值）

1. **Task 1：SQLite 存储层、Worktree 溯源、完整脱敏裁剪与窗口聚合去重**
   - 文件：`internal/findings/{types.go, store.go, store_test.go}`
   - 验收：`go test -race ./internal/findings` 通过，覆盖：`modernc.org/sqlite` DSN 参数在多连接下生效且 WAL 并发读写无锁冲突、Swarm/Workflow Worktree 溯源、`dedup_key` 同日 `open` 累加、`dismissed` 当日不复弹而次日重开（`V5-M3`）、跨 `16 KiB` 裁剪边界合成密钥经 `ScrubFullText → CropSanitizedText` 零残片泄漏。
2. **Task 2：`turnMetricsCollector`、纯引用 `Tap`、收紧通道 A、按需回读观察员与防递归隔离**
   - 文件：`go.mod`（同步 `deepai`）、`internal/store/store.go`、`internal/bot/{agentruntime.go, runtime.go, queue.go, manager.go, swarm_bridge.go}`、`internal/swarm/{board.go, manager.go, tools.go}`、`internal/findings/{tap.go, observer.go, tap_test.go}`
   - 验收：`go test -race ./internal/findings ./internal/bot/... ./internal/swarm/...` 通过，覆盖：阻塞 SQLite 写入下 `EventTurnEnd` 先行完成（零阻塞前台）；单次或偶发 `bash`/编辑失败 **0 入池**、同一 `Path`/`ArgsHash` 连续失败 `>= 3` 次正常入池且零命令明文泄漏（`V5-H4`）；`SessionMessageLoader.LoadRange` 在排队续跑下不串回合、`Swarm` 仅在 `CompletedEdge` 单次触发（`V5-H2`）；`emit` 捕获 `HadSteer` 及全回合 `RoleAI` 扫描命中中间回复里的顺手隐患（`V5-M4`）；`SecretStore` 报错时 Fail-Closed 零外发；`DisableFindings` 在队列、未消费 `steer`、`Swarm` 与 `WakeCoordinator` 中全链路短路。
3. **Task 3：一键行动执行器、项目 Skill 动态加载、HTTP API、CLI 与 Web 工作台闭环**
   - 文件：`internal/findings/{actions.go, actions_test.go}`、`internal/bot/{agentruntime.go, findings_bridge.go, protocol.go, server.go, metrics.go, findings_http_test.go}`、`cmd/deepai-app/{findings_cmd.go, serve.go, runtime.go}`、`internal/bot/web/{index.html, app.js, styles.css}`
   - 验收：`go vet ./... && go test -race ./...` 通过；覆盖只读 Token `403` 拦截、`/v1/findings` 手动补录 `8 KiB` 超限 `400`、双击/并发一键行动原子抢占返回 `409 Conflict`（`V5-H3`）、Skill 目标文件已存在默认 `409`、Skill 写入路径穿越/动态 Shell 块/凭据拦截及**多工作区写入 `<in.WorkDir>/.deepai/skills/` 后下一回合热生效**（`V5-H1`）、Web 消息气泡「📌 记入项目池」与项目抽屉基本操作。

### Phase 1 → Phase 2 演进门槛（Gate）

日常真实使用 **2 周**后复盘 `/metrics` 与 `findings.db`：
- 若 `(swarm + issue + skill + resolved) / (swarm + issue + skill + resolved + dismissed)` 显著健康且周均有效采纳持续产生，再启动 Phase 2；
- 若某类自动采集源 `dismissed` 占比过高，优先继续收紧或关闭该规则，而不是堆砌更复杂的离线治理层。

### Phase 2（价值验证后再扩展）

4. **Task 4：补齐 `Workflow` 与 `Schedule`（含 `TriggerChain`）两平面采集与 `DisableFindings` 透传**
   - 文件：`internal/wfsvc/{manager.go, tools.go}`、`internal/bot/{workflow_bridge.go, schedule.go}`、`internal/schedule/{types.go, store_sqlite.go, service.go, automation.go, tool.go}`、`internal/findings/tap.go`
   - 验收：精确匹配 Workflow 四类失败终态（排除 `OutcomeOK`/`OutcomeCancelled`）；验证 `治理任务 A → TriggerChain → 默认配置下游 B 失败` 零记录且不污染 B 的独立周期运行。
5. **Task 5：轻量离线 Batch Triage 与 `agent_invariant` 导出**
   - 文件：`internal/findings/{triage.go, triage_test.go}`、`cmd/deepai-app/findings_cmd.go`、`internal/bot/findings_bridge.go`
   - 验收：覆盖 `triage_leases` 并发 `409 Conflict` + 心跳续期与失守租约 CAS 中止回滚（`V5-M1`）、非 Git/空仓降级与残留 worktree `prune`（`V5-M2`）、`--dry-run` 严格零写库、未提交工作区修改不误判 `resolved_upstream`、新提交触发存量 `active` 簇复验、单 SQLite 事务原子提交以及 `export-invariants` 幂等不重复导出。

---

## 9. 版本演进与修订记录

### 9.1 v4 → v5 瘦身对照

| 维度 | v4 设计（`650d525`） | v5 精简实战版 | 演进原因 |
|---|---|---|---|
| **存储与事务** | JSONL + 字节游标 + `ExpectedCursor/StartOffset` 轮转 CAS + `staging/` + `pending_commit.json` 两阶段封条 + 双 `flock` | 独立 `~/.deepai/app/findings.db`（SQLite WAL，单事务 + `triage_leases`） | 项目已重度使用 SQLite；用原生 ACID 替代自造文件事务引擎，复杂度直降 60%+ |
| **前台采集** | `32 MiB` 原子内存预算 + `StepSample` 窄字段投影（剥离成功输出与大参数） | `< 2 KiB` 纯标量 `EventRef` 引用信封 + 后台按需回读 `app.db`/`board.jsonl` | 前台零文本拷贝，同时治好观察员因缺少上下文而“失明”的问题 |
| **通道 A（硬信号）** | 单次工具失败即记录“摩擦恢复链” | 单次失败一律不入池；仅记录连续失败 `>= 3` 次与真崩溃/超时/告警，同日窗口聚合 | 杜绝 TDD 与正常编译报错在几天内把问题池冲成噪音垃圾场 |
| **通道 B（观察员）** | 含 `>= 15` 步绕路与 `TODO/FIXME/race/leak` 宽泛高频词 | 仅保留 Swarm `reviewer` 遗留、带代码坐标的顺手发现与用户 `steer` 纠偏 | 剔除脑补废话与高频误报，聚焦最高信息密度信号 |
| **交付与验证** | 静态 `report.md` + 内置 `--mode verify` 四重双臂对照自动试修 | **一键行动闭环（`/swarm`、`gh issue`、`.deepai/skills/`、解决/忽略）** + 两周 Gate 后再做轻量 Triage | 消除“报告吃灰”最后一公里，避免与 `/swarm` 重复造低 ROI 轮子 |
| **安全/并发不变量** | R1–R3（非阻塞、幂等提交、防递归、先脱敏再裁剪、Fail-Closed、固定 `target_head`） | **全部完整保留**，并由 SQLite 事务、纯引用回读、两步脱敏管道等更简单原语直接承接 | 安全与正确性不降级，实现与维护成本大幅下降 |

### 9.2 v5 → v5.1 对抗式自审修订

| 编号 | 级别 | 对抗式自审发现的缺陷 | v5.1 闭环方案 |
|---|---|---|---|
| **V5-H1** | High | 多工作区模式下 `agentruntime.go` 未按 `in.WorkDir` 加载项目 `.deepai/skills/`，且 `training.go` 校验函数未导出 | Task 3 补齐按回合动态加载 `<in.WorkDir>/.deepai/skills/`；由 `bot` 注入 `SkillValidator` 回调（复用动态 Shell 块与凭据拦截） |
| **V5-H2** | High | `messages` 表无 `turn_id` 导致排队续跑回读串回合；`swarm_updated` 可重复触发观察员 | `EventRef` 增 `MsgSeqStart/MsgSeqEnd` 与 `CompletedEdge`；后台经 `SessionMessageLoader.LoadRange` 精确切片回读 |
| **V5-H3** | High | 一键行动执行前无状态抢占，双击/重试会重复建 Issue 或双开 Swarm；Skill 覆写缺保护 | 新增 `status='actioning'` 与 `action_started_at` 在 `BEGIN IMMEDIATE` 中原子抢占（冲突返回 `409`）；`SKILL.md` 已存在默认 `409` |
| **V5-H4** | High | `ToolResultMetric` 无 `bash` 命令前缀字段，强截参数引入未脱敏泄漏面 | `TargetKey` 严格对齐现有字段：文件类取 `Path`，其余（含 `bash`）取 `ArgsHash` |
| **V5-M1** | Medium | `triage_leases` 缺续期与提交时 `owner_id` CAS，慢 Triage 会并发双写覆盖 | 持租约期间按 `TTL/3` 心跳续期；正式提交事务首句核验 `owner_id` 与 `expires_at` |
| **V5-M2** | Medium | `triage_view` 未处理非 Git/空仓降级与 `SIGKILL` 残留 worktree | 非 Git/unborn `HEAD` 跳过检出并禁用自动销账；创建前先清理目录并 `git worktree prune` |
| **V5-M3** | Medium | `modernc.org/sqlite` 需 DSN 设 PRAGMA；当日已 `dismiss` 硬故障 5 分钟后会复弹 | 统一 DSN 参数与 `SetMaxOpenConns(1)`；同 `dedup_key` 当日已 `dismissed` 则抑制新建 `open` |
| **V5-M4** | Medium | `runTurn` 未记录 `hadSteer`；仅扫描 `FinalOutput` 会漏检中间回复中的顺手隐患 | `emit` 包装器捕获 `EventSteerApplied` 置 `hadSteer=true`；零拷贝扫描本回合全部 `RoleAI` 文本 |
