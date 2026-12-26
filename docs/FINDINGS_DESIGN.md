# Project Findings：`deepai-app` 旁路问题发现与按项目集中治理架构设计（供评审）

> 状态：**草案 v1（待评审；评审通过后再创建 Master Issue 与子任务 Issues）**。日期 2026-12-26。
> 目标：借鉴 `google-research/harness2`（*Harness²: Recursive Agent Harnessing for an Open World*，arXiv:2610.14224）的双层解耦与行为反差诊断经验，在 `deepai-app` 日常多项目使用过程中，以**前台零侵入、零上下文税、写时零去重**的方式旁路捕获项目缺陷与 Agent 执行摩擦，**按项目（Workspace）分组追加沉淀**，并在后续按项目统一聚类、对照验证（Probe）与分流落地。
> 前置与参照：`deepai-app` 多工作区与会话运行时（`internal/bot`）、异构蜂群编排（`internal/swarm`）、脚本化工作流服务（`internal/wfsvc` 及 `deepai` 主仓 `docs/WORKFLOW_DESIGN.md`）、定时任务服务（`internal/schedule`）、异步去重队列与安全扫描（`internal/memory/queue.go`、`internal/memory/security.go`）、以及引擎自进化水位线机制（`millken/deepai-eval` `internal/evalcmd/evolve.go`）。
> 不在本文范围：在线热路径自动改写系统提示词、未经人工确认静默向业务主分支提交/推送代码、写入阶段实时跨会话向量查重。

---

## 0. 结论（一句话）

新增高内聚的 `internal/findings` 包，并在 `deepai-app` 的四个结算边界（Chat Turn、Swarm 事件、Workflow 完结、Schedule 运行完结）挂载非阻塞旁路探针（`Tap`）：通过 **“零 Token 硬摩擦信号直录 + 高价值行为反差触发异步轻量观察员”** 双通道提取问题，经凭据脱敏后**按归一化项目路径（`canonicalDir(workDir)`）只追加写入 `~/.deepai/app/findings/<project_id>/findings.jsonl`**；待集中处理（手动 CLI/Web 触发或夜间 `schedule` 批处理）时，再按项目增量消费水位线，完成 **`git_head` 时效淘汰 → 同源聚类 → 双轴分流（项目代码/Issue/按需 Skill/校验 Workflow vs. 全局 Agent 机制演进） → 隔离 Worktree 门禁验证（Probe） → 审阅报告交付**。

五条核心不变量：

1. **热路径零上下文税与零阻塞**：绝不在前台主会话 System Prompt 中注入“顺手记录问题”指令，绝不因旁路队列满载、磁盘错误或观察员模型超时阻塞 `TurnEnd` 与 SSE/WS 推流（满载超时直接丢弃并计入 `/metrics`）。
2. **写时纯追加（Append-Only）、去重全后置**：发现阶段不读历史账本、不建跨会话锁、不做相似度去重，单条记录单次 `O_APPEND` 落盘；去重、时效过滤与优先级加权全部推迟到集中处理阶段（跨会话自然重复频次即真实优先级）。
3. **零业务工作区污染**：所有沉淀账本、游标水位线与集中治理报告一律存放在 `~/.deepai/app/findings/` 状态域下，绝不向业务代码仓写入任何临时文件或污染 `git status`。
4. **物理级防自激递归（Bypass Loop Guard）**：异步语义观察员采用无会话直调（不进 `bot.Manager`），且集中治理触发的一切 Session / Swarm / Workflow / Schedule Run 均携带 `DisableFindings: true` 标记，物理阻断“复盘任务自身报错又触发新旁路记录”的死循环。
5. **先验证（Probe）后交付，水位线原子推进**：遵循 `Harness²` “无对照验证不采纳”原则，集中治理产出的代码补丁必须过独立 Worktree 编译/测试，产出的 `.dwf.js` 脚本必须过 `workflow.ValidateFile`；仅当治理报告完整落盘后才通过 `tmp + os.Rename` 原子推进该项目的 `cursor.json` 偏移量。

---

## 1. 背景与 `Harness²` 经验映射

### 1.1 日常使用中被白白丢掉的三类高价值信号

`deepai-app` 作为常驻多工作区 AI 工作台，日常围绕不同项目（如 `millken/zi`、`dnsoa/nexus`、`podto/zichat` 等）高频运行对话、异构 Swarm 与定时任务。使用过程中持续产生三类高价值副产物，目前均随会话结束而沉没：

1. **顺手发现的项目周边隐患（Side-Observations）**：主 Agent 或 Swarm 只读 `reviewer`（如 `agy` / `claude`）在排查 A 问题读源码时，经常顺带指出“注意 `foo.go:142` 存在未加锁路径 / 边界未校验，不在本次任务范围内故未修改”，事后极易遗忘。
2. **人机纠偏与工程环境暗坑（Contrastive Friction）**：Agent 在某项目反复调错构建命令、漏跑生成脚本、踩模块禁区，直到用户发 `steer` 中途打断纠偏，或连续试错 15+ 步才绕过去——这暴露出该项目缺少对应的按需 Skill、校验脚本或工程文档。
3. **工具链与运行时退化（Harness Degradation）**：`edit_file` 频繁匹配失败、`run_code` 触碰 `call_limit` 后整场退回串行 `bash`、Swarm Worker 假死、上下文未按预期老化或压缩。

### 1.2 `google-research/harness2` 四项关键经验的工程转化

`Harness²`（arXiv:2610.14224）研究如何在固定模型权重且无标准答案验证器的开放世界中持续优化 Agent 运行体系，其实验结论直接指导本架构的取舍：

| `Harness²` 实验发现与机制 | 论文实证依据 | 本架构的工程化决策 |
|---|---|---|
| **执行环与演进环双层解耦，警惕常驻上下文堆砌** | 新任务从干净基础 Harness 启动，事后在第二层更新经验库（`EXPERIENCE.md`）；消融显示无脑往上下文塞记忆（ReasoningBank）在编码任务上反降 6.6 分 | **彻底放弃主 Prompt 内联记录**：在线会话保持纯净，问题提取在 Turn 结算后走后台旁路；沉淀产物优先落为**休眠按需组件**（项目 `.deepai/skills/`、`.dwf.js` 脚本）而非常驻长 Prompt |
| **无标准答案下的“行为反差信号”（Behavioral Contrast）** | 没有评测集标准答案时，通过轨迹中的工具报错重试、未重读校验输出、前后执行行为差异来诊断弱点 | **捕获轨迹摩擦与人类 `steer` 反差**：将用户 `steer` 打断、紧邻回合否定重来、Swarm `reviewer` 打回、工具失败恢复链作为一等反差信号 |
| **`Invariant` vs `Domain-Specific` 双轴诊断拆分** | 将编辑器拆为通用流程习惯（Invariant）与领域约束（Domain），合并为笼统编辑器后 WorkBuddy-Bench 从 77.5 降至 74.6，JobBench 从 36.0 降至 32.3 | **每条问题显式标记 `axis`**：`project_domain`（归属当前业务项目的代码 Bug、测试缺口、构建规范）与 `agent_invariant`（跨项目共性的 `deepai` 工具/调度/压缩短板），集中处理时分别路由到项目治理或上游 `deepai-eval evolve` |
| **未经 Probe 验证的单次自改有害** | 让 Agent 发现问题后直接改自身配置而不做对照探测验证，性能比完全不改下降约 10% | **在线只记账、离线集中 Probe**：发现阶段零自动修改；集中处理阶段攒够跨会话证据簇后，在隔离 Worktree / 静态校验器中跑通验证门禁，生成可审阅提案由人工确认落盘 |

### 1.3 与 `deepai-eval evolve` 的边界分工

- **`millken/deepai-eval evolve`**：面向 **`deepai` CLI 引擎开发者**，读取 CLI 的 `~/.deepai/deepai.db` 与 `~/.deepai-metrics.jsonl`，目标是修改 `millken/deepai` 核心 Go 代码。
- **`deepai-app` Project Findings（本设计）**：面向 **`deepai-app` 托管的每一个业务项目（Workspace）**，数据源是 `~/.deepai/app/app.db`、异构 Swarm 消息板、Workflow 运行记录与定时任务，核心目标是**按业务项目沉淀并治理该项目的代码隐患、工程规范与专属技能**；同时将横向提炼出的 `agent_invariant` 共性问题导出给 `evolve` 反哺底层引擎。

---

## 2. 现状约束（已对 `deepai-app` 源码核实）

本设计建立在对 `millken/deepai-bot`（模块 `github.com/millken/deepai-app`）当前源码逐行核实的 8 条事实之上：

| # | 代码事实 | 源码位置 | 对架构设计的约束与决策 |
|---|---|---|---|
| **F1** | **全局事件总线 `m.global` 不承载工具级与插话明细，且慢消费者会被直接断开**：`m.global`（`m.SubscribeAll`）仅发布 `session_created/deleted`、`turn_start/end`、`schedule_*`、`bot_*`、`swarm_*`、`workflow_*`；回合内的 `tool_call_end`、`steer_applied`、`compact`、`error` **仅发往单会话 `s.bus`**，且 `translateAgentEvent` 为防止大文件冲垮前端流已将 `te.Result = nil` 置空。此外 `bus.publish` 在订阅者 `1024` 缓冲满时直接调用 `s.closeLocked(true)` 丢弃订阅连接 | `internal/bot/manager.go:1296,1418-1444,1593-1598`、`internal/bot/agentruntime.go:504-519`、`internal/bot/bus.go:17,95-101` | **不走 `m.SubscribeAll` 反向拼装轨迹**：直接在四个结算锚点调用非阻塞 `Tap` 接口——特别是 `manager.go:runTurn` 结算处天然持有本次新增的完整消息切片 `out.Messages[len(history):]`、`t.workDir`、`TurnSummary` 以及是否触发过 `steer`，零序列化损耗且不受 `m.global` 慢订断连影响 |
| **F2** | **`deepai-app` 尚未挂载 `AgentConfig.Metrics`**：`agentConversation.RunTurn` 构造 `agent.New(agent.AgentConfig{...})` 时未传 `Metrics` 字段（为 `nil`），导致 `deepai` 核心已有的 `TurnMetrics` / `ToolResultMetric`（含 `Status:"failed"`、`Offloaded`、`DurationMs`、`run_code` 的 `Outcome: ok|error|timeout|call_limit|memory`）在 `deepai-app` 中被静默丢弃 | `internal/bot/agentruntime.go:286-312`、`../deepai/pkg/agent/metrics.go:49-93` | 在 `agentConversation.RunTurn` 内注入轻量的回合级内存收集器 `turnMetricsCollector`（实现 `agent.MetricsSink`），随 `TurnOutput` 一并返回给 `runTurn`，使旁路通道 A 无需对 `RoleTool` 文本做脆弱正则即可拿到精确的工具失败与 `run_code` 退化指标 |
| **F3** | **多工作区路径已有统一归一化实现，Swarm 与 Workflow 均保留宿主项目根路径**：工作区通过 `canonicalDir`（`~` 展开 + `Abs` + `EvalSymlinks` + `Clean`）归一化；Swarm 即使为 `coder` 创建 `~/.deepai/app/worktrees/<swarm_id>/<member>` 隔离目录，`SwarmState.WorkDir` 仍记录宿主项目根路径且 `MemberState.BaseCommit` 记录起始 commit；`wfsvc.RunView.WorkDir` 同样记录宿主项目根路径 | `internal/bot/workspaces.go:14-35`、`internal/swarm/board.go:70-73,203`、`internal/swarm/worktree.go:78`、`internal/wfsvc/manager.go:118` | 统一复用 `CanonicalProjectDir`：优先取 `SwarmState.WorkDir` / `RunView.WorkDir` / `activeTurn.workDir`；若传入路径含 `/.worktrees/<name>` 段或位于 `~/.deepai/app/worktrees/` 下，反向解析回主仓根目录，确保同一项目的四平面问题 100% 落入同一项目桶 |
| **F4** | **`SendOptions` 与 `TurnInput` 已有成熟的布尔治理开关范式**：现有 `DisableSelfTrain bool` 已贯穿 `SendOptions` → `activeTurn` → `TurnInput` → `botTurnEnv`，被 IM 渠道与 `SwarmHost.RunNativeWorkerTurn` 用于按回合屏蔽自训练工具 | `internal/bot/manager.go:1030,1111,1511`、`internal/bot/runtime.go:69`、`internal/bot/swarm_bridge.go:104` | 同构新增 `DisableFindings bool`（并在 `wfsvc.RunRequest` 中约定 `DisableFindings bool`），所有集中治理任务及其派生的 Swarm Worker / Workflow Run 一律置 `true`，从根源杜绝自激递归 |
| **F5** | **`appHomeFn` 支持无全局污染的单测隔离**：`cmd/deepai-app/runtime.go` 通过可覆盖的 `appHomeFn` 定位 `~/.deepai/app/`，避免单测过早触发 `config.Home()` 的 `sync.Once` | `cmd/deepai-app/runtime.go:85-97` | `findings.Service` 显式接收 `BaseDir string`（生产环境传入 `filepath.Join(appHome(), "findings")`，单测传入 `t.TempDir()`；`--ephemeral` 模式下不启动持久化 `findings.Service`） |
| **F6** | **`internal/memory` 已有成熟的有界后台队列与安全威胁扫描实现**：`UpdateQueue` 实现了带 `Close(ctx)` 排空、`recover()` 保护与超时防死锁的后台队列；`security.ScanContent` 覆盖了不可见控制字符、凭据外带与提示词注入特征检测 | `internal/memory/queue.go:55-145`、`internal/memory/security.go:11-69` | 旁路异步观察员复用相同的有界 Worker + 优雅退出模型（但**不做同会话合并覆盖**，保证每轮发现独立追加）；落盘前统一过凭据脱敏与控制字符清洗 |
| **F7** | **HTTP Server 已具备完善的 Token 鉴权与只读/管理员 RBAC 拦截**：非 `GET`/`HEAD` 请求自动校验 `p.CanWrite()`，只读 Token 无法触发状态变更 | `internal/bot/server.go:262-326` | 新增 `/v1/findings/*` 路由直接挂载于 `s.auth(...)` 下：只读 Token 仅可查看项目问题池与历史报告，手动补录（`POST`）与触发集中治理（`POST /v1/findings/triage`）天然要求写权限 |
| **F8** | **`go.mod` 本地 `replace` 与版本钉死状态**：`deepai-bot/go.mod` 第 117 行 `replace github.com/millken/deepai => ../deepai`，本地 `../deepai` 已含 `TurnMetrics` 增强（PR #95）与 `pkg/workflow`（PR #98/#99），但第 7 行伪版本号仍停在 `4c85555` | `go.mod:7,117` | 正式提交实施 PR 前同步升级 `github.com/millken/deepai` 依赖伪版本，确保脱离本地 `replace` 也可独立编译测试 |

---

## 3. 总体架构与模块拓扑

### 3.1 四层数据流架构

```text
┌─────────────────────────────────────────────────────────────────────────────┐
│ [在线执行环 Execution Harness] — 零额外 Prompt、零阻塞、主流程完全无感        │
│                                                                             │
│  ① Chat Session Turn     ② Heterogeneous Swarm     ③ Workflow     ④ Schedule │
│    (manager.runTurn)       (claude/agy/codex/deepai)  (wfsvc)       (Service)│
└───────────┬─────────────────────────┬────────────────────┬─────────────┬────┘
            │ OnTurnSettled           │ OnSwarmEvent       │ OnWFFinish  │ OnSchedFinish
            ▼                         ▼                    ▼             ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│ [L1 旁路采集层 Findings Tap] (internal/findings/tap.go)                      │
│  • DisableFindings 短路过滤（阻断自激递归）                                   │
│  • 项目路径归一化 + Worktree → 宿主项目 BaseDir 反向溯源 + Git HEAD 快照缓存   │
└───────────────────┬─────────────────────────────────────┬───────────────────┘
                    │ 零成本同步提取                        │ 命中反差门控 → 非阻塞投递
                    ▼                                     ▼
┌───────────────────────────────────────┐ ┌───────────────────────────────────┐
│ [L2-A 硬摩擦信号直录器]               │ │ [L2-B 异步语义观察员队列]          │
│  • 工具失败 / 重试恢复链              │ │  • 有界 chan (cap=128)，满载即弃    │
│  • run_code call_limit/timeout 退化   │ │  • 触发：用户 Steer / 紧邻纠偏 /    │
│  • Turn 超时 / Panic / 流错误         │ │    顺手隐患提及 / 15+ 步绕路回合    │
│  • Swarm Worker 报错/卡死 / WF Stall  │ │  • 轻量无状态 LLM 结构化提取 JSON   │
└───────────────────┬───────────────────┘ └─────────────────┬─────────────────┘
                    └───────────────────┬───────────────────┘
                                        ▼ 凭据脱敏 (RedactSecrets)
┌─────────────────────────────────────────────────────────────────────────────┐
│ [L3 按项目只追加沉淀池 Project Spool] (~/.deepai/app/findings/<project_id>/) │
│  • project.json    — 项目规范路径、slug、git remote 元信息                   │
│  • findings.jsonl  — O_APPEND 纯追加流水账（写时零去重、带 git_head 与证据锚点）│
│  • cursor.json     — 集中治理已消费字节水位线（仅成功后 tmp+Rename 原子更新）  │
└───────────────────────────────────────┬─────────────────────────────────────┘
                                        │ 按项目按需 / 定时批量拉取 (增量尾读)
                                        ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│ [L4 按项目集中治理闭环 Batch Triage] (internal/findings/triage.go)           │
│  1. 时效过滤：对比记录 git_head 与当前 HEAD，淘汰已修复或已删除文件的陈旧项    │
│  2. 同源聚类：合并跨会话重复问题（频次 = 优先级权重），核查项目源码与在案 Issue│
│  3. 双轴路由 (Propose)：                                                     │
│     • project_domain → 待审 Issue 草稿 / Worktree 修复补丁 / 项目 Skill / DWF│
│     • agent_invariant → 导出 _global_invariants.jsonl 供 deepai-eval evolve  │
│  4. 门禁探测 (Probe) & 交付：独立 Worktree 跑测试 / ValidateFile → 产出报告   │
└─────────────────────────────────────────────────────────────────────────────┘
```

### 3.2 包与文件布局（高内聚线性组织）

遵循线性高内聚原则，不拆分碎片小文件或单实现接口，全部核心逻辑收敛在 `internal/findings` 包的 5 个文件中，外加薄桥接层：

```text
internal/findings/
  types.go       — 核心数据结构：FindingRecord、ProjectMeta、CursorState、TriageReport、枚举常量
  spool.go       — 项目分桶 ID 计算、Worktree 反向溯源、Git HEAD 轻量快照、凭据脱敏、findings.jsonl O_APPEND 写入与增量尾读、cursor.json 原子推进
  tap.go         — Service 生命周期（Start/Close）、四平面结算入口（RecordTurn/RecordSwarm/RecordWorkflow/RecordSchedule）与通道 A 硬信号直录规则
  observer.go    — 通道 B 反差门控判定、有界异步 Worker 池、无状态 LLM JSON Schema 提取器与速率限制
  triage.go      — L4 按项目集中治理引擎：增量加载、git_head 时效校验、聚类与源码核实 Agent、可选隔离验证与报告落盘
internal/bot/
  findings_bridge.go — bot.Manager 挂载钩子、/v1/findings/* HTTP 路由与 Prometheus 指标导出
cmd/deepai-app/
  findings_cmd.go    — CLI 子命令：deepai-app findings list | show | add | triage | status
```

### 3.3 项目归属归一化与 Worktree 反向溯源规则

所有发现记录必须归入唯一的宿主业务项目，避免子代理分支或软链接产生幽灵项目桶：

1. **基础路径规范化**：复用 `canonicalDir(raw)`（展开 `~` → `filepath.Abs` → `filepath.EvalSymlinks` → `filepath.Clean`）。
2. **Swarm Worktree 溯源**：
   - Swarm 事件直接读取 `SwarmState.WorkDir`（创建蜂群时已锚定宿主会话工作区）。
   - 若直接收到某路径形如 `<appHome>/worktrees/<swarm_id>/<member>`，优先查内存 `swarm.Manager` 映射回 `SwarmState.WorkDir`；若蜂群已卸载，通过 `git -C <path> rev-parse --path-format=absolute --git-common-dir` 取主仓 `.git` 父目录还原。
3. **Workflow `.worktrees` 溯源**：
   - 若路径匹配 `<repoRoot>/.worktrees/<run_or_actor>`，直接剥离 `/.worktrees/...` 后缀还原为 `<repoRoot>`。
4. **项目桶目录命名（可读且无碰撞）**：
   - `project_id = < sanitize(filepath.Base(canonDir)) >-< hex(sha256(canonDir))[:8] >`，例如 `/Users/millken/github.com/millken/zi` → `zi-4f9a2c1e`。既方便人工在 `~/.deepai/app/findings/` 下直观辨认，又彻底避免不同组织下同名仓库（如 `orgA/app` 与 `orgB/app`）冲突。
5. **轻量 Git 快照缓存**：
   - 为每条记录打上发现时刻的 `git_head`（40 位 SHA 或短 SHA）与 `git_dirty` 标记。按 `project_dir` 做 `5s` TTL 内存缓存（直接读 `<repo>/.git/HEAD` 与对应 packed-refs/loose ref，仅在复杂 worktree 时回退 `git rev-parse HEAD`），热路径耗时控制在微秒级。

---

## 4. 双通道旁路发现机制（L1 + L2 详细规格）

### 4.1 通道 A：零 Token 确定性硬摩擦信号（Hard Friction Signals）

在 `Tap` 收到四平面结算回调时，纯 Go 同步判定（耗时 `< 1ms`，不调 LLM），命中任一条件立即向项目 `findings.jsonl` 追加原始条目：

| 信号枚举 (`signal_kind`) | 触发条件（精确判定逻辑） | 默认 `axis` | 默认 `target_hint` |
|---|---|---|---|
| `tool_error_chain` | 单 Turn 内存在 `ToolResultMetric.Status == "failed"`：若后续同工具重试成功记为“摩擦恢复链”（暴露工具调用歧义或环境暗坑）；若至回合结束仍失败记为“未恢复工具失败” | `agent_invariant`（内置工具）或 `project_domain`（`bash` 编译/测试失败） | `tool_guidance` 或 `code_or_issue` |
| `runcode_degradation` | `ToolResultMetric.ToolName == "run_code"` 且 `Outcome` 为 `call_limit` / `timeout` / `memory` / `error`，且同回合后续出现 `>= 3` 次串行 `bash` 或单文件读调用 | `agent_invariant` | `global_harness` |
| `turn_abnormal_end` | `TurnSummary.Status` 为 `TurnFailed` 或 `TurnTimedOut`（排除用户主动 `CancelSource == "client"` 与进程退出 `"shutdown"`） | `agent_invariant` | `global_harness` |
| `swarm_member_alert` | Swarm 产生 `Alert`（`Kind` 为 `error` \| `stall` \| `worktree`，排除单纯外部账号 `quota` 耗尽）或 Worker 非零退出 | `project_domain` / `agent_invariant` | `workflow_guard` |
| `workflow_run_failed` | `wfsvc.RunView.Outcome` 为 `failed` 或 `stalled`（`OutcomeStalled`、`SchemaValidationError` 或门禁命令失败） | `project_domain` | `workflow_guard` |
| `schedule_run_degraded` | `schedule.Run.Status` 为失败/超时，或运行期间发生澄清超时被迫触发 `Question.Auto == true` 自动兜底应答 | `project_domain` | `project_skill` |

> 注：Swarm 原生 Worker 回合（`SwarmHost.RunNativeWorkerTurn`）不经 `Manager.runTurn`，由 `Swarm` 平面统一按 `Alert` 与消息板结论采集，避免同一 Worker 动作在 Chat 与 Swarm 重复记账。

### 4.2 通道 B：行为反差触发的异步语义观察员（Contrastive Semantic Observer）

仅当已完结的交互 Turn 或已结束的 Swarm 满足以下**三类高信息密度门控条件之一**时，才构造轻量 `ObserveJob` 非阻塞投递到后台观察员队列（普通顺畅问答 100% 跳过，零额外 Token 消耗）：

1. **门控 1 — 人机反差纠偏（`user_steer_or_correction`）**：
   - 本回合内发生过至少一次已应用的插话（`steerCount > 0`，即 `EventSteerApplied`）；
   - 或同一会话距上一轮结束 `< 3 分钟` 内，用户紧邻发出的新消息明显属于否定/返工纠偏，且上一轮发生过文件写操作或 `bash` 执行（观察员对比上一轮动作与本轮用户纠偏内容，提炼“刚才为什么做错了”）。
2. **门控 2 — 顺手隐患与评审遗留（`side_observation_or_review`）**：
   - Swarm 完结（`FinishSwarm` / `CompleteIfIdle`）且存在 `role == "reviewer"` 的成员在消息板发过评审意见：提取评审往返中**被指出但标注为“暂不处理 / 范围外 / 后续跟进”**的代码隐患；
   - 或常规 Turn 的 `FinalOutput` 中出现典型的顺带风险提示语义（轻量预筛关键词集如：`顺便发现`、`另外注意`、`潜在问题`、`不在本次`、`未修改`、`flaky`、`race`、`leak`、`TODO`、`FIXME` 等，预筛仅作唤醒门控，真伪由观察员 LLM 裁定）。
3. **门控 3 — 高阻力绕路回合（`high_friction_detour`）**：
   - 单 Turn `ToolCalls >= 15`（或单文件被连续 `edit_file` `>= 3` 次），虽然最终 `TurnCompleted`，但轨迹走了明显弯路（例如找错目录、猜错编译参数、踩了框架未文档化的约束）。

#### 观察员执行契约（轻量化与强约束）

- **无状态单次推理**：直接调用 `llm.LLMProvider`（可配置独立低成本模型别名 `findings_model`，未配时复用默认模型并以 `medium/low` 思考强度请求），`MaxTokens: 1024`，绝不挂载任何工具，耗时几秒即完。
- **输入裁剪预算**：仅喂入该回合的**压缩轨迹摘要**（用户指令 + 发生过的 `steer` 原文 + 工具调用序列 `[tool_name, target_path/cmd, status, error_head_300B]` + `FinalOutput` 尾部 `4 KiB`），单次观察 Prompt 硬上限控制在 `12 KiB`（约 `3k~4k` input tokens）以内。
- **严格 JSON 数组输出**：若观察员判定回合实际上完全健康（例如关键词误唤醒），返回 `{"findings": []}`，**零垃圾落盘**；若确实存在问题，可返回 `1~3` 条结构化问题项写入 `findings.jsonl`。
- **速率与预算熔断**：内置令牌桶限流（默认每分钟最多执行 `6` 次观察员 LLM 调用），突发高频并发时超出配额的语义观察任务直接降级仅保留通道 A 硬信号。

### 4.3 显式侧信道补录（零打断人工/Agent 随手记）

除了自动旁路，提供一条极轻量的显式侧信道：
- Web 工作台每轮消息气泡操作栏增加「📌 记入项目问题池」快捷动作（可选填一句话备注，自动带上当前 `work_dir`、`session_id`、`turn_id`、`git_head`）；
- HTTP `POST /v1/findings` 与 CLI `deepai-app findings add -w <proj> "..."`；
- 直接以 `signal_kind: "manual_note"` 追加进同一个项目的 `findings.jsonl`，与自动发现在集中处理阶段统一归并。

### 4.4 防自激递归与背压隔离

1. **`DisableFindings` 贯穿链路**：
   - `bot.SendOptions`、`bot.TurnInput`、`wfsvc.RunRequest` 新增 `DisableFindings bool`；
   - `Tap.RecordTurn` / `RecordWorkflow` 首行检查 `if in.DisableFindings { return }`；
   - `Observer` 直接调底层 `LLMProvider`，不经过 `bot.Manager`，天然不产生 `EventTurnEnd`。
2. **背压即弃（Drop-on-Full）**：
   - 观察员队列固定容量 `128`，投递采用非阻塞 `select { case q.ch <- job: default: metrics.IncFindingsDropped("queue_full") }`，**零等待**（比 `memory.UpdateQueue` 的 `2s` 阻塞更激进，确保对前台 Turn 绝对零延迟）。

---

## 5. 按项目只追加沉淀契约（L3 存储布局与 Schema）

### 5.1 目录结构

```text
~/.deepai/app/findings/
  _global_invariants.jsonl              # 集中治理阶段从各项目上浮导出的跨项目 Agent 通用缺陷
  zi-4f9a2c1e/                          # 项目桶：<slug>-<sha256(canonWorkDir)[:8]>
    project.json                        # 项目元信息（规范路径、git remote、创建与最近写入时间）
    findings.jsonl                      # 纯追加（O_APPEND）原始问题账本（写时不去重）
    cursor.json                         # 集中治理增量消费游标（byte_offset、已处理行数、上次报告 ID）
    triage/                             # 历次按项目集中治理的落盘产物
      20261226_213000_a1b2c3/
        report.md                       # 面向人工审阅的聚类治理报告
        proposals.json                  # 结构化候选动作清单（待开 Issue / Worktree 补丁 / 新增 Skill 草案）
```

### 5.2 `FindingRecord` 单行 JSON Schema（`findings.jsonl`）

每行是一个自包含 JSON 对象（字段坚持**“重客观证据锚点、轻主观武断定性”**）：

```json
{
  "id": "fnd_20261226_8f3a1c9b",
  "ts": "2026-12-26T12:15:04Z",
  "project_id": "zi-4f9a2c1e",
  "project_dir": "/Users/millken/github.com/millken/zi",
  "git_head": "bab75667e91c4a0d1234567890abcdef12345678",
  "git_dirty": true,
  "plane": "chat",
  "channel": "observer",
  "signal_kind": "side_observation",
  "axis": "project_domain",
  "target_hint": "code_or_issue",
  "severity_hint": "medium",
  "title": "VirtualList 动态行高卸载时未清理悬空 ResizeObserver 回调",
  "detail": "在排查滚动抖动读取 src/ui/virtual_list.zig 时发现 deinit 分支漏掉了 observer 注销，高并发重挂载可能访问已释放节点；因不在当前样式修复范围内未改动。",
  "files": [
    "src/ui/virtual_list.zig:214"
  ],
  "evidence_excerpt": "L214 deinit() 释放了 item_pool 但未移除 pending_resize 句柄",
  "provenance": {
    "bot_id": "default",
    "session_id": "sess_9d81c2a0",
    "turn_id": "turn_4b7e11",
    "msg_seq_start": 14,
    "msg_seq_end": 23,
    "model": "glm-5.4"
  }
}
```

关键字段约束：
- `plane`：`"chat"` | `"swarm"` | `"workflow"` | `"schedule"` | `"manual"`。
- `channel`：`"hard_signal"`（通道 A 直录）| `"observer"`（通道 B 异步提炼）| `"manual"`（显式补录）。
- `axis`（对齐 `Harness²` 双轴）：
  - `"project_domain"`：目标业务项目的代码缺陷、测试空白、构建/环境暗坑、项目规范缺失；
  - `"agent_invariant"`：`deepai` / `deepai-app` 自身的工具契约、提示词、上下文管理、蜂群/工作流调度缺陷。
- `target_hint`（对齐 `Harness²` 组件路由）：
  - `"code_or_issue"` | `"test_gap"` | `"project_skill"` | `"workflow_guard"` | `"project_doc"` | `"tool_guidance"` | `"global_harness"`。
- `provenance`：仅存轻量 ID 与序号区间（如 `session_id` + `msg_seq_start..end`，或 `swarm_id` + `board_seq` + `member`，或 `workflow_run_id`），不在 `findings.jsonl` 重复拷贝几百 KB 的原始会话消息。

### 5.3 凭据脱敏与安全清洗

写入 `findings.jsonl` 前，所有字符串字段（`title`、`detail`、`evidence_excerpt`）统一经过 `SanitizeFindingText`：
1. 剥离不可见 Unicode 混淆字符与非法控制字符（复用 `internal/memory/security.go` 的字符级规则）；
2. 正则掩码常见凭据格式：`Authorization: Bearer <REDACTED>`、`sk-[A-Za-z0-9_-]{16,}`、`gh[pousr]_[A-Za-z0-9]{20,}`、`(?i)(token|api[_-]?key|secret|password)\s*[=:]\s*\S+` 以及 URL 中的 `://user:pass@`；
3. 单字段长度硬截断（`title <= 200B`、`detail <= 2 KiB`、`evidence_excerpt <= 2 KiB`），单行 JSON 严格小于 `8 KiB`。

### 5.4 增量尾读与水位线不变量（`cursor.json`）

完整复用 `deepai-eval evolve` 已在生产验证的两条文件游标铁律：
1. **防撕裂尾读**：当 `fileSize < cursor.ByteOffset`（文件被人工清空或重建）时自动重置偏移为 `0`；每次只读取到最后一个完整 `\n`（`bytes.LastIndexByte(buf, '\n')`），末尾可能正在并发 `O_APPEND` 的半行留待下次消费。
2. **成功后原子提交**：`--dry-run` 或集中治理中途取消/失败时**绝不推进** `cursor.json`；仅当治理报告落盘完成后，写入同目录 `cursor.json.<pid>.tmp` 并 `os.Rename` 原子替换。支持 `--reset-cursor` 或 `--reprocess-since <duration>` 回溯重跑。

---

## 6. 按项目集中处理闭环（L4 `Batch Triage & Verification`）

当某个项目积累了未消费的 `findings.jsonl` 记录后，按**单项目粒度**执行集中处理（拒绝跨无关业务项目混杂推理）。

### 6.1 三种触发方式

1. **CLI 按需治理**：`deepai-app findings triage -w ~/github.com/millken/zi [--mode report|verify] [--dry-run]`
2. **Web 工作台一键治理**：左栏工作区选择器旁展示该项目未处理的 Findings 计数徽章（如 `12 待处理`），点击抽屉可浏览原始流水并点击「集中归并分析」。
3. **定时空闲批处理**：直接利用 `deepai-app` 现有的 `internal/schedule` 创建每晚/每周定时治理任务（内部标记 `DisableFindings: true`），仅对存在新增未消费记录的项目运行归并并推送通知摘要。

### 6.2 四阶段集中治理流水线

```text
[增量原始记录 N 条]
       │
       ▼ Stage 1: Git 时效预筛 (Go 确定性执行)
  • 检查每条记录关联的 files[] 在 git_head..HEAD 之间是否已变更或删除
  • 标记 file_changed_since_capture / file_missing 元数据供核实员重点核查
       │
       ▼ Stage 2: 聚类去重与源码实证核查 (只读 Triage Agent, WorkDir = 目标项目)
  • 将 N 条原始流水按同一根因/模块归并为 M 个 Cluster（记录 cluster_size = 出现频次）
  • 用 read_file / grep / code_map 实地核查当前 HEAD 源码：
      - 已被后续提交顺手修掉 → 标记 status: "resolved_upstream" 直接淘汰
      - 属于误报/一次性偶发抖动 → 标记 status: "dismissed" 附淘汰理由
  • 拉取该项目当前打开的 gh issue list 查重，标注已有在案 Issue 编号
       │
       ▼ Stage 3: 双轴路由与候选方案生成 (Propose)
  • [Axis A: project_domain]
      ├─ 代码 Bug / 竞态 / 测试缺口 → 生成带精确 file:line、复现条件与修复思路的 Issue 提案
      │   （在 --mode verify 下，对高置信度小范围 Bug 自动拉起隔离 git worktree 试修）
      ├─ 高频工程摩擦（编译参数/目录约定/生成步骤反复踩坑）→ 遵循 Harness² 休眠组件原则：
      │   优先生成 .deepai/skills/<topic>/SKILL.md 或 .deepai/workflows/<check>.dwf.js 草案，
      │   仅核心全局红线才提议精简追加至项目 DEEPAI.md
  • [Axis B: agent_invariant]
      └─ 导出至 ~/.deepai/app/findings/_global_invariants.jsonl（带原始会话指针），
         供 deepai / deepai-app 核心仓集中演进消费
       │
       ▼ Stage 4: 对照门禁验证 (Probe Gate) & 审阅交付
  • 若生成了 .dwf.js 草案 → 强制调用 workflow.ValidateFile 静态校验 100% 通过
  • 若在隔离 worktree 生成了代码补丁 → 强制跑通项目构建与受影响包单测（失败则降级为纯 Issue 提案，绝不输出坏补丁）
  • 落盘 ~/.deepai/app/findings/<project_id>/triage/<run_id>/{report.md, proposals.json}
  • 原子推进 cursor.json 水位线（人工在 Web/CLI 审阅后一键确认创建 GitHub Issue 或应用补丁）
```

> **安全红线**：与 `deepai-eval evolve` 一致，集中治理引擎默认遵循 **Human-in-the-Loop 审阅制**——不自动向业务项目 `main` 分支执行 `git commit / push`，也不静默批量刷 GitHub Issues；所有聚类结论、去重后的 Issue 正文草稿、新增 Skill 文件或已通过测试的 Worktree 分支均汇总在 `proposals.json` 与 `report.md` 中，由开发者确认后一键落单或合入。

---

## 7. 接口契约：HTTP API、CLI 与可观测性

### 7.1 HTTP API（挂载于 `internal/bot/server.go`，继承 Token 与 RBAC）

| 方法与路径 | 权限要求 | 说明 |
|---|---|---|
| `GET /v1/findings/projects` | Read (`GET`) | 列出所有工作区的 Findings 统计（总条数、未消费待处理条数、最近发现时间、最近治理报告） |
| `GET /v1/findings?work_dir=<path>&status=pending\|all&limit=100` | Read (`GET`) | 按项目分页读取原始 `findings.jsonl` 记录（标注 ` seq >= cursor` 的 `pending` 状态） |
| `POST /v1/findings` | Write (`CanWrite`) | 显式补录一条项目问题（Web 消息卡片“📌 记入问题池”或外部脚本调用） |
| `POST /v1/findings/triage` | Write (`CanWrite`) | 对指定 `work_dir` 异步启动一次集中治理任务，返回 `triage_run_id` 并在 `m.global` 推送完成事件 |
| `GET /v1/findings/triage?work_dir=<path>` | Read (`GET`) | 列出该项目历次集中治理报告摘要与 `proposals.json` 详情 |

全局事件总线新增两个轻量通知事件（仅供前端刷新徽章与抽屉，不含大载荷）：
- `EventFindingRecorded`（`finding_recorded`）：携带 `{project_id, work_dir, pending_count, signal_kind, title}`；
- `EventFindingsTriaged`（`findings_triaged`）：携带 `{project_id, work_dir, triage_run_id, clusters, pending_count}`。

### 7.2 CLI 子命令（`cmd/deepai-app/findings_cmd.go`）

```bash
deepai-app findings status                         # 汇总所有项目的未处理问题数与水位线状态
deepai-app findings list [-w ~/github.com/proj]    # 查看指定项目未处理的原始发现流水（支持 --all / --json）
deepai-app findings add [-w ~/github.com/proj] "描述" # 手动随手记一条问题入当前项目池
deepai-app findings triage [-w ~/github.com/proj]  # 运行按项目集中聚类、源码核实与方案生成（支持 --dry-run / --mode verify）
```

### 7.3 Prometheus `/metrics` 新增指标（`internal/bot/metrics.go`）

- `deepai_findings_recorded_total{channel="hard_signal|observer|manual", axis="project_domain|agent_invariant"}`
- `deepai_findings_dropped_total{reason="queue_full|rate_limited|write_error"}`
- `deepai_findings_observer_runs_total{status="ok|empty|error"}`
- `deepai_findings_pending_records{project="<slug>"}`（实时反映各项目积压待治理数）

---

## 8. 分阶段实施计划与子任务拆解（供评审后建 Issue）

评审通过后，将创建 **1 个 Master Tracking Issue** 与以下 **5 个边界正交、可独立回归测试的子任务 Issue** 按序推进：

### Task 1：项目分桶只追加存储层、Worktree 溯源与脱敏水位线（`internal/findings` 基础层）
- **涉及文件**：`internal/findings/types.go`、`internal/findings/spool.go`、`internal/findings/spool_test.go`
- **实施要点**：
  1. 实现项目路径规范化与 Swarm / Workflow Worktree 反向溯源（`ResolveProjectDir`）及 `<slug>-<hash8>` 分桶目录管理；
  2. 实现 `5s` TTL 轻量 Git `HEAD` + dirty 状态快照读取；
  3. 实现 `SanitizeFindingText`（控制字符清理 + Token/APIKey/Bearer/URL 凭据掩码 + 长度截断）；
  4. 实现 `Spool.Append`（并发安全 `O_APPEND`）与 `Spool.ReadPending` / `CommitCursor`（半行保护、文件截断重置、`tmp + os.Rename` 原子提交水位线）。
- **可证伪验收标准**：
  - `go test -race ./internal/findings -run TestSpool` 100% 通过：覆盖 20 并发 Goroutine 同时 `Append` 无行撕裂、模拟末尾半行写入不误消费、文件清空后游标自动归零、Swarm/Workflow `.worktrees` 路径 100% 还原至宿主项目桶、含 `Bearer sk-xxx` 文本落盘后无明文残留。

### Task 2：运行时遥测补齐、`DisableFindings` 递归门禁与四平面硬信号直录（L1 + 通道 A）
- **涉及文件**：`go.mod`（同步 `deepai` 版本）、`internal/bot/agentruntime.go`、`internal/bot/runtime.go`、`internal/bot/manager.go`、`internal/bot/swarm_bridge.go`、`internal/bot/workflow_bridge.go`、`internal/bot/schedule.go`、`internal/wfsvc/manager.go`、`internal/findings/tap.go`、`internal/findings/tap_test.go`
- **实施要点**：
  1. 在 `agentConversation.RunTurn` 中挂载回合级 `turnMetricsCollector`（实现 `agent.MetricsSink`），将工具级 `ToolResultMetric` 随 `TurnOutput` 回传；
  2. 在 `SendOptions`、`TurnInput`、`wfsvc.RunRequest` 中补齐 `DisableFindings bool`；
  3. 在 `manager.runTurn`、`SwarmHost.PublishSwarmEvent`、`WorkflowOnEvent`、`scheduleObserver.RunChanged` 四个结算点接入 `Tap`，实现 §4.1 的 6 类零 Token 硬信号提取与落盘；
  4. 在 `internal/bot/metrics.go` 暴露 `deepai_findings_*` Prometheus 指标。
- **可证伪验收标准**：
  - `go test -race ./internal/findings ./internal/bot/...` 全部通过：验证工具失败恢复链、`run_code` `call_limit` 退化、`TurnTimedOut`、Swarm `Alert`、Workflow `OutcomeStalled` 均按宿主项目准确写入对应 `findings.jsonl`；同时验证 `DisableFindings: true` 的回合产生报错时**零落盘**。

### Task 3：行为反差异步语义观察员队列（通道 B）
- **涉及文件**：`internal/findings/observer.go`、`internal/findings/observer_test.go`
- **实施要点**：
  1. 实现三类高信息密度唤醒门控（`steer` 插话 / 3 分钟内紧邻纠偏回合、Swarm `reviewer` 遗留意见与回复顺手隐患提及、`>= 15` 步或单文件反复编辑绕路回合）；
  2. 实现 `cap=128` 有界非阻塞队列、令牌桶速率限制（6 次/分钟）、`12 KiB` 轨迹摘要裁剪器与 `Close(ctx)` 优雅排空；
  3. 实现无状态 `LLMProvider` JSON 提取与 Schema 校验，空数组结果零落盘。
- **可证伪验收标准**：
  - `go test -race ./internal/findings -run TestObserver` 通过：普通顺畅回合 LLM 调用次数精确为 `0`；注入 `steer` 或含顺手 Bug 提示的 Mock 回合准确异步落盘结构化 `FindingRecord`；队列打满时 `RecordTurn` 耗时 `< 1ms` 不阻塞且 `dropped_total` 准确递增。

### Task 4：按项目集中治理引擎（L4 `Triage`: 时效过滤、聚类查重、Probe 校验与报告生成）
- **涉及文件**：`internal/findings/triage.go`、`internal/findings/triage_test.go`
- **实施要点**：
  1. 实现 Stage 1 基于 `git_head..HEAD` 的变更检测与缺失文件标记；
  2. 实现 Stage 2/3 只读 Triage Agent（工作目录锚定目标项目，携带 `DisableFindings: true`，聚合重复记录、核对当前源码与 `gh issue list`、按 `project_domain` / `agent_invariant` 双轴产出 `proposals.json` 与 `report.md`，并将 `agent_invariant` 条目同步导出至 `_global_invariants.jsonl`）；
  3. 实现 Stage 4 Probe 门禁：候选 `.dwf.js` 强制过 `workflow.ValidateFile`，`--mode verify` 下的隔离 Worktree 补丁强制过测试命令；全部成功后原子推进 `cursor.json`，中断或报错保持原游标不变。
- **可证伪验收标准**：
  - `go test -race ./internal/findings -run TestTriage` 通过：构造包含“3 条重复指向同一未修 Bug + 1 条已被新 commit 修掉的旧记录 + 1 条 `agent_invariant` 记录”的测试集，验证旧记录被标为 `resolved_upstream`、重复记录聚为 1 簇（`count=3`）、全局条目写入 `_global_invariants.jsonl`、失败中断时 `cursor.json` 不推进、成功后游标精确指向文件末尾。

### Task 5：CLI 子命令、HTTP REST 接口与 Web 工作台项目问题池抽屉
- **涉及文件**：`cmd/deepai-app/findings_cmd.go`、`cmd/deepai-app/serve.go`、`cmd/deepai-app/runtime.go`、`internal/bot/findings_bridge.go`、`internal/bot/protocol.go`、`internal/bot/server.go`、`internal/bot/web/index.html`、`internal/bot/web/app.js`、`internal/bot/web/styles.css` 及对应 HTTP 集成单测
- **实施要点**：
  1. 接入 `deepai-app serve` 生命周期（启动挂载 `findings.Service`，关闭时在 `mgr.Close` 之后调用 `findingsSvc.Close` 排空落盘，`--ephemeral` 模式自动跳过）；
  2. 实现 `deepai-app findings status|list|add|triage` CLI 命令与 `/v1/findings/*` HTTP 接口（严格遵守只读/写 RBAC 与工作区边界校验）；
  3. Web 工作台左栏工作区项展示待处理计数徽章、消息气泡增加「📌 记入问题池」按钮、支持打开项目 Findings 抽屉查看未处理流水与集中治理报告。
- **可证伪验收标准**：
  - `go vet ./... && go test -race ./...` 全仓通过；新增 `findings_http_test.go` 验证只读 Token 访问 `GET /v1/findings` 返回 `200`、调用 `POST /v1/findings` 与 `POST /v1/findings/triage` 返回 `403 forbidden`、跨工作区过滤精确无串桶。
