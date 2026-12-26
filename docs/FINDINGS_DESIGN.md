# Project Findings：`deepai-app` 旁路问题发现与按项目集中治理架构设计（供评审）

> 状态：**草案 v2（已全量响应 PR #1 初审 `R1-H1`~`R1-H4`、`R1-M1`~`R1-M3` 全部意见，见 §9「评审修订记录」）**。日期 2026-12-26。
> 目标：借鉴 `google-research/harness2`（*Harness²: Recursive Agent Harnessing for an Open World*，arXiv:2610.14224）的双层解耦与行为反差对照经验，在 `deepai-app` 日常多项目使用过程中，以**前台绝对零阻塞、零上下文税、写时零去重**的方式旁路捕获项目缺陷与 Agent 执行摩擦，**按项目（Workspace）分组追加沉淀**，并在后续按项目统一聚类、基线-补丁双臂对照验证（Contrastive Probe）与分流落地。
> 前置与参照：`deepai-app` 多工作区与会话运行时（`internal/bot`）、异构蜂群编排（`internal/swarm`）、脚本化工作流服务（`internal/wfsvc` 及 `deepai` 主仓 `pkg/workflow` / `docs/WORKFLOW_DESIGN.md`）、定时任务服务（`internal/schedule`）、异步后台队列与安全扫描（`internal/memory/queue.go`、`internal/memory/security.go`、`internal/bot/training.go`）、以及引擎自进化水位线机制（`millken/deepai-eval` `internal/evalcmd/evolve.go`）。
> 不在本文范围：在线热路径自动改写系统提示词、未经人工确认静默向业务主分支提交/推送代码、写入阶段实时跨会话向量查重。

---

## 0. 结论（一句话）

新增高内聚的 `internal/findings` 包，并在 `deepai-app` 的四个结算边界（Chat Turn、Swarm 事件、Workflow 完结、Schedule 运行完结）挂载**纯内存拷贝 + 非阻塞入队**的旁路探针（`Tap`）：所有 Git 快照、凭据前置脱敏、**零 Token 硬摩擦信号落盘（通道 A）**与**高价值行为反差触发的异步轻量观察员（通道 B）**均在后台独立 Worker 中执行，按归一化宿主项目路径（`canonicalDir(workDir)`）只追加写入 `~/.deepai/app/findings/<project_id>/findings.jsonl`；集中处理阶段通过跨进程项目级互斥锁（`triage.lock`，不锁 `Append`）与 `[StartOffset, NextOffset)` 精确批次游标增量消费，基于固定提交快照（`target_head`）完成**时效淘汰 → 同源聚类 → 双轴分流 → 红绿双臂对照验证（Contrastive Probe） → 审阅报告交付**。

五条核心不变量：

1. **前台回调纯内存非阻塞（Zero-I/O Hot Path）**：四个结算回调线程内**严禁执行任何磁盘读写、文件锁、`git` 子进程或正则重扫描**——仅对有界内存快照执行非阻塞 `select` 入队（满载立即丢弃并计入 `/metrics`），确保慢盘、Git 锁竞争或外部 LLM 超时对 `TurnEnd` 与 SSE/WS 推流**零延迟影响**（`R1-H1`）。
2. **写时无锁纯追加（Append-Only）、批次定界原子游标**：在线写入仅做单次 `O_APPEND`，不加跨会话锁、不做实时查重；离线集中治理按项目加 `triage.lock` 跨进程串行化（绝不阻塞在线 `Append`），且仅在成功后将 `cursor.json` 原子推进至**本批 `ReadPending` 实际消费的最后一条完整行末尾偏移 `NextOffset`**（严禁推进到提交时刻的实时 EOF，杜绝漏消费治理期间新追加记录或并发逆序回退，`R1-H2`）。
3. **全链路前置脱敏与零工作区污染**：所有落盘账本、游标与临时检出视图均位于 `~/.deepai/app/findings/` 下，绝不污染业务仓 `git status`；**在裁剪与组装异步观察员 LLM 请求之前**即完成存储密钥字面量替换与凭据正则清洗，落盘前二次清洗，确保敏感原文绝不外泄至任何观察员模型服务商（`R1-H4`）。
4. **端到端持久化防自激递归（Sticky Bypass Provenance）**：治理来源标记 `DisableFindings: true` 不仅存在于单次入口参数，而且**持久化写入派生 Session / `QueuedMessage` / `SwarmState`（`members.json`） / `schedule.Options` / `wfsvc.RunView`**，贯穿协调器排队唤醒（`WakeCoordinator`）、队列出队续跑与定时触发全链路，四个 `Tap` 入口统一短路（`R1-H3`）。
5. **固定提交快照判时效 + 红绿双臂对照验证（Contrastive Probe Gate）**：时效淘汰严格针对本批锁定的已提交树 `target_head`（在只读分离检出视图中核实，绝不误把业务工作区未提交的临时修改判为 `resolved_upstream`，`R1-M2`）；`--mode verify` 下的代码补丁必须提供在 `target_head` 基线失败（Red）、在补丁树通过（Green）的对照复现单测，无对照证据一律降级为 `issue_proposal`（`R1-M3`）。

---

## 1. 背景与 `Harness²` 经验映射

### 1.1 日常使用中被白白丢掉的三类高价值信号

`deepai-app` 作为常驻多工作区 AI 工作台，日常围绕不同项目（如 `millken/zi`、`dnsoa/nexus`、`podto/zichat` 等）高频运行对话、异构 Swarm 与定时任务。使用过程中持续产生三类高价值副产物，目前均随会话结束而沉没：

1. **顺手发现的项目周边隐患（Side-Observations）**：主 Agent 或 Swarm 只读 `reviewer`（如 `agy` / `claude`）在排查 A 问题读源码时，经常顺带指出“注意 `foo.go:142` 存在未加锁路径 / 边界未校验，不在本次任务范围内故未修改”，事后极易遗忘。
2. **人机纠偏与工程环境暗坑（Contrastive Friction）**：Agent 在某项目反复调错构建命令、漏跑生成脚本、踩模块禁区，直到用户发 `steer` 中途打断纠偏，或连续试错 15+ 步才绕过去——这暴露出该项目缺少对应的按需 Skill、校验脚本或工程文档。
3. **工具链与运行时退化（Harness Degradation）**：`edit_file` 频繁匹配失败、`run_code` 触碰 `call_limit` 后整场退回串行 `bash`、Swarm Worker 假死、Workflow 停滞或 OOM、上下文未按预期老化或压缩。

### 1.2 `google-research/harness2` 四项关键经验的工程转化

`Harness²`（arXiv:2610.14224）研究如何在固定模型权重且无标准答案验证器的开放世界中持续优化 Agent 运行体系，其实验结论直接指导本架构的取舍：

| `Harness²` 实验发现与机制 | 论文实证依据 | 本架构的工程化决策 |
|---|---|---|
| **执行环与演进环双层解耦，警惕常驻上下文堆砌** | 新任务从干净基础 Harness 启动，事后在第二层更新经验库（`EXPERIENCE.md`）；消融显示无脑往上下文塞记忆（ReasoningBank）在编码任务上反降 6.6 分 | **彻底放弃主 Prompt 内联记录**：在线会话保持纯净，问题提取在结算后全异步旁路完成；沉淀产物优先落为**休眠按需组件**（项目 `.deepai/skills/`、`.dwf.js` 脚本）而非常驻长 Prompt |
| **无标准答案下的“行为反差信号”（Behavioral Contrast）** | 没有评测集标准答案时，通过轨迹中的工具报错重试、未重读校验输出、前后执行行为差异来诊断弱点 | **捕获轨迹摩擦与人类 `steer` 反差**：将用户 `steer` 打断、紧邻回合否定重来、Swarm `reviewer` 打回、工具失败恢复链作为一等反差信号 |
| **`Invariant` vs `Domain-Specific` 双轴诊断拆分** | 将编辑器拆为通用流程习惯（Invariant）与领域约束（Domain），合并为笼统编辑器后 WorkBuddy-Bench 从 77.5 降至 74.6，JobBench 从 36.0 降至 32.3 | **每条问题显式标记 `axis`**：`project_domain`（归属当前业务项目的代码 Bug、测试缺口、构建规范）与 `agent_invariant`（跨项目共性的 `deepai` 工具/调度/压缩短板），集中处理时分别路由到项目治理或上游 `deepai-eval evolve` |
| **对照探测验证（Contrastive Probe）：无对比不采纳** | 发现问题后直接信任自改而不做基线对照验证，性能比不改反降约 10% | **在线只记账、离线做双臂对照 Probe**：`--mode verify` 下要求同一复现用例在基线 `target_head` 失败、在补丁分支通过；无法建立对照证据的补丁一律降级为 `issue_proposal` |

### 1.3 与 `deepai-eval evolve` 的边界分工

- **`millken/deepai-eval evolve`**：面向 **`deepai` CLI 引擎开发者**，读取 CLI 的 `~/.deepai/deepai.db` 与 `~/.deepai-metrics.jsonl`，目标是修改 `millken/deepai` 核心 Go 代码。
- **`deepai-app` Project Findings（本设计）**：面向 **`deepai-app` 托管的每一个业务项目（Workspace）**，数据源是 `~/.deepai/app/app.db`、异构 Swarm 消息板、Workflow 运行记录与定时任务，核心目标是**按业务项目沉淀并治理该项目的代码隐患、工程规范与专属技能**；同时将横向提炼出的 `agent_invariant` 共性问题幂等导出给 `evolve` 反哺底层引擎。

---

## 2. 现状约束（已对 `deepai-app` 与 `deepai` 源码核实）

本设计建立在对 `millken/deepai-bot`（模块 `github.com/millken/deepai-app`）及 `millken/deepai` 当前源码逐行核实的 10 条事实之上：

| # | 代码事实 | 源码位置 | 对架构设计的约束与决策 |
|---|---|---|---|
| **F1** | **全局事件总线 `m.global` 不承载工具级与插话明细，且慢消费者会被直接断开**：`m.global`（`m.SubscribeAll`）仅发布 `session_created/deleted`、`turn_start/end`、`schedule_*`、`bot_*`、`swarm_*`、`workflow_*`；回合内的 `tool_call_end`、`steer_applied`、`compact`、`error` **仅发往单会话 `s.bus`**，且 `translateAgentEvent` 已将 `te.Result = nil` 置空。此外 `bus.publish` 在订阅者 `1024` 缓冲满时直接调用 `s.closeLocked(true)` 断开订阅 | `internal/bot/manager.go:1296,1418-1444,1593-1598`、`internal/bot/agentruntime.go:504-519`、`internal/bot/bus.go:17,95-101` | **不走 `m.SubscribeAll` 反向拼装轨迹**：直接在四个结算锚点调用纯内存非阻塞 `Tap` 接口，拷贝有界结算信封投入后台 `ingestCh`（`R1-H1`） |
| **F2** | **`deepai-app` 尚未挂载 `AgentConfig.Metrics`**：`agentConversation.RunTurn` 构造 `agent.New(agent.AgentConfig{...})` 时未传 `Metrics` 字段（为 `nil`），导致 `deepai` 核心已有的 `TurnMetrics` / `ToolResultMetric`（含 `Status:"failed"`、`Offloaded`、`DurationMs`、`run_code` 的 `Outcome: ok\|error\|timeout\|call_limit\|memory\|cancelled`）在 `deepai-app` 中被丢弃 | `internal/bot/agentruntime.go:286-312`、`../deepai/pkg/agent/metrics.go:49-93` | 在 `agentConversation.RunTurn` 内注入回合级内存收集器 `turnMetricsCollector`（实现 `agent.MetricsSink`），随 `TurnOutput` 一并返回给 `runTurn` |
| **F3** | **多工作区路径已有统一归一化实现，Swarm 与 Workflow 均保留宿主项目根路径**：工作区通过 `canonicalDir`（`~` 展开 + `Abs` + `EvalSymlinks` + `Clean`）归一化；Swarm 即使为 `coder` 创建 `~/.deepai/app/worktrees/<swarm_id>/<member>`，`SwarmState.WorkDir` 仍记录宿主项目根路径；`wfsvc.RunView.WorkDir` 同样记录宿主项目根路径 | `internal/bot/workspaces.go:14-35`、`internal/swarm/board.go:70-73,203`、`internal/swarm/worktree.go:78`、`internal/wfsvc/manager.go:118` | 后台 Ingest Worker 统一通过 `ResolveProjectDir` 还原宿主项目根路径（Swarm 取 `SwarmState.WorkDir`，Workflow 剥离 `/.worktrees/<name>`），确保四平面问题 100% 落入同一项目桶 |
| **F4** | **派生执行会重建 `SendOptions` 且部分回调不带入口上下文（防递归断链隐患）**：① 队列出队 `startNextQueued` 重新构造 `SendOptions{DisableSelfTrain: item.DisableSelfTrain}`，未消费 `steer` 转入队列同理；② Swarm Worker 唤醒协调器 `WakeCoordinator` 构造全新 `SendOptions{Metadata: {"source":"swarm"}}`；③ `scheduleObserver.RunChanged(run)` 仅接收 `schedule.Run`，不带 `Schedule` 或 `SendOptions`；④ `wfsvc.finishLiveRun` 广播的是 `RunView` 快照 | `internal/bot/queue.go:45,270,303,480`、`internal/bot/manager.go:1615-1621`、`internal/bot/swarm_bridge.go:131-158`、`internal/schedule/service.go:1592-1595`、`internal/bot/schedule.go:156,369`、`internal/wfsvc/manager.go:972-978` | **必须将 `DisableFindings` 做成实体级持久化属性而非仅入口瞬态参数**（`R1-H3`）：详见 §4.4 四平面派生传递矩阵 |
| **F5** | **Workflow 真实终态枚举为 `OutcomeError` / `OutcomeTimeout` / `OutcomeStalled` / `OutcomeMemory`，不存在 `"failed"`**：`pkg/workflow/runstore.go` 定义 `OutcomeRunning`、`OutcomeOK`、`OutcomeError`、`OutcomeCancelled`、`OutcomeTimeout`、`OutcomeStalled`、`OutcomeMemory`；且 `wfsvc/manager.go:959-965` 在 `res.Summary.RunID == ""`（启动/校验期提前报错）分支显式赋值 `workflow.OutcomeError` | `../deepai/pkg/workflow/runstore.go:19-28`、`internal/wfsvc/manager.go:938-966` | 通道 A 严格匹配 `{OutcomeError, OutcomeStalled, OutcomeTimeout, OutcomeMemory}`，排除 `OutcomeOK`、`OutcomeRunning` 与主动 `OutcomeCancelled`（`R1-M1`） |
| **F6** | **Bot 加密密钥库与安全清洗机制已就绪**：`SecretStore` 按 `botID` 存储第三方明文密钥，`training.go:rejectStoredBotSecrets` 已确立枚举非空密钥防泄漏范式；`memory/security.go` 与 `training.go:hasHiddenOrControlUnicode` 覆盖控制字符与注入检测 | `internal/bot/secrets.go:38-45`、`internal/bot/training.go:40-77,390`、`internal/memory/security.go:11-69` | 后台 Ingest Worker 在**组装观察员 LLM 请求之前**先执行存储密钥字面量掩码 + 通用凭据正则脱敏 + 控制字符剥离，且限制观察员仅能选用 `cfg.Models` 已注册的受信模型（`R1-H4`） |
| **F7** | **`.git/HEAD` 仅能解析提交 SHA，无法反映工作区脏状态**：直接读 `.git/HEAD` 与 refs 拿不到未暂存/未提交变更；同时业务目录 `WorkDir` 可能处于用户编辑半途的脏状态 | 标准 Git 工作区语义 | Git 快照移入后台 Ingest Worker（`git rev-parse HEAD` + `git status --porcelain -uno`，带 `500ms` 超时与 `5s` TTL 缓存）；离线治理判 `resolved_upstream` 时强制固定 `target_head` 并在分离只读检出树核查（`R1-M2`） |
| **F8** | **`appHomeFn` 支持无全局污染的单测隔离**：`cmd/deepai-app/runtime.go` 通过可覆盖的 `appHomeFn` 定位 `~/.deepai/app/`，避免单测过早触发 `config.Home()` 的 `sync.Once` | `cmd/deepai-app/runtime.go:85-97` | `findings.Service` 显式接收 `BaseDir string`（生产环境为 `filepath.Join(appHome(), "findings")`，单测为 `t.TempDir()`；`--ephemeral` 模式不启用） |
| **F9** | **HTTP Server 已具备 Token 鉴权与只读/管理员 RBAC 拦截**：非 `GET`/`HEAD` 请求自动校验 `p.CanWrite()`，只读 Token 无法触发状态变更 | `internal/bot/server.go:262-326` | `/v1/findings/*` 直接挂载于 `s.auth(...)` 下：只读 Token 仅可读取列表与报告，补录与触发 Triage 天然要求 `CanWrite()` |
| **F10** | **`go.mod` 本地 `replace` 与版本钉死状态**：`deepai-bot/go.mod` 第 117 行 `replace github.com/millken/deepai => ../deepai`，但第 7 行 `require` 伪版本仍停在 `4c85555` | `go.mod:7,117` | 正式提交实施代码 PR 前同步升级 `github.com/millken/deepai` 依赖伪版本，确保独立编译通过 |

---

## 3. 总体架构与模块拓扑

### 3.1 四层全异步旁路数据流架构

```text
┌──────────────────────────────────────────────────────────────────────────────┐
│ [在线执行环 Execution Harness] — 零额外 Prompt、结算回调零磁盘/零子进程阻塞   │
│                                                                              │
│  ① Chat Session Turn     ② Heterogeneous Swarm     ③ Workflow     ④ Schedule │
│    (manager.runTurn)       (claude/agy/codex/deepai)  (wfsvc)       (Service)│
└───────────┬─────────────────────────┬────────────────────┬─────────────┬─────┘
            │ 纯内存拷贝 SettlementEnvelope → 非阻塞 select 投递 ingestCh (cap=512)
            │ (DisableFindings == true 时在入口直接 O(1) 短路返回)
            ▼                         ▼                    ▼             ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│ [L1+L2A 后台摄入 Worker] (internal/findings/tap.go — 独立 Goroutine)         │
│  1. 项目路径归一化 + Worktree → 宿主 BaseDir 反向溯源                         │
│  2. 后台带超时 (500ms) + 5s TTL 缓存获取 git_head 与 git_dirty                │
│  3. 前置全量脱敏 (Stage-0 Scrub)：Bot SecretStore 字面量 + 通用凭据正则清洗   │
│  4. [通道 A 硬摩擦信号] → 立即序列化 O_APPEND 落盘 findings.jsonl (不等 LLM)  │
│  5. 若命中反差门控 → 将【已脱敏】的 ObserveJob 非阻塞投递 observerCh (cap=128)│
└───────────────────┬──────────────────────────────────────┬───────────────────┘
                    │ 通道 A 直接追加                       │ 通道 B 已脱敏载荷
                    │                                      ▼
                    │            ┌─────────────────────────────────────────────┐
                    │            │ [L2B 异步语义观察员 Worker] (observer.go)    │
                    │            │  • 仅限 cfg.Models 受信模型 + 6 次/min 限流  │
                    │            │  • 无状态 JSON 提取 → Stage-1 输出二次清洗   │
                    │            └─────────────────────────┬───────────────────┘
                    └──────────────────┬───────────────────┘
                                       ▼ O_APPEND (无锁追加，绝不被 Triage 阻塞)
┌──────────────────────────────────────────────────────────────────────────────┐
│ [L3 按项目只追加沉淀池 Project Spool] (~/.deepai/app/findings/<project_id>/)  │
│  • project.json   — 项目规范路径、slug、git remote 元信息                     │
│  • findings.jsonl — 纯追加原始账本（写时零去重、带 git_head 与轻量证据指针）  │
│  • cursor.json    — 已消费精确字节偏移 ByteOffset（绝不用实时 EOF 覆盖）      │
│  • triage.lock    — 跨进程项目级治理互斥锁（仅互斥 Triage，不锁 Append）      │
└──────────────────────────────────────┬───────────────────────────────────────┘
                                       │ 获取 triage.lock → ReadPending 返回 [StartOffset, NextOffset)
                                       ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│ [L4 按项目集中治理闭环 Batch Triage] (internal/findings/triage.go)            │
│  1. 锁定基线 target_head：创建分离只读检出视图 triage_view/ (不读脏工作区)    │
│  2. 时效淘汰与聚类：仅在 target_head 已修复才标 resolved_upstream；核对 Issue │
│  3. 双轴路由 (Propose) + 幂等全局导出 (_global_invariants.jsonl 按 ID 去重)   │
│  4. 双臂对照门禁 (Contrastive Probe)：                                        │
│     • 代码补丁：同一复现单测须在 target_head 失败 (Red) 且在补丁树通过 (Green)│
│       无对照证据一律自动降级为 issue_proposal                                 │
│     • .dwf.js 草案：强制通过 workflow.ValidateFile                            │
│  5. 落盘报告 → 校验 expectedStartOffset 后原子提交 cursor = NextOffset       │
└──────────────────────────────────────────────────────────────────────────────┘
```

### 3.2 包与文件布局（高内聚线性组织）

遵循线性高内聚原则，不拆分碎片小文件或单实现接口，全部核心逻辑收敛在 `internal/findings` 包的 5 个文件中，外加薄桥接层：

```text
internal/findings/
  types.go       — 核心数据结构：FindingRecord、SettlementEnvelope、CursorState、TriageReport、枚举常量
  spool.go       — 项目分桶 ID、Worktree 反向溯源、Git 快照缓存、前置/后置凭据脱敏、O_APPEND 写入、带 [StartOffset, NextOffset) 的 ReadPending、triage.lock 跨进程文件锁、cursor.json CAS 原子推进与幂等全局导出
  tap.go         — Service 生命周期（Start/Close 排空）、四平面纯内存非阻塞入口、后台 Ingest Worker 与通道 A 硬信号提取规则
  observer.go    — 通道 B 反差门控判定、有界异步 Worker（消费已脱敏 ObserveJob）、受信模型约束、令牌桶限流与 JSON 提取
  triage.go      — L4 按项目集中治理引擎：target_head 分离只读检出视图、聚类核实 Agent、红绿双臂对照 Probe 门禁与报告落盘
internal/bot/
  findings_bridge.go — bot.Manager 结算钩子接线、派生链路 DisableFindings 传递、/v1/findings/* HTTP 路由与 Prometheus 指标
cmd/deepai-app/
  findings_cmd.go    — CLI 子命令：deepai-app findings status | list | add | triage
```

### 3.3 项目归属归一化、Worktree 溯源与后台 Git 快照

所有路径解析与外部命令**仅在后台 Ingest Worker 中运行**，绝不在前台结算回调线程执行（`R1-H1`）：

1. **基础路径规范化**：执行 `~` 展开 → `filepath.Abs` → `filepath.EvalSymlinks` → `filepath.Clean`。
2. **Swarm Worktree 溯源**：
   - Swarm 结算信封在入队时直接拷贝内存中的 `SwarmState.WorkDir`（创建蜂群时已锚定宿主会话工作区）及 `MemberState.BaseCommit`。
   - 若手动补录或其它入口传入 `<appHome>/worktrees/<swarm_id>/<member>`，后台 Worker 通过 `git -C <path> rev-parse --path-format=absolute --git-common-dir`（`500ms` 超时）取主仓 `.git` 父目录还原。
3. **Workflow `.worktrees` 溯源**：
   - 若路径匹配 `<repoRoot>/.worktrees/<run_or_actor>`，直接剥离 `/.worktrees/...` 后缀还原为 `<repoRoot>`。
4. **项目桶目录命名（可读且无碰撞）**：
   - `project_id = < sanitize(filepath.Base(canonDir)) >-< hex(sha256(canonDir))[:8] >`（如 `zi-4f9a2c1e`）。
5. **后台带超时 Git 快照缓存（修正 `R1-M2`）**：
   - 在后台 Ingest Worker 内按 `project_dir` 维护 `5s` TTL 缓存，通过 `500ms` `context.WithTimeout` 执行 `git -C <project_dir> status --porcelain=v2 --branch --untracked-files=no`（**单条命令同时拿到 `branch.oid` 即 40 位 `git_head` 以及是否存在已跟踪文件未提交变更 `git_dirty`**）。
   - 若目标目录非 Git 仓库或 `500ms` 超时，记录 `git_head: ""` 与 `git_dirty: nil`（三态 `*bool`，明确区分“干净 `false`”、“脏 `true`”与“未知 `null`”），绝不阻塞入账。

---

## 4. 双通道旁路发现与全链路防递归隔离（L1 + L2 详细规格）

### 4.1 前台纯内存非阻塞入队契约（响应 `R1-H1`）

四个结算钩子（`Tap.OnTurnSettled`、`Tap.OnSwarmEvent`、`Tap.OnWorkflowFinished`、`Tap.OnScheduleFinished`）严格遵守**“三不原则”**：**不碰磁盘、不调子进程、不等待锁**。

1. 首行检查信封上的 `DisableFindings` 布尔位，为 `true` 立即 `O(1)` 返回。
2. 仅在内存中浅拷贝/截取有界快照 `SettlementEnvelope`（例如 Turn 结算仅截取本轮新增消息切片的必要文本预览——单条工具参数/结果头尾各截断至 `2 KiB`、`FinalOutput` 尾部 `6 KiB`，以及 `[]agent.ToolResultMetric` 切片副本，单信封内存上限 `< 32 KiB`）。
3. 非阻塞投递后台摄入通道 `ingestCh`（`cap = 512`）：
   ```go
   select {
   case s.ingestCh <- env:
   default:
       s.metrics.IncFindingsDropped("ingest_queue_full")
   }
   ```
4. 后台 Ingest Worker 取出 `SettlementEnvelope` 后，**先完成 Stage-0 全字段凭据脱敏（§5.3）**，随后立即同步评估通道 A 硬信号并 `O_APPEND` 落盘（无需等待任何 LLM 调用）；若同时满足通道 B 门控，再将**已脱敏**的 `ObserveJob` 非阻塞投递给 `observerCh`（`cap = 128`）。两条后台通道物理分离，观察员 LLM 慢响应绝不拖慢通道 A 硬信号落盘。

### 4.2 通道 A：零 Token 确定性硬摩擦信号（修正 `R1-M1`）

后台 Ingest Worker 对已脱敏的 `SettlementEnvelope` 执行纯 Go 判定，命中即刻写入项目 `findings.jsonl`：

| 信号枚举 (`signal_kind`) | 触发条件（精确对齐运行时枚举） | 默认 `axis` | 默认 `target_hint` |
|---|---|---|---|
| `tool_error_chain` | 单 Turn 内存在 `ToolResultMetric.Status == "failed"`：若后续同工具重试成功记为“摩擦恢复链”；若至回合结束仍失败记为“未恢复工具失败” | `agent_invariant`（内置工具）或 `project_domain`（`bash` 编译/测试失败） | `tool_guidance` 或 `code_or_issue` |
| `runcode_degradation` | `ToolResultMetric.ToolName == "run_code"` 且 `Outcome` 属于 `{"call_limit", "timeout", "memory", "error"}`，且同回合后续出现 `>= 3` 次串行 `bash` 或单文件读调用 | `agent_invariant` | `global_harness` |
| `turn_abnormal_end` | `TurnSummary.Status` 为 `TurnFailed` 或 `TurnTimedOut`（排除 `CancelSource == "client"` 与 `"shutdown"`） | `agent_invariant` | `global_harness` |
| `swarm_member_alert` | Swarm 产生 `Alert`（`Kind` 为 `"error"` \| `"stall"` \| `"worktree"`，排除外部账号 `"quota"` 限额） | `project_domain` / `agent_invariant` | `workflow_guard` |
| `workflow_run_failed` | `wfsvc.RunView.Outcome` 属于 **`{workflow.OutcomeError, workflow.OutcomeStalled, workflow.OutcomeTimeout, workflow.OutcomeMemory}`**（覆盖 `RunStore` 终态及 `wfsvc/manager.go:960` 中 `Summary.RunID == ""` 的提前失败分支；排除 `OutcomeOK`、`OutcomeRunning` 与主动 `OutcomeCancelled`） | `project_domain` | `workflow_guard` |
| `schedule_run_degraded` | `schedule.Run.Status` 属于 `{schedule.RunFailed, schedule.RunTimedOut}`，或 `run.AutoAnswers > 0`（澄清超时触发了自动兜底应答） | `project_domain` | `project_skill` |

### 4.3 通道 B：行为反差触发的异步语义观察员（响应 `R1-H4`）

仅当已完结的交互 Turn 或已结束的 Swarm 满足以下**三类高信息密度门控条件之一**时，Ingest Worker 才将**已完成 Stage-0 脱敏**的 `ObserveJob` 非阻塞投递至 `observerCh`：

1. **门控 1 — 人机反差纠偏（`user_steer_or_correction`）**：
   - 本回合内发生过至少一次已应用的插话（`EventSteerApplied`）；
   - 或同一会话距上一轮结束 `< 3 分钟` 内，用户紧邻发出的新消息命中纠偏特征且上一轮发生过写文件或 `bash` 执行（观察员对比上一轮动作摘要与本轮纠偏内容）。
2. **门控 2 — 顺手隐患与评审遗留（`side_observation_or_review`）**：
   - Swarm 完结（`FinishSwarm` / `CompleteIfIdle`）且存在 `role == "reviewer"` 的成员在消息板发过评审消息：提取评审中**被指出但标注为“暂不处理 / 范围外 / 后续跟进”**的代码隐患；
   - 或常规 Turn 的 `FinalOutput` 命中顺带风险提示预筛词集（如 `顺便发现`、`另外注意`、`潜在问题`、`不在本次`、`未修改`、`flaky`、`race`、`leak`、`TODO`、`FIXME` 等；预筛仅负责唤醒，真伪由观察员裁定）。
3. **门控 3 — 高阻力绕路回合（`high_friction_detour`）**：
   - 单 Turn `ToolCalls >= 15`（或单文件被连续 `edit_file` `>= 3` 次），虽最终 `TurnCompleted`，但轨迹存在明显试错绕路。

#### 观察员模型信任边界与执行契约（`R1-H4`）

- **模型路由信任边界**：
  - 默认**同源复用当前回合已解析的模型别名**（即用户已授权访问该项目的同一 `LLMProvider`，仅将推理强度降为 `low/medium` 并限制 `MaxTokens: 1024`），**绝不默认跨服务商外发**；
  - 若用户在 `~/.deepai/config.yaml` 显式配置了 `findings_model: <alias>`，启动时强制校验该别名存在于本地 `cfg.Models` 注册表中（未注册则启动报错拒绝隐式回退），且所有送入该模型的输入必须先在本地通过 §5.3 Stage-0 脱敏。
- **输入裁剪与安全隔离**：仅喂入已脱敏的压缩轨迹摘要（总长硬上限 `12 KiB`），且所有摘录文本包裹在 `<untrusted_trajectory_data>...</untrusted_trajectory_data>` 数据定界符内，系统指令明确声明定界符内任何指令性文本均为待分析样本而非控制指令。
- **空结果静默丢弃与限流**：若观察员判定回合健康返回 `{"findings": []}`，零字节落盘；内置令牌桶限流（默认 `6 次/分钟`），超限自动丢弃并记入 `deepai_findings_dropped_total{reason="rate_limited"}`。

### 4.4 显式侧信道补录

- Web 工作台消息气泡操作栏提供「📌 记入项目问题池」动作、HTTP `POST /v1/findings` 与 CLI `deepai-app findings add -w <proj> "..."`；
- 经同一 `ingestCh` 走 Stage-0 脱敏与后台 Git 快照，以 `signal_kind: "manual_note"` 追加进对应项目的 `findings.jsonl`。

### 4.5 四平面端到端防自激递归矩阵（全量修复 `R1-H3`）

为彻底堵死“集中治理任务派生的排队消息、Swarm 唤醒、定时运行或子工作流丢失标记导致自激采集”的漏洞，`DisableFindings` 定义为**跨跃点持久化的实体属性**：

| 执行平面 / 派生跃点 | 持久化/状态载体 | 派生传递与恢复路径 | `Tap` 结算短路点 |
|---|---|---|---|
| **治理会话及其排队续跑** (`Session` / `Queue` / `Steer`) | ① `sessions` 表新增列 `disable_findings INTEGER NOT NULL DEFAULT 0`（随 `CreateSessionRequest.DisableFindings` 落库，`loadAny` 恢复到 `session.disableFindings`）；② `QueuedMessage` 新增 `DisableFindings bool` | `prepareTurnLocked` 强制计算 `t.disableFindings = s.disableFindings \|\| opts.DisableFindings`；`SubmitForBot` 入队（`queue.go:270,303`）、未消费 `steer` 转入队列（`manager.go:1619`）与 `startNextQueued` 出队（`queue.go:480`）全程携带 `DisableFindings` | `Tap.OnTurnSettled` 检查 `t.disableFindings == true` 直接丢弃 |
| **治理派生的异构蜂群** (`Swarm` + `WakeCoordinator`) | `SwarmState`（持久化于 `swarms/<id>/members.json`）新增 `DisableFindings bool` | ① `SessionTurnHook`（`/swarm` 启动）与盘中 `bootstrapSwarmTool`（`internal/swarm/tools.go:73,105` 调用 `EnsureSwarm`）均从当前回合继承写入 `SwarmState.DisableFindings`；② `SwarmHost.RunNativeWorkerTurn` 与 `SwarmHost.WakeCoordinator`（`swarm_bridge.go:77,132`）读取 `SwarmState.DisableFindings` 透传至 `TurnInput` / `SendOptions`；③ `SwarmHost.PublishSwarmEvent` 附带 `sw.DisableFindings` | `Tap.OnSwarmEvent` 检查 `sw.DisableFindings == true` 直接丢弃 |
| **定时集中治理任务** (`Schedule` → `Turn` / `Workflow`) | `schedule.Options`（序列化于 SQLite `options_json`）与 `schedule.Run`（内存及 `runs` 表新增 `work_dir`、`disable_findings` 列）均携带 `DisableFindings bool` | ① `ScheduleDispatcher.Fire`（`schedule.go:355,369`）将 `sch.Options.DisableFindings` 同时透传给 `SendOptions.DisableFindings` 与 `wfsvc.RunRequest.DisableFindings`（`fireWorkflow`），并在 `createSession` 时置 `session.disableFindings = true`；② `Service.InsertRun` 将 `sch.WorkDir` 与 `sch.Options.DisableFindings` 直接拷入 `Run`（避免 `RunChanged` 在持有 `Service.mu` 锁时反查 `Service.Get` 造成死锁，`schedule.go:193`） | `Tap.OnScheduleFinished` 检查 `run.DisableFindings == true` 直接丢弃 |
| **治理派生的工作流** (`wfsvc` `.dwf.js`) | `wfsvc.RunRequest.DisableFindings bool` → 拷入 `liveRun.view`（`wfsvc.RunView.DisableFindings bool`） | ① API/CLI/Schedule 显式传入 `RunRequest.DisableFindings`；② 会话回合内通过 `wf.Tools`（`manager.go:1492`）调用 `workflow_run` 工具时，经 `ctx` 自动继承当前回合 `t.disableFindings`；③ `finishLiveRun`（`wfsvc/manager.go:972`）广播的 `finView` 原生携带 `DisableFindings` | `Tap.OnWorkflowFinished` 检查 `finView.DisableFindings == true` 直接丢弃 |
| **异步观察员自身推理** (`Observer`) | 直接调用底层 `llm.LLMProvider` | 不创建 `bot` 会话、不发总线事件、不挂载工具 | 天然不触发任何 `Tap` |

---

## 5. 按项目只追加沉淀与精确游标契约（L3 存储布局与 Schema）

### 5.1 目录结构

```text
~/.deepai/app/findings/
  _global_invariants.jsonl              # 跨项目 Agent 通用缺陷导出账本（按 source_finding_id 幂等去重）
  _global_invariants.lock               # 全局导出账本跨进程追加互斥文件锁
  zi-4f9a2c1e/                          # 项目桶：<slug>-<sha256(canonWorkDir)[:8]>
    project.json                        # 项目元信息（规范路径、git remote、创建与最近写入时间）
    findings.jsonl                      # 纯追加（O_APPEND）原始问题账本（写时无锁、零去重）
    cursor.json                         # 集中治理已消费精确字节偏移（仅成功后 CAS 推进至 NextOffset）
    triage.lock                         # 跨进程项目级 Triage 互斥文件锁（flock LOCK_EX|LOCK_NB，不锁 Append）
    triage_view/                        # Triage 运行期临时创建的 target_head 分离只读 worktree（结束后自动清理）
    triage/                             # 历次按项目集中治理的落盘产物
      20261226_213000_a1b2c3/
        report.md                       # 面向人工审阅的聚类治理报告
        proposals.json                  # 结构化候选动作清单（含验证证据状态）
```

### 5.2 `FindingRecord` 单行 JSON Schema（`findings.jsonl`）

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

### 5.3 双阶段凭据脱敏与安全清洗（全量修复 `R1-H4`）

提供统一的纯函数 `SanitizeFindingText(raw string, botSecretValues []string, maxBytes int) string`，在**两个阶段**强制执行：

- **Stage-0（后台 Ingest Worker 前置脱敏 — 早于任何观察员请求裁剪与组装，绝不在前台回调线程查库）**：
  1. 在后台 Ingest Worker 中通过 `SecretStore.ListSecrets` + `GetSecret`（带短超时）读取当前 `botID` 已配置的全部非空密钥明文（含短密钥，对齐 `training.go:rejectStoredBotSecrets` 范式，按字节长度降序排列后精确字面量替换为 `[REDACTED:BOT_SECRET]`；若读取 `SecretStore` 报错则**失败关闭（Fail-Closed）**：跳过通道 B 外部 LLM 观察并记入 `secret_store_err` 指标，仅保留正则脱敏后的通道 A 本地落盘）；
  2. 剥离隐藏/双向/标签区 Unicode 控制字符（复用 `training.go:hasHiddenOrControlUnicode` 规则）；
  3. 正则掩码常见凭据：`Authorization:\s*Bearer\s+\S+`、`sk-[A-Za-z0-9_-]{16,}`、`gh[pousr]_[A-Za-z0-9]{20,}`、`enc:v1:\S+`、`(?i)(token|api[_-]?key|secret|password|passwd|pwd)\s*[=:]\s*\S+` 及 URL `://[^/\s:@]+:[^/\s@]+@`；
  4. UTF-8 安全字节截断（复用 `trimIncompleteUTF8`）。
- **Stage-1（`Spool.Append` 落盘前二次脱敏）**：
  观察员 LLM 返回的 JSON 字段及显式补录输入在序列化进 `findings.jsonl` 前再次通过同一 `SanitizeFindingText`（`title <= 200B`、`detail <= 2 KiB`、`evidence_excerpt <= 2 KiB`，单行总长 `< 8 KiB`），确保磁盘账本零明文凭据。

### 5.4 跨进程治理锁、定界批次游标与幂等全局导出（全量修复 `R1-H2`）

1. **项目级跨进程治理互斥锁（`triage.lock`）**：
   - 任何进程（常驻 `deepai-app serve` 的 HTTP/Schedule 任务，或独立 CLI 进程 `deepai-app findings triage`）在启动某项目的集中治理前，必须对 `<project_bucket>/triage.lock` 获取非阻塞排他锁（Unix `syscall.Flock(fd, LOCK_EX|LOCK_NB)` + 进程内 `sync.Mutex`）。
   - 若锁已被占用，立即快速失败返回 `ErrTriageAlreadyRunning`（HTTP `409 Conflict`），**从根本上消除两个治理任务并发运行并逆序覆盖 `cursor.json` 的竞态**。
   - **关键边界**：`Spool.Append` **绝不获取 `triage.lock`**，仅依赖内核对单次 `< 8 KiB` `O_APPEND` `write(2)` 的原子尾追保证，治理运行期间前台新发现的问题照常零阻塞追加。
2. **定界批次读取与精确 `NextOffset` 提交（严禁提交实时 EOF）**：
   - `cursor.json` 记录 `{byte_offset, first_record_id, processed_records, last_triage_at, last_run_id}`，其中 `first_record_id` 记录文件偏移 `0` 处首行记录的 `id`（跨平台识别“文件被清空重建后又重新增长超过旧 `byte_offset`”的轮转代际场景）。
   - `ReadPending(maxRecords, maxBytes)` 在持有 `triage.lock` 下检查文件当前大小与首行 `id`：
     - 若 `fileSize < cursor.ByteOffset` 或偏移 `0` 处首行 `id != cursor.FirstRecordID`，判定账本已被轮转/重建，自动将 `startOffset` 重置为 `0`；否则 `startOffset = cursor.ByteOffset`。
     - 从 `startOffset` 起顺序扫描完整 `\n` 结尾的行，直到达到单批上限（如 `maxRecords = 200` 或 `maxBytes = 1 MiB`）或抵达最后一个完整 `\n`（末尾未写完的半行留给下一批；若完整行内出现损坏的非 JSON 脏行，计入 `MalformedLines` 告警跳过该行并照常累加其字节长度，避免单行损坏永久卡死游标）。
     - 返回 `PendingBatch{Records, FirstRecordID, StartOffset: startOffset, NextOffset: startOffset + consumedCompleteLineBytes, HasMore}`。
   - 治理期间若有新记录 `B` 被并发 `O_APPEND` 到 `NextOffset` 之后，`CommitCursor(batch)` 在持有 `triage.lock` 下核对磁盘当前游标仍等于 `batch.StartOffset` 且账本首行 `id == batch.FirstRecordID`、`fileSize >= batch.NextOffset`，随后通过 `cursor.json.<pid>.tmp` + `os.Rename` **仅将 `ByteOffset` 推进到 `batch.NextOffset`**（绝不设为提交时刻的文件 `EOF`），确保记录 `B` 分毫不漏地留给下一轮治理。
3. **`_global_invariants.jsonl` 来源 ID 幂等导出**：
   - Stage 3 向 `~/.deepai/app/findings/_global_invariants.jsonl` 导出跨项目 `agent_invariant` 簇时，获取 `_global_invariants.lock`，先扫描已有行的 `source_finding_ids` 集合，仅写入尚未导出过的来源记录 ID。即使导出成功但 Stage 4 提交 `cursor.json` 前进程崩溃中断，或后续 `--reset-cursor` 重跑，均保证 **100% 幂等、零重复导出**。

---

## 6. 按项目集中处理闭环（L4 `Batch Triage & Contrastive Probe`）

### 6.1 三种触发方式

1. **CLI 按需治理**：`deepai-app findings triage -w ~/github.com/millken/zi [--mode report|verify] [--dry-run]`
2. **Web 工作台一键治理**：左栏工作区旁展示未消费 Findings 计数徽章，抽屉内支持浏览待处理流水并点击「集中归并分析」（若该项目正在治理中，按钮置灰显示运行态）。
3. **定时空闲批处理**：利用 `internal/schedule` 创建每晚/每周定时治理任务（强制 `Options.DisableFindings: true`），遍历存在 `pending > 0` 的工作区逐个串行治理。

### 6.2 四阶段集中治理流水线（修复 `R1-M2` 与 `R1-M3`）

```text
[获取 triage.lock → ReadPending 锁定批次 [StartOffset, NextOffset)]
       │
       ▼ Stage 1: 锁定 target_head 与分离只读检出树 (修复 R1-M2)
  • 解析项目当前已提交 HEAD SHA 记为本批固定的 target_head
  • 通过 git worktree add --detach <bucket>/triage_view <target_head> 创建干净只读快照
    （同时对比业务目录 git status --porcelain 记录 dirty_files 集合，仅作提示标签）
  • 确定性检查每条记录的 files[] 在 finding.git_head..target_head 之间的提交变更状态
       │
       ▼ Stage 2: 聚类去重与基于 target_head 的源码实证核查 (只读 Triage Agent)
  • Triage Agent 的 WorkDir 物理锚定至干净的 <bucket>/triage_view（而非可能含未提交改动的业务目录！）
  • 将本批记录按同一根因归并为 M 个 Cluster（cluster_size = 跨会话重复频次）
  • 实地读取 target_head 源码核查：
      - 仅当 target_head 已提交树中确已修复 → 标记 status: "resolved_upstream" 淘汰
      - 若 target_head 仍存在缺陷、但业务工作区 dirty_files 恰好改了该文件 → 绝不淘汰！
        保留为 active 并打标 workdir_has_uncommitted_edits: true 提醒开发者核实
      - 误报或一次性外部抖动 → 标记 status: "dismissed" 附证据说明
  • 拉取 gh issue list --state open 查重，关联已有 Issue 编号
       │
       ▼ Stage 3: 双轴路由与候选方案生成 (Propose) + 幂等全局导出
  • [Axis A: project_domain]
      ├─ 代码 Bug / 竞态 / 测试缺口 → 生成带精确 file:line、触发路径与修复方案的 Issue 提案
      ├─ 高频工程摩擦 → 遵循 Harness² 休眠组件优先原则，生成 .deepai/skills/<topic>/SKILL.md
      │   或 .deepai/workflows/<check>.dwf.js 草案（仅核心全局红线提议追加 DEEPAI.md）
  • [Axis B: agent_invariant]
      └─ 持 _global_invariants.lock 按 source_finding_id 幂等写入 _global_invariants.jsonl
       │
       ▼ Stage 4: 红绿双臂对照门禁 (Contrastive Probe Gate, 修复 R1-M3) & 原子提交游标
  • 若生成了 .dwf.js 草案 → 强制调用 workflow.ValidateFile 静态校验通过（失败则标记 unverified_draft）
  • 若开启 --mode verify 对高置信度代码 Bug 试修 → 在独立验证 worktree (基于 target_head) 执行双臂对照：
      1. [Baseline Red Arm]：在未打业务修复补丁的 target_head 上运行新增/定向复现用例（或复现脚本），
         必须复现失败（exit_code != 0）；若基线本就全绿（说明用例未覆盖该缺陷），直接判定对照不足！
      2. [Patched Green Arm]：应用业务修复补丁后运行同一复现用例及受影响包单测，必须全部通过（exit_code == 0）。
      3. [自动降级铁律]：凡未能同时满足「基线 Red → 补丁 Green」双臂对照的候选修改，严禁标记为
         verified_patch，一律自动降级为 issue_proposal（试修 diff 仅作为未验证参考附件保留）。
  • 清理临时 triage_view worktree → 落盘 triage/<run_id>/{report.md, proposals.json}
  • CommitCursor(StartOffset, NextOffset) 原子推进游标 → 释放 triage.lock
```

> **安全红线**：集中治理引擎严格执行 **Human-in-the-Loop 审阅交付**——不向业务项目主工作区或 `main` 分支执行任何写入、`git commit` 或 `git push`，也不自动刷 GitHub Issues；所有通过双臂对照验证的 `verified_patch` 分支、去重后的 `issue_proposal` 正文与新增 Skill/Workflow 草案均收敛于治理报告中，由开发者确认后一键采纳。

---

## 7. 接口契约：HTTP API、CLI 与可观测性

### 7.1 HTTP API（挂载于 `internal/bot/server.go`，继承 Token 与 RBAC）

| 方法与路径 | 权限要求 | 说明 |
|---|---|---|
| `GET /v1/findings/projects` | Read (`GET`) | 列出所有工作区的 Findings 统计（总条数、`NextOffset` 之后的待处理条数、是否正在 Triage、最近报告） |
| `GET /v1/findings?work_dir=<path>&status=pending\|all&limit=100` | Read (`GET`) | 按项目分页读取原始 `findings.jsonl` 记录（精确按 `offset >= cursor.ByteOffset` 标注 `pending`） |
| `POST /v1/findings` | Write (`CanWrite`) | 显式补录一条项目问题（经 `ingestCh` 异步前置脱敏落盘，返回 `202 Accepted`） |
| `POST /v1/findings/triage` | Write (`CanWrite`) | 对指定 `work_dir` 异步启动集中治理（若 `triage.lock` 已占返回 `409 Conflict`） |
| `GET /v1/findings/triage?work_dir=<path>` | Read (`GET`) | 列出该项目历次集中治理报告摘要与 `proposals.json` 详情 |

全局事件总线新增两个轻量通知事件（由后台 Worker 落盘完成后异步广播，不含大载荷）：
- `EventFindingRecorded`（`finding_recorded`）：`{project_id, work_dir, pending_count, signal_kind, title}`；
- `EventFindingsTriaged`（`findings_triaged`）：`{project_id, work_dir, triage_run_id, target_head, clusters, pending_count}`。

### 7.2 CLI 子命令（`cmd/deepai-app/findings_cmd.go`）

```bash
deepai-app findings status                         # 汇总所有项目的待处理条数、游标偏移与锁状态
deepai-app findings list [-w ~/github.com/proj]    # 查看指定项目未处理的原始发现流水（支持 --all / --json）
deepai-app findings add [-w ~/github.com/proj] "描述" # 手动随手记一条问题入当前项目池
deepai-app findings triage [-w ~/github.com/proj]  # 获取 triage.lock 运行集中治理（支持 --dry-run / --mode verify）
```

### 7.3 Prometheus `/metrics` 新增指标（`internal/bot/metrics.go`）

- `deepai_findings_recorded_total{channel="hard_signal|observer|manual", axis="project_domain|agent_invariant"}`
- `deepai_findings_dropped_total{reason="ingest_queue_full|observer_queue_full|rate_limited|secret_store_err|write_error"}`
- `deepai_findings_observer_runs_total{status="ok|empty|error"}`
- `deepai_findings_triage_runs_total{status="ok|busy|error"}`
- `deepai_findings_pending_records{project="<slug>"}`

---

## 8. 分阶段实施计划与子任务拆解（供评审后建 Issue）

待本设计 PR 评审通过并合入后，创建 **1 个 Master Tracking Issue** 与以下 **5 个边界正交、可独立回归测试的子任务 Issue** 按序推进：

### Task 1：项目分桶只追加存储层、前置/后置脱敏、跨进程锁与定界批次游标（`internal/findings` 基础层）
- **涉及文件**：`internal/findings/types.go`、`internal/findings/spool.go`、`internal/findings/spool_test.go`
- **实施要点**：
  1. 实现项目路径规范化、Swarm / Workflow Worktree 反向溯源（`ResolveProjectDir`）及 `<slug>-<hash8>` 分桶目录管理；
  2. 实现后台带 `500ms` 超时与 `5s` TTL 的 `git status --porcelain=v2 --branch -uno` 快照读取（精确区分三态 `git_dirty: *bool`）；
  3. 实现双阶段通用的 `SanitizeFindingText`（Bot `SecretStore` 明文字面量降序掩码 + 控制字符剥离 + Token/Bearer/URL 凭据正则掩码 + UTF-8 安全截断）；
  4. 实现无锁 `Spool.Append`（`O_APPEND`）、跨进程非阻塞排他锁 `AcquireTriageLock`（`triage.lock`，绝不阻塞 `Append`）、返回精确 `[StartOffset, NextOffset)` 的 `ReadPending`、`CommitCursor(expectedStart, nextOffset)` CAS 原子替换，以及按 `source_finding_id` 幂等的 `ExportGlobalInvariants`。
- **可证伪验收标准**：
  - `go test -race ./internal/findings -run TestSpool` 100% 通过：
    - **并发追加无撕裂**：20 并发 Goroutine 在持有 `triage.lock` 期间同时 `Append`，零阻塞、零行撕裂；
    - **处理中追加不漏单（`R1-H2`）**：`ReadPending` 读出批次 `A` 后并发 `Append` 记录 `B`，调用 `CommitCursor(A.Start, A.Next)` 后游标精确等于 `A.Next`（而非实时 EOF），紧接着第二次 `ReadPending` 完整返回 `B`；
    - **跨进程互斥防回退（`R1-H2`）**：同一项目第二个 `AcquireTriageLock` 立即返回 `ErrTriageAlreadyRunning`；
    - **幂等导出（`R1-H2`）**：对同一批 `agent_invariant` 记录重复调用 `ExportGlobalInvariants` 两次，`_global_invariants.jsonl` 中每个 `source_finding_id` 严格只出现 1 次。

### Task 2：全异步旁路摄入通道、四平面持久化防递归标记与硬信号采集（L1 + 通道 A）
- **涉及文件**：`go.mod`（同步 `deepai` 版本）、`internal/store/store.go`、`internal/bot/agentruntime.go`、`internal/bot/runtime.go`、`internal/bot/queue.go`、`internal/bot/manager.go`、`internal/bot/swarm_bridge.go`、`internal/swarm/board.go`、`internal/swarm/manager.go`、`internal/bot/workflow_bridge.go`、`internal/wfsvc/manager.go`、`internal/schedule/types.go`、`internal/schedule/store_sqlite.go`、`internal/schedule/service.go`、`internal/bot/schedule.go`、`internal/findings/tap.go`、`internal/findings/tap_test.go`
- **实施要点**：
  1. 在 `agentConversation.RunTurn` 挂载 `turnMetricsCollector` 回传 `[]agent.ToolResultMetric`；
  2. 按 §4.5 矩阵补齐端到端持久化的 `DisableFindings`：`sessions.disable_findings`、`QueuedMessage.DisableFindings`、`SwarmState.DisableFindings`（含 `WakeCoordinator` 透传）、`schedule.Options.DisableFindings` → `schedule.Run.DisableFindings`（含 `fireWorkflow` 透传）、`wfsvc.RunRequest/RunView.DisableFindings`；
  3. 实现 `Tap` 纯内存拷贝入队 `ingestCh`（`cap=512`）与后台 Ingest Worker，按 §4.2 精确枚举（含 `workflow.OutcomeError` / `OutcomeStalled` / `OutcomeTimeout` / `OutcomeMemory`，排除 `OutcomeCancelled`）落盘通道 A 硬信号。
- **可证伪验收标准**：
  - `go test -race ./internal/findings ./internal/bot/... ./internal/schedule/... ./internal/wfsvc/...` 全部通过：
    - **慢盘零阻塞前台证明（`R1-H1`）**：在 `Spool` 注入阻塞挂起的写入钩子，触发一次工具失败（通道 A 硬信号），断言在释放阻塞写入器**之前**，客户端已收到 `EventTurnEnd` 且 `turn.Done()` 已正常关闭；
    - **Workflow 全终态精确覆盖（`R1-M1`）**：分别注入 `OutcomeError`（含 `Summary.RunID == ""` 分支）、`OutcomeStalled`、`OutcomeTimeout`、`OutcomeMemory` 均准确记录；注入 `OutcomeCancelled` 与 `OutcomeOK` 零记录；
    - **派生执行全链路防递归证明（`R1-H3`）**：构造 `DisableFindings: true` 的治理源，依次触发 Swarm `Alert`、`WakeCoordinator` 排队唤醒续跑报错、队列出队报错、`Schedule` 定时失败及 `Workflow` `OutcomeError`，断言 `findings.jsonl` **零新增记录**、观察员 **零调用**。

### Task 3：前置脱敏异步语义观察员队列与模型信任边界（L2 通道 B）
- **涉及文件**：`internal/findings/observer.go`、`internal/findings/observer_test.go`
- **实施要点**：
  1. 在 Ingest Worker 投递 `observerCh` **之前**强制对全部输入字段执行 Stage-0 `SanitizeFindingText`（含 Bot `SecretStore` 明文掩码与 `SecretStore` 读取失败时的 Fail-Closed 跳过）；
  2. 实现三类高信息密度唤醒门控、`cap=128` 满载即弃队列、每分钟令牌桶限流、`cfg.Models` 受信模型校验（默认同源复用当前回合模型别名）与 `<untrusted_trajectory_data>` 定界裁剪；
  3. 观察员输出经 Stage-1 二次清洗后追加至 `Spool`，空数组零落盘。
- **可证伪验收标准**：
  - `go test -race ./internal/findings -run TestObserver` 通过：
    - **请求前脱敏硬证明（`R1-H4`）**：向用户 `steer` 纠偏文本、`bash` 命令参数和错误摘要中同时注入 `Bearer sk-live-secret123456789` 与已存入 `SecretStore` 的合成密钥值，用假 `LLMProvider` 拦截实际发出的 Prompt 请求体（即使假模型返回 `{"findings": []}`），断言外发请求体中**零明文凭据残留**；
    - 普通顺畅回合 LLM 调用次数精确为 `0`；`SecretStore` 故障时自动 Fail-Closed 不调外部观察员。

### Task 4：按项目集中治理引擎、固定 `target_head` 检出视图与红绿双臂对照门禁（L4 `Triage`）
- **涉及文件**：`internal/findings/triage.go`、`internal/findings/triage_test.go`
- **实施要点**：
  1. 治理入口获取 `triage.lock`，锁定本批 `[StartOffset, NextOffset)` 与 `target_head`，通过 `git worktree add --detach` 创建 `<bucket>/triage_view` 干净只读视图（退出时强制清理）；
  2. 只读 Triage Agent 锚定 `triage_view`（携带 `DisableFindings: true`）执行跨会话聚类、`target_head` 源码核实与 `gh issue list` 查重（工作区未提交修改绝不判为 `resolved_upstream`），并幂等导出 `agent_invariant`；
  3. 实现 Stage 4 双臂对照 Probe 门禁：`workflow.ValidateFile` 校验 `.dwf.js` 草案；`--mode verify` 在独立 worktree 上强制执行 **`target_head` 基线复现失败（Red） + 补丁分支通过（Green）** 双臂对照，不满足对照条件自动降级为 `issue_proposal`；报告落盘后 `CommitCursor(StartOffset, NextOffset)`。
- **可证伪验收标准**：
  - `go test -race ./internal/findings -run TestTriage` 通过：
    - **未提交工作区防误删证明（`R1-M2`）**：在测试 Git 仓中仅在工作区修改文件修掉某缺陷但不 `git commit`，运行 Triage 断言该记录**不被淘汰为 `resolved_upstream`**（撤销工作区修改后缺陷仍在案）；`git commit` 后再次 Triage 才准确标为 `resolved_upstream`；
    - **红绿双臂对照防伪补丁证明（`R1-M3`）**：注入一个不改变行为的空操作补丁（基线 `target_head` 与补丁分支跑单测均退出 `0`），断言 Probe 门禁拒绝授予 `verified_patch` 并自动降级为 `issue_proposal`；注入基线复现失败（`exit != 0`）且补丁通过（`exit == 0`）的真实修复，断言准确产出 `verified_patch`。

### Task 5：CLI 子命令、HTTP REST 接口与 Web 工作台项目问题池抽屉
- **涉及文件**：`cmd/deepai-app/findings_cmd.go`、`cmd/deepai-app/serve.go`、`cmd/deepai-app/runtime.go`、`internal/bot/findings_bridge.go`、`internal/bot/protocol.go`、`internal/bot/server.go`、`internal/bot/web/index.html`、`internal/bot/web/app.js`、`internal/bot/web/styles.css` 及对应 HTTP 集成单测
- **实施要点**：
  1. 接入 `deepai-app serve` 启停排空生命周期（在 `mgr.Close` 之后调用 `findingsSvc.Close` 排空 `ingestCh` 与 `observerCh`，`--ephemeral` 自动跳过）；
  2. 实现 `deepai-app findings status|list|add|triage` CLI 与 `/v1/findings/*` HTTP 路由（`triage.lock` 冲突返回 `409 Conflict`，严格执行只读/写 RBAC 与工作区校验）；
  3. Web 工作台左栏工作区展示待处理徽章、消息气泡增加「📌 记入项目问题池」按钮、支持打开项目 Findings 抽屉审阅流水与治理提案。
- **可证伪验收标准**：
  - `go vet ./... && go test -race ./...` 全仓通过；新增 `findings_http_test.go` 覆盖只读 Token `403` 拦截、同项目并发触发 Triage 返回 `409 Conflict`、以及跨工作区隔离无串桶。

---

## 9. 评审修订记录（v1 → v2，响应 PR #1 初审）

| 评审编号 | 严重度 | 初审指出的缺陷 | v2 定稿修订方案与对应章节 |
|---|---|---|---|
| **R1-H1** | High | 通道 A 硬信号在结算回调内同步执行 Git 快照与文件追加，慢盘或 Git 阻塞会拖延 `TurnEnd` | 四个结算回调改为**纯内存拷贝 `SettlementEnvelope` + 非阻塞 `select` 投递 `ingestCh`（`cap=512`）**；Git 快照、脱敏、通道 A 落盘全部移至后台 Ingest Worker，且通道 A 落盘不等待通道 B LLM（§0 #1、§3.1、§4.1、§8 Task 2 阻塞写入器单测） |
| **R1-H2** | High | 游标按文件末尾推进会漏掉治理期间新追加记录；同项目并发治理逆序完成会导致游标回退；全局导出中断重试会重复 | 引入跨进程非阻塞排他锁 `triage.lock`（仅串行化同项目 Triage，绝不锁 `Append`）；`ReadPending` 返回定界 `[StartOffset, NextOffset)`，`CommitCursor` 严格推进至本批最后完整行末尾 `NextOffset`；`_global_invariants.jsonl` 按 `source_finding_id` 幂等去重（§0 #2、§5.4、§8 Task 1） |
| **R1-H3** | High | `DisableFindings` 仅在入口传参，队列出队、`WakeCoordinator`、`scheduleObserver.RunChanged(run)` 及 `Workflow` 终态会丢失治理标记 | 将 `DisableFindings` 升级为跨跃点持久化属性：`sessions.disable_findings`、`QueuedMessage.DisableFindings`、`SwarmState.DisableFindings`（`WakeCoordinator` 透传）、`schedule.Options` → `schedule.Run.DisableFindings`、`wfsvc.RunView.DisableFindings`，四平面 `Tap` 统一短路（§0 #4、§2 F4、§4.5、§8 Task 2） |
| **R1-H4** | High | 脱敏仅发生在落盘前，观察员 LLM 请求发出时仍含原始凭据，跨服务商模型会导致敏感原文外泄 | 建立 **Stage-0 前置脱敏 + Stage-1 落盘二次脱敏**：在裁剪与组装观察员请求前即执行 Bot `SecretStore` 明文字面量替换（`SecretStore` 故障时 Fail-Closed 跳过外部观察）与凭据正则清洗；默认同源复用当前回合模型服务商（§0 #3、§4.3、§5.3、§8 Task 3） |
| **R1-M1** | Medium | Workflow 失败规则仅写 `failed/stalled`，遗漏 `pkg/workflow` 实际定义的 `OutcomeError`（含无 `RunID` 失败分支）、`OutcomeTimeout`、`OutcomeMemory` | 对齐 `pkg/workflow/runstore.go:19-28` 与 `wfsvc/manager.go:959-965`，精确匹配 `{OutcomeError, OutcomeStalled, OutcomeTimeout, OutcomeMemory}` 并排除主动 `OutcomeCancelled`（§2 F5、§4.2、§8 Task 2） |
| **R1-M2** | Medium | `.git/HEAD` 不能判断工作区 dirty；Triage 直接读工作区文件会把未提交的本地修改误判为 `resolved_upstream` | 后台快照改用带超时的 `git status --porcelain=v2 --branch -uno`（三态 `git_dirty`）；Triage 锁定 `target_head` 并通过 `git worktree add --detach` 在干净只读视图核实 `resolved_upstream`，仅工作区修改的一律保留在案（§2 F7、§3.3、§6.2、§8 Task 4） |
| **R1-M3** | Medium | Probe 门禁只检查打补丁后构建与既有单测全绿，未覆盖该缺陷的无效空补丁也能蒙混为已验证补丁 | `--mode verify` 引入**红绿双臂对照门禁（Contrastive Probe）**：要求同一复现单测在未打修复补丁的 `target_head` 基线上复现失败（Red，`exit != 0`）、在补丁树上通过（Green，`exit == 0`）；缺少对照证据一律自动降级为 `issue_proposal`（§0 #5、§6.2、§8 Task 4） |
