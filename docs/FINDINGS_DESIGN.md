# Project Findings：`deepai-app` 旁路问题发现与按项目集中治理架构设计（供评审）

> 状态：**草案 v4（已全量响应 PR #1 第 1~3 轮评审 `R1-*`、`R2-*`、`R3-*` 全部意见，见 §9「评审修订记录」）**。日期 2026-12-26。
> 目标：借鉴 `google-research/harness2`（*Harness²: Recursive Agent Harnessing for an Open World*，arXiv:2610.14224）的双层解耦与行为反差对照经验，在 `deepai-app` 日常多项目使用过程中，以**前台绝对零阻塞、有界内存预算、零上下文税、写时零去重**的方式旁路捕获项目缺陷与 Agent 执行摩擦，**按项目（Workspace）分组追加沉淀**，并在后续按项目统一聚类、基线-补丁双臂对照验证（Contrastive Probe）与两阶段暂存幂等提交落地。
> 前置与参照：`deepai-app` 多工作区与会话运行时（`internal/bot`）、异构蜂群编排（`internal/swarm`）、脚本化工作流服务（`internal/wfsvc` 及 `deepai` 主仓 `pkg/workflow` / `docs/WORKFLOW_DESIGN.md`）、定时任务与链式触发服务（`internal/schedule`）、消息模型（`deepai/pkg/models/message.go`）、异步后台队列与安全扫描（`internal/memory/queue.go`、`internal/memory/security.go`、`internal/bot/training.go`）、以及引擎自进化水位线机制（`millken/deepai-eval` `internal/evalcmd/evolve.go`）。
> 不在本文范围：在线热路径自动改写系统提示词、未经人工确认静默向业务主分支提交/推送代码、写入阶段实时跨会话向量查重。

---

## 0. 结论（一句话）

新增高内聚的 `internal/findings` 包，并在 `deepai-app` 的四个结算边界（Chat Turn、Swarm 事件、Workflow 完结、Schedule 运行完结）挂载**窄字段投影提取 + 双层内存预算门控 + 非阻塞入队**的旁路探针（`Tap`）：所有 Git 快照、**完整原文前置脱敏后再裁剪**、**零 Token 硬摩擦信号落盘（通道 A）**与**高价值行为反差触发的异步轻量观察员（通道 B）**均在后台独立 Worker 中执行，按归一化宿主项目路径只追加写入 `~/.deepai/app/findings/<project_id>/findings.jsonl`；集中处理阶段通过跨进程项目级互斥锁（`triage.lock`，不锁 `Append`）、分离 `ExpectedCursor` 与 `StartOffset` 的轮转安全游标、`active_clusters.json` 跨提交跟踪清单，以及**“暂存区预校验 + `pending_commit.json` 提交封条幂等前滚”**两阶段提交协议，基于固定提交快照（`target_head`）完成**时效淘汰 → 同源聚类 → 双轴分流 → 目标用例级红绿双臂对照验证 → 审阅报告一次性发布**。

五条核心不变量：

1. **前台纯内存非阻塞与严格总内存上限（Zero-I/O & Bounded-Memory Hot Path）**：四个结算回调线程内**严禁执行任何磁盘读写、文件锁、`git` 子进程或正则扫描，也绝不克隆完整的 `models.Message` 对象**（彻底剥离 `Images`、`ThinkingBlocks`、`Metadata`、工具 `Data` map 及成功工具的大输出正文）。入队前先做队列容量与全局在途字节原子预算预检（`maxIngestInflightBytes = 32 MiB`，`ingestCh cap = 256`，单信封 `<= 128 KiB` / `<= 32` 步样本），满载时 **0 字节分配立即丢弃**并计入 `/metrics`（`R1-H1`、`R3-M1`）。
2. **写时无锁纯追加、轮转安全游标与两阶段幂等提交（Staged Roll-Forward Commit）**：在线写入仅做单次 `O_APPEND`；离线治理按项目加 `triage.lock` 跨进程串行化（不锁 `Append`），并在 `PendingBatch` 中分离旧游标快照 `ExpectedCursor` 与实际读起点 `StartOffset`（兼容账本轮转重建，`R1-H2`、`R2-H1`）。严格区分三类终态语义（**不假设多文件写入天然可回滚**，`R2-H2`、`R3-H1`）：
   - **`--dry-run`（纯预演）**：零磁盘持久化副作用（不写暂存区外的任何正式文件、不导出、不改游标）；
   - **提交封条前失败/取消/代际失效（Pre-Commit Abort）**：正式产物先全部写入隔离暂存目录 `staging/<run_id>/`，落封条前再次核验账本代际与 `ExpectedCursor`；任何失败或取消仅清理 `staging/<run_id>/`，**正式报告目录、全局导出、活跃簇与游标全部保持零改动**；
   - **提交封条落盘后中断（Post-Seal Roll-Forward）**：一旦原子写入 `pending_commit.json` 封条，该批次与 `run_id` 即进入不可逆前滚态；即使后续推进 `cursor.json` 时崩溃或失败，重启或下次触发必先**沿用原 `run_id` 从封条幂等续交完毕**，保证同一批次对外**严格只发布一次**。
3. **先完整原文脱敏再裁剪 + 零业务工作区污染**：所有落盘账本、暂存区、游标与临时检出视图均位于 `~/.deepai/app/findings/` 下，绝不污染业务仓 `git status`。前台绝不在脱敏前按字节切碎字符串；超单字段上限（`32 KiB`）、超信封总预算（`128 KiB`）或已被运行时卸载（`Offloaded == true`）的字段**整字段舍弃正文（仅保留工具状态标量）**。后台 Ingest Worker **先对保留的完整原始字符串执行 `SecretStore` 明文替换与正则清洗，再裁剪至提示词/落盘预算**（`R1-H4`、`R3-M1`）。
4. **全派生链路（含 Schedule 链式触发）持久化防自激递归**：治理标记 `DisableFindings: true` 持久化贯穿 `sessions`、`QueuedMessage`、`SwarmState`（含全部 3 处 `EnsureSwarm` 入口与 `WakeCoordinator`）、`schedule.Options` → `schedule.Run`（含 **`TriggerChain` 下游子 `Run` 继承 `upstream.DisableFindings`**）及 `wfsvc.RunView`（含全部 3 处 `StartRun` 入口），四个 `Tap` 统一短路（`R1-H3`）。
5. **固定 `target_head` 判时效、`active` 跨提交复验与目标用例级双臂对照验证**：时效淘汰严格针对本批锁定的已提交树 `target_head` 分离只读视图，并通过 `active_clusters.json` 支持无新增 Finding 时的后续提交自动复验销账（`R1-M2`、`R2-M1`）；`--mode verify` 要求**同一命名复现用例在两侧均实际编译并运行**，基线 `target_head` 命中预期用例失败证据、补丁树消除该失败且回归全绿，否则一律降级为 `issue_proposal`（`R1-M3`）。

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
| **对照探测验证（Contrastive Probe）：无对比不采纳** | 发现问题后直接信任自改而不做基线对照验证，性能比不改反降约 10% | **在线只记账、离线做目标用例级双臂对照 Probe**：`--mode verify` 下要求同一目标复现用例在基线 `target_head` 真实执行并命中预期失败、在补丁分支真实执行并通过；任何环境报错或未跑目标用例均降级为 `issue_proposal` |

### 1.3 与 `deepai-eval evolve` 的边界分工

- **`millken/deepai-eval evolve`**：面向 **`deepai` CLI 引擎开发者**，读取 CLI 的 `~/.deepai/deepai.db` 与 `~/.deepai-metrics.jsonl`，目标是修改 `millken/deepai` 核心 Go 代码。
- **`deepai-app` Project Findings（本设计）**：面向 **`deepai-app` 托管的每一个业务项目（Workspace）**，数据源是 `~/.deepai/app/app.db`、异构 Swarm 消息板、Workflow 运行记录与定时任务，核心目标是**按业务项目沉淀并治理该项目的代码隐患、工程规范与专属技能**；同时将横向提炼出的 `agent_invariant` 共性问题幂等导出给 `evolve` 反哺底层引擎。

---

## 2. 现状约束（已对 `deepai-app` 与 `deepai` 源码核实）

本设计建立在对 `millken/deepai-bot`（模块 `github.com/millken/deepai-app`）及 `millken/deepai` 当前源码逐行核实的 11 条事实之上：

| # | 代码事实 | 源码位置 | 对架构设计的约束与决策 |
|---|---|---|---|
| **F1** | **全局事件总线 `m.global` 不承载工具级与插话明细，且慢消费者会被直接断开**：`m.global`（`m.SubscribeAll`）仅发布 `session_created/deleted`、`turn_start/end`、`schedule_*`、`bot_*`、`swarm_*`、`workflow_*`；回合内的 `tool_call_end`、`steer_applied`、`compact`、`error` **仅发往单会话 `s.bus`**，且 `translateAgentEvent` 已将 `te.Result = nil` 置空。此外 `bus.publish` 在订阅者 `1024` 缓冲满时直接调用 `s.closeLocked(true)` 断开订阅 | `internal/bot/manager.go:1296,1418-1444,1593-1598`、`internal/bot/agentruntime.go:504-519`、`internal/bot/bus.go:17,95-101` | **不走 `m.SubscribeAll` 反向拼装轨迹**：直接在四个结算锚点调用纯内存非阻塞 `Tap` 接口，投影提取窄字段信封投入后台 `ingestCh`（`R1-H1`） |
| **F2** | **`models.Message` 含大体积嵌套切片与可变 Map，`slices.Clone` 会固定大量堆内存**：`Message` 结构体同时持有 `ThinkingBlocks []ThinkingBlock`（长思考链与签名）、`Images []MessageImage`（Base64 图片）、`ToolCalls []ToolCall`（含 `Arguments map[string]any`）、`ToolResult *ToolResult`（含 `Data map[string]any`）与 `Metadata`；克隆整条 `Message` 不仅复制大结构体数组，还会长期引用整场回合的成功读文件输出、图片和思考块 | `../deepai/pkg/models/message.go:172-197` | **严禁克隆 `models.Message` 切片**（`R3-M1`）：前台入队前先检查容量与全局在途字节原子预算（`32 MiB`），仅按需提取窄值类型 `StepSample`（彻底忽略 `Images`/`ThinkingBlocks`/`Data`/`Metadata` 及成功工具的正文输出），并施加单字段 `32 KiB`、单信封 `128 KiB` 与最多 `32` 步样本硬上限 |
| **F3** | **`deepai-app` 尚未挂载 `AgentConfig.Metrics`**：`agentConversation.RunTurn` 构造 `agent.New(agent.AgentConfig{...})` 时未传 `Metrics` 字段（为 `nil`），导致 `deepai` 核心已有的 `TurnMetrics` / `ToolResultMetric`（含 `Status:"failed"`、`Offloaded`、`DurationMs`、`run_code` 的 `Outcome: ok\|error\|timeout\|call_limit\|memory\|cancelled`）在 `deepai-app` 中被丢弃 | `internal/bot/agentruntime.go:286-312`、`../deepai/pkg/agent/metrics.go:49-93` | 在 `agentConversation.RunTurn` 内注入回合级内存收集器 `turnMetricsCollector`（实现 `agent.MetricsSink`），随 `TurnOutput` 一并返回给 `runTurn` |
| **F4** | **多工作区路径已有统一归一化实现，Swarm 与 Workflow 均保留宿主项目根路径**：工作区通过 `canonicalDir`（`~` 展开 + `Abs` + `EvalSymlinks` + `Clean`）归一化；Swarm 即使为 `coder` 创建 `~/.deepai/app/worktrees/<swarm_id>/<member>`，`SwarmState.WorkDir` 仍记录宿主项目根路径；`wfsvc.RunView.WorkDir` 同样记录宿主项目根路径 | `internal/bot/workspaces.go:14-35`、`internal/swarm/board.go:70-73,203`、`internal/swarm/worktree.go:78`、`internal/wfsvc/manager.go:118` | 后台 Ingest Worker 统一通过 `ResolveProjectDir` 还原宿主项目根路径（Swarm 取 `SwarmState.WorkDir`，Workflow 剥离 `/.worktrees/<name>`），确保四平面问题 100% 落入同一项目桶 |
| **F5** | **多条派生执行路径会重建 `SendOptions` 或跨任务派生子 `Run`（防递归断链隐患）**：① 队列出队 `startNextQueued` 重建 `SendOptions`，未消费 `steer` 转入队列同理；② Swarm `WakeCoordinator` 构造全新 `SendOptions`；③ `scheduleObserver.RunChanged(run)` 持 `Service.mu` 调用且仅传 `Run`；④ **`Service.FinishRun` 内部 `triggerDownstreamChainsLocked` 会为 `TriggerChain` 下游任务创建全新的子 `Run`**；⑤ `wfsvc.finishLiveRun` 广播的是 `RunView` 快照 | `internal/bot/queue.go:45,270,303,480`、`internal/bot/manager.go:1615-1621`、`internal/bot/swarm_bridge.go:131-158,350`、`internal/swarm/tools.go:79,213`、`internal/schedule/service.go:1538,1554,1592`、`internal/schedule/automation.go:617-680`、`internal/bot/schedule.go:156,193,355,369`、`internal/wfsvc/manager.go:972`、`internal/wfsvc/tools.go:95` | **将 `DisableFindings` 做成跨跃点持久化的实体属性**，并在 `triggerDownstreamChainsLocked` 中显式执行 `child.DisableFindings = upstream.DisableFindings \|\| ds.Options.DisableFindings`，派发统一消费 `run.DisableFindings`（`R1-H3`，详见 §4.5） |
| **F6** | **Workflow 真实终态枚举为 `OutcomeError` / `OutcomeTimeout` / `OutcomeStalled` / `OutcomeMemory`，不存在 `"failed"`**：`pkg/workflow/runstore.go` 定义 `OutcomeRunning`、`OutcomeOK`、`OutcomeError`、`OutcomeCancelled`、`OutcomeTimeout`、`OutcomeStalled`、`OutcomeMemory`；且 `wfsvc/manager.go:959-965` 在 `res.Summary.RunID == ""` 分支显式赋值 `workflow.OutcomeError` | `../deepai/pkg/workflow/runstore.go:19-28`、`internal/wfsvc/manager.go:938-966` | 通道 A 严格匹配 `{OutcomeError, OutcomeStalled, OutcomeTimeout, OutcomeMemory}`，排除 `OutcomeOK`、`OutcomeRunning` 与主动 `OutcomeCancelled`（`R1-M1`） |
| **F7** | **Bot 加密密钥库与工具大输出卸载语义**：`SecretStore` 按 `botID` 存储第三方明文密钥，`training.go:rejectStoredBotSecrets` 确立了枚举非空密钥防泄漏范式；同时 `deepai` 在工具结果超 `ToolOffloadBytes` 时会将 `RoleTool.Content` 替换为卸载摘要（`ToolResultMetric.Offloaded == true`） | `internal/bot/secrets.go:38-45`、`internal/bot/training.go:40-77,390`、`internal/memory/security.go:11-69`、`../deepai/pkg/agent/metrics.go:76` | **严禁在脱敏前做字节截断**：后台 Ingest Worker 先对保留的完整原文做 `SecretStore` 明文替换 + 正则脱敏，**脱敏完成后再裁剪**；对已卸载（`Offloaded == true`）或超预算被整段舍弃的字段，绝不转发残缺片段（`R1-H4`） |
| **F8** | **`.git/HEAD` 仅能解析提交 SHA，无法反映工作区脏状态；多文件文件系统写入不具备天然事务回滚性** | 标准 Git 与 POSIX 文件系统语义 | Git 快照在后台由 `git status --porcelain=v2 --branch -uno` 获取；离线治理判 `resolved_upstream` 锁定 `target_head` 只读检出树（`R1-M2`）；正式提交采用 `staging/<run_id>/` + `pending_commit.json` 封条幂等前滚协议（`R3-H1`） |
| **F9** | **`appHomeFn` 支持无全局污染的单测隔离**：`cmd/deepai-app/runtime.go` 通过可覆盖的 `appHomeFn` 定位 `~/.deepai/app/`，避免单测过早触发 `config.Home()` 的 `sync.Once` | `cmd/deepai-app/runtime.go:85-97` | `findings.Service` 显式接收 `BaseDir string`（生产环境为 `filepath.Join(appHome(), "findings")`，单测为 `t.TempDir()`；`--ephemeral` 模式不启用） |
| **F10** | **HTTP Server 已具备 Token 鉴权与只读/管理员 RBAC 拦截**：非 `GET`/`HEAD` 请求自动校验 `p.CanWrite()`，只读 Token 无法触发状态变更 | `internal/bot/server.go:262-326` | `/v1/findings/*` 直接挂载于 `s.auth(...)` 下：只读 Token 仅可读取列表与已提交报告，补录与触发 Triage（含 `--dry-run`）天然要求 `CanWrite()` |
| **F11** | **`go.mod` 本地 `replace` 与版本钉死状态**：`deepai-bot/go.mod` 第 117 行 `replace github.com/millken/deepai => ../deepai`，但第 7 行 `require` 伪版本仍停在 `4c85555` | `go.mod:7,117` | 正式提交实施代码 PR 前同步升级 `github.com/millken/deepai` 依赖伪版本，确保独立编译通过 |

---

## 3. 总体架构与模块拓扑

### 3.1 四层全异步有界旁路数据流架构

```text
┌──────────────────────────────────────────────────────────────────────────────┐
│ [在线执行环 Execution Harness] — 零额外 Prompt、零 I/O、有界内存投影采集     │
│                                                                              │
│  ① Chat Session Turn     ② Heterogeneous Swarm     ③ Workflow     ④ Schedule │
│    (manager.runTurn)       (claude/agy/codex/deepai)  (wfsvc)       (Service)│
└───────────┬─────────────────────────┬────────────────────┬─────────────┬─────┘
            │ 1. DisableFindings==true 或 队列满/全局在途 >=32MiB → 0 分配立即返回
            │ 2. 窄字段投影 StepSample (不克隆 Message/Image/Thinking/成功大输出)
            │    单字段 <=32KiB、单信封 <=128KiB/32步；超限整字段舍弃正文(绝不腰斩)
            │ 3. 非阻塞 select 投递 ingestCh (cap=256)，原子累加 inflightBytes
            ▼                         ▼                    ▼             ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│ [L1+L2A 后台摄入 Worker] (internal/findings/tap.go — 结束时原子扣减在途字节) │
│  1. 项目路径归一化 + Worktree → 宿主 BaseDir 反向溯源                         │
│  2. 后台带超时 (500ms) + 5s TTL 缓存获取 git_head 与三态 git_dirty            │
│  3. Stage-0 完整原文前置脱敏：对保留的完整字段执行 SecretStore 明文字面量替换 │
│     + 通用凭据正则清洗；完成后再按预算安全裁剪（不切裂 [REDACTED:*] 标记）    │
│  4. [通道 A 硬摩擦信号] → 立即序列化 O_APPEND 落盘 findings.jsonl (不等 LLM)  │
│  5. 若命中反差门控 → 将【已脱敏+已裁剪】的 ObserveJob 非阻塞投递 observerCh   │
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
│  • project.json / findings.jsonl / cursor.json / active_clusters.json        │
│  • staging/<run_id>/ & pending_commit.json — 两阶段提交暂存区与幂等前滚封条   │
│  • triage.lock — 跨进程项目级治理互斥锁（仅互斥 Triage，不锁 Append）         │
└──────────────────────────────────────┬───────────────────────────────────────┘
                                       │ 获取 triage.lock → 若存在 pending_commit.json 先沿用原 run_id 幂等续交
                                       ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│ [L4 按项目集中治理闭环 Batch Triage] (internal/findings/triage.go)            │
│  1. 锁定 target_head 只读检出视图 triage_view/ → 增量批次 + active_clusters   │
│  2. 目标用例级四重双臂对照门禁 (Contrastive Probe)：两侧实跑同名复现用例      │
│  3. [--dry-run]：清理临时视图直接返回预览，零暂存封条、零正式发布、零游标变更 │
│  4. [正式两阶段提交]：写 staging/<run_id>/ → 复核账本代际与 ExpectedCursor    │
│     (不符则删 staging 干净中止) → 原子落盘 pending_commit.json 封条 →         │
│     幂等前滚发布 triage/<run_id>、全局导出、active_clusters 与 cursor.json    │
└──────────────────────────────────────────────────────────────────────────────┘
```

### 3.2 包与文件布局（高内聚线性组织）

遵循线性高内聚原则，不拆分碎片小文件或单实现接口，全部核心逻辑收敛在 `internal/findings` 包的 5 个文件中，外加薄桥接层：

```text
internal/findings/
  types.go       — 核心数据结构：FindingRecord、SettlementEnvelope、StepSample、CursorState、PendingBatch、PendingCommit、ActiveCluster、TriageReport、枚举常量
  spool.go       — 项目分桶 ID、Worktree 反向溯源、Git 快照缓存、完整原文脱敏与安全裁剪、O_APPEND 写入、区分 ExpectedCursor/StartOffset 的 ReadPending、triage.lock、staging + pending_commit.json 两阶段幂等前滚提交器
  tap.go         — Service 生命周期（Start 恢复续交 / Close 排空）、在途字节预算门控、四平面窄字段投影非阻塞入口、后台 Ingest Worker 与通道 A 硬信号提取规则
  observer.go    — 通道 B 反差门控判定、有界异步 Worker（消费已脱敏 ObserveJob）、受信模型约束、令牌桶限流与 JSON 提取
  triage.go      — L4 按项目集中治理引擎：target_head 分离只读检出视图、增量+存量 active 联合聚类核实、`--dry-run` 零副作用短路、目标用例级四重双臂对照 Probe 门禁与暂存提交协调
internal/bot/
  findings_bridge.go — bot.Manager 结算钩子接线、四平面派生链路 DisableFindings 传递、/v1/findings/* HTTP 路由与 Prometheus 指标
cmd/deepai-app/
  findings_cmd.go    — CLI 子命令：deepai-app findings status | list | add | triage
```

### 3.3 项目归属归一化、Worktree 溯源与后台 Git 快照

所有路径解析与外部命令**仅在后台 Ingest Worker 中运行**，绝不在前台结算回调线程执行（`R1-H1`）：

1. **基础路径规范化**：执行 `~` 展开 → `filepath.Abs` → `filepath.EvalSymlinks` → `filepath.Clean`。
2. **Swarm Worktree 溯源**：
   - Swarm 结算信封在入队时直接读取内存中的 `SwarmState.WorkDir`（宿主会话工作区）及 `MemberState.BaseCommit`。
   - 若手动补录或其它入口传入 `<appHome>/worktrees/<swarm_id>/<member>`，后台 Worker 通过 `git -C <path> rev-parse --path-format=absolute --git-common-dir`（`500ms` 超时）取主仓 `.git` 父目录还原。
3. **Workflow `.worktrees` 溯源**：
   - 若路径匹配 `<repoRoot>/.worktrees/<run_or_actor>`，直接剥离 `/.worktrees/...` 后缀还原为 `<repoRoot>`。
4. **项目桶目录命名（可读且无碰撞）**：
   - `project_id = < sanitize(filepath.Base(canonDir)) >-< hex(sha256(canonDir))[:8] >`（如 `zi-4f9a2c1e`）。
5. **后台带超时 Git 快照缓存（`R1-M2`）**：
   - 在后台 Ingest Worker 内按 `project_dir` 维护 `5s` TTL 缓存，通过 `500ms` `context.WithTimeout` 执行 `git -C <project_dir> status --porcelain=v2 --branch --untracked-files=no`（同时获取 40 位 `git_head` 与三态 `git_dirty: *bool`）。超时或非 Git 仓记 `git_head: ""` 与 `git_dirty: nil`。

---

## 4. 双通道旁路发现与全链路防递归隔离（L1 + L2 详细规格）

### 4.1 前台窄字段投影与双层内存预算入队契约（响应 `R1-H1`、`R1-H4`、`R3-M1`）

四个结算钩子（`Tap.OnTurnSettled`、`Tap.OnSwarmEvent`、`Tap.OnWorkflowFinished`、`Tap.OnScheduleFinished`）严格遵守**“五不原则”**：**不碰磁盘、不调子进程、不等待锁、不克隆 `models.Message`、不在脱敏前腰斩字符串**。

1. **前置零分配短路预检（Zero-Alloc Fast Reject）**：
   - 首行检查 `DisableFindings == true`：命中立即返回（`0` 分配）。
   - 次行检查队列容量与全局在途内存原子计数器：`len(s.ingestCh) >= cap(s.ingestCh)`（`cap = 256`）或 `s.inflightBytes.Load() >= maxIngestInflightBytes`（**全局硬上限 `32 MiB`**）：满载时**在构造任何切片前立即返回 `0` 分配**，并递增 `deepai_findings_dropped_total{reason="ingest_budget_exceeded"}`。
2. **窄值类型投影提取（不克隆 `models.Message`，彻底剥离无关大字段，`R3-M1`）**：
   - `SettlementEnvelope` 仅定义纯值类型 `[]StepSample`（单信封最多保留 **`maxTurnStepSamples = 32`** 条关键步骤样本：优先保留失败/重试工具步、`steer` 插话消息与首尾用户/AI 总结消息；超出 32 步的其余步骤仅累加整型统计计数 `TotalSteps`/`FailedSteps`）。
   - **按角色精准投影必要字段**：
     - 彻底忽略 `Message.Images`（Base64 大图）、`Message.ThinkingBlocks`（长推理块）、`Message.Metadata`、`ToolResult.Data` map；
     - 对 `ToolCall.Arguments`：不序列化整个 map（避免携带 `write_file.content` 或 `edit_file.new_string` 等几十 KB 源码体），仅按白名单键（`path`、`file_path`、`root`、`pattern`、`command`、`action`、`name`）提取顶层 `string` 标量值；
     - 对 `RoleTool` 结果：**仅当工具执行非成功（`Status != CallStatusCompleted`）时**才保留错误文本；执行成功的 `read_file` / `grep` / `bash` 输出正文**一律不采集**（消除 95% 以上的回合内存驻留）。
3. **单字段与单信封双层字节预算（独立拷贝 `strings.Clone`，超预算整字段舍弃、绝不腰斩凭据，`R1-H4` + `R3-M1`）**：
   - 单字段上限 **`maxFieldRawBytes = 32 KiB`**，单信封保留原文总上限 **`maxEnvelopeRawBytes = 128 KiB`**（`256` 容量下最坏 `32 MiB`）。对保留的 `<= 32 KiB` 字符串统一执行 `strings.Clone`，切断对底层超大缓冲区的子串切片钉死（Backing-Array Pinning）。
   - 凡某字段已被运行时卸载（`ToolResultMetric.Offloaded == true`）、单字段长度 `> 32 KiB`、或计入该字段会使当前信封 `RetainedBytes > 128 KiB`：**绝不在字段中间截断字节**（杜绝跨边界切裂凭据），而是将该字段文本置空并打标 `OmittedIncomplete: true`，同时**完整保留该步的 `ToolName`、`CallStatus`、`RCOutcome`、`DurationMs` 标量**，确保通道 A 硬信号判定不受任何影响。
4. **并发严格原子预算扣减与非阻塞投递**：
   ```go
   if s.inflightBytes.Add(env.RetainedBytes) > maxIngestInflightBytes {
       s.inflightBytes.Add(-env.RetainedBytes)
       s.metrics.IncFindingsDropped("ingest_budget_exceeded")
       return
   }
   select {
   case s.ingestCh <- env:
   default:
       s.inflightBytes.Add(-env.RetainedBytes)
       s.metrics.IncFindingsDropped("ingest_queue_full")
   }
   ```
   后台 Ingest Worker 处理完该信封（完成脱敏、通道 A 落盘及可选的 `ObserveJob` 裁剪投递，释放原始字符串）后，在 `defer` 中执行 `s.inflightBytes.Add(-env.RetainedBytes)` 归还预算。

### 4.2 通道 A：零 Token 确定性硬摩擦信号（`R1-M1`）

后台 Ingest Worker 先对保留的完整字段执行 Stage-0 脱敏后裁剪（§5.3），随即执行纯 Go 判定并 `O_APPEND` 写入 `findings.jsonl`（不等待任何 LLM）：

| 信号枚举 (`signal_kind`) | 触发条件（精确对齐运行时枚举） | 默认 `axis` | 默认 `target_hint` |
|---|---|---|---|
| `tool_error_chain` | 单 Turn 内存在 `ToolResultMetric.Status == "failed"`：若后续同工具重试成功记为“摩擦恢复链”；若至回合结束仍失败记为“未恢复工具失败”（即使错误正文因超 `32 KiB` 被整段省略，凭标量状态仍照常入账） | `agent_invariant`（内置工具）或 `project_domain`（`bash` 编译/测试失败） | `tool_guidance` 或 `code_or_issue` |
| `runcode_degradation` | `ToolResultMetric.ToolName == "run_code"` 且 `Outcome` 属于 `{"call_limit", "timeout", "memory", "error"}`，且同回合后续出现 `>= 3` 次串行 `bash` 或单文件读调用 | `agent_invariant` | `global_harness` |
| `turn_abnormal_end` | `TurnSummary.Status` 为 `TurnFailed` 或 `TurnTimedOut`（排除 `CancelSource == "client"` 与 `"shutdown"`） | `agent_invariant` | `global_harness` |
| `swarm_member_alert` | Swarm 产生 `Alert`（`Kind` 为 `"error"` \| `"stall"` \| `"worktree"`，排除外部账号 `"quota"` 限额） | `project_domain` / `agent_invariant` | `workflow_guard` |
| `workflow_run_failed` | `wfsvc.RunView.Outcome` 属于 **`{workflow.OutcomeError, workflow.OutcomeStalled, workflow.OutcomeTimeout, workflow.OutcomeMemory}`**（覆盖 `RunStore` 终态及 `wfsvc/manager.go:960` 中 `Summary.RunID == ""` 分支；排除 `OutcomeOK`、`OutcomeRunning` 与主动 `OutcomeCancelled`） | `project_domain` | `workflow_guard` |
| `schedule_run_degraded` | `schedule.Run.Status` 属于 `{schedule.RunFailed, schedule.RunTimedOut}`，或 `run.AutoAnswers > 0` | `project_domain` | `project_skill` |

### 4.3 通道 B：行为反差触发的异步语义观察员

仅当已完结的交互 Turn 或已结束的 Swarm 满足以下**三类高信息密度门控条件之一**时，Ingest Worker 才将已完成脱敏与裁剪（`<= 12 KiB`）的 `ObserveJob` 非阻塞投递至 `observerCh`（`cap = 128`）：

1. **门控 1 — 人机反差纠偏（`user_steer_or_correction`）**：回合内发生过 `EventSteerApplied`，或同会话 `< 3 分钟` 内用户紧邻发出纠偏消息且上一轮发生过文件修改或 `bash` 执行（上一轮仅缓存 `<= 2 KiB` 已脱敏动作摘要）。
2. **门控 2 — 顺手隐患与评审遗留（`side_observation_or_review`）**：Swarm 完结且 `role == "reviewer"` 发过评审意见，或常规 Turn 的 `FinalOutput` 命中顺带风险提示预筛词集（`顺便发现`、`另外注意`、`潜在问题`、`不在本次`、`未修改`、`flaky`、`race`、`leak`、`TODO`、`FIXME` 等）。
3. **门控 3 — 高阻力绕路回合（`high_friction_detour`）**：单 Turn `ToolCalls >= 15`（或单文件被连续 `edit_file` `>= 3` 次）。

#### 观察员模型信任边界与执行契约

- **模型路由信任边界**：默认**同源复用当前回合已解析的模型别名**（同一受信 `LLMProvider`，`low/medium` 推理强度，`MaxTokens: 1024`）；若 `config.yaml` 显式配置了 `findings_model: <alias>`，启动时强制校验该别名已在本地 `cfg.Models` 注册（未注册则启动报错拒绝隐式外发），且仅接收 Stage-0 已脱敏文本。
- **定界防注入与限流**：输入包裹于 `<untrusted_trajectory_data>...</untrusted_trajectory_data>` 内；返回 `{"findings": []}` 则零落盘；内置 `6 次/分钟` 令牌桶限流。

### 4.4 显式侧信道补录

- Web 工作台消息气泡操作栏「📌 记入项目问题池」、HTTP `POST /v1/findings` 与 CLI `deepai-app findings add -w <proj> "..."`（上限 `8 KiB`，超长直接 `400 Bad Request` 拒绝，绝不静默截断）；
- 经 `ingestCh` 完整原文脱敏后以 `signal_kind: "manual_note"` 追加至 `findings.jsonl`（CLI 退出前调用 `Close` 排空）。

### 4.5 四平面及全派生链路防自激递归矩阵（闭环 `R1-H3` 含链式 Schedule）

| 执行平面 / 派生跃点 | 持久化/状态载体 | 派生传递与恢复路径（全入口闭合） | `Tap` 结算短路点 |
|---|---|---|---|
| **治理会话、排队续跑与工具派生** (`Session` / `Queue` / `Steer` / `ctx`) | ① `sessions` 表新增 `disable_findings INTEGER NOT NULL DEFAULT 0`；② `QueuedMessage` 新增 `DisableFindings bool`；③ `ctx` 注入 `tools.WithDisableFindings(ctx, t.disableFindings)` | `prepareTurnLocked` 计算 `t.disableFindings = s.disableFindings \|\| opts.DisableFindings`；入队（`queue.go:270,303`）、未消费 `steer` 转队列（`manager.go:1619`）与出队（`queue.go:480`）全程透传；回合内工具调用通过 `ctx` 向 `schedule` / `workflow_run` / `swarm` 工具传播 | `Tap.OnTurnSettled` 检查 `t.disableFindings == true` 直接丢弃 |
| **治理派生的异构蜂群** (`Swarm` + `WakeCoordinator`) | `SwarmState`（`swarms/<id>/members.json`）新增 `DisableFindings bool` | 全仓 3 处 `EnsureSwarm` 入口闭合：① HTTP `POST /v1/swarms`（`swarm_bridge.go:350`）读 `session.disableFindings`；② `/swarm`（`swarm/tools.go:79`）与 ③ 盘中 `swarm` 工具（`swarm/tools.go:213`）继承 `t.disableFindings`（已存在蜂群单调或更新 `state.DisableFindings \|= disableFindings`）。`RunNativeWorkerTurn`、`WakeCoordinator` 与 `PublishSwarmEvent` 均读取 `SwarmState.DisableFindings` 透传 | `Tap.OnSwarmEvent` 检查 `sw.DisableFindings == true` 直接丢弃 |
| **定时任务与 `TriggerChain` 链式下游** (`Schedule` → `Child Run` → `Turn` / `Workflow`) | `schedule.Options`（`options_json`）与 `schedule.Run`（内存及 `runs` 表新增 `work_dir`、`disable_findings` 列）均携带 `DisableFindings bool` | ① 治理回合内调 `schedule` 工具创建任务继承 `ctx` `DisableFindings`；② **`triggerDownstreamChainsLocked`（`automation.go:647-657`）创建链式子 `Run` 时强制继承：`child.DisableFindings = upstream.DisableFindings \|\| ds.Options.DisableFindings`**；③ `insertRunLocked`（`service.go:1554`）统一落库 `r.WorkDir` 与 `r.DisableFindings`；④ **`ScheduleDispatcher.Fire`（`bot/schedule.go:355,369`）统一消费 `effectiveDisable := run.DisableFindings \|\| sch.Options.DisableFindings`** 派发 `SendOptions` 与 `fireWorkflow`（仅当 `sch.Options.DisableFindings == true` 时才将专属会话永久置 `session.disableFindings = true`，避免链式继承污染下游普通定时任务的独立周期运行）；⑤ `RunChanged(run)` 直接读 `run.DisableFindings` | `Tap.OnScheduleFinished` 检查 `run.DisableFindings == true` 直接丢弃 |
| **治理派生的工作流** (`wfsvc` `.dwf.js`) | `wfsvc.RunRequest.DisableFindings bool` → `wfsvc.RunView.DisableFindings bool` | 全仓 3 处 `StartRun` 入口闭合：① `schedule.go:683`（`fireWorkflow` 传入 `effectiveDisable`）；② `workflow_bridge.go:355`（HTTP/CLI 显式传入）；③ `wfsvc/tools.go:95`（`workflow_run` 工具从 `ctx` 继承）。`finishLiveRun` 广播的 `finView` 携带该标记 | `Tap.OnWorkflowFinished` 检查 `finView.DisableFindings == true` 直接丢弃 |
| **异步观察员自身推理** (`Observer`) | 直接调用底层 `llm.LLMProvider` | 不创建 `bot` 会话、不发总线事件、不挂载工具 | 天然不触发任何 `Tap` |

---

## 5. 按项目沉淀、轮转安全游标与两阶段幂等提交契约（L3 规格）

### 5.1 目录结构

```text
~/.deepai/app/findings/
  _global_invariants.jsonl              # 跨项目 Agent 通用缺陷导出账本（按 source_finding_id 幂等去重）
  _global_invariants.lock               # 全局导出账本跨进程追加互斥文件锁
  zi-4f9a2c1e/                          # 项目桶：<slug>-<sha256(canonWorkDir)[:8]>
    project.json                        # 项目元信息（规范路径、git remote、创建与最近写入时间）
    findings.jsonl                      # 纯追加（O_APPEND）原始问题账本（写时无锁、零去重）
    cursor.json                         # 已完成正式发布的精确字节游标（FirstRecordID + ByteOffset）
    active_clusters.json                # 已完成正式发布的未销账 active 问题簇清单（含 last_checked_head）
    triage.lock                         # 跨进程项目级 Triage 互斥文件锁（flock LOCK_EX|LOCK_NB，不锁 Append）
    pending_commit.json                 # 两阶段提交封条（存在即代表该 run_id 已封板，故障恢复必须沿原 run_id 幂等前滚）
    staging/<run_id>/                   # 正式发布前的隔离暂存区（对外 API 不可见；封条前失败直接整目录删除）
    triage_view/                        # Triage 运行期临时创建的 target_head 分离只读 worktree（退出必清理）
    triage/                             # 已完成正式发布的治理报告目录（同一批次严格只产生唯一一个 <run_id>）
      20261226_213000_a1b2c3/
        report.md                       # 面向人工审阅的聚类治理报告
        proposals.json                  # 结构化候选动作清单（含双臂对照证据摘要）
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

### 5.3 先完整原文脱敏、再边界安全裁剪（`R1-H4`）

拆分为严格的 **`ScrubFullText` → `CropSanitizedText`** 两步纯函数管道：

1. **第一步 `ScrubFullText(fullRaw string, botSecretValues []string) string`（仅作用于 `<= 32 KiB` 完整未截断原文）**：
   - 在后台 Ingest Worker 中通过 `SecretStore.ListSecrets` + `GetSecret`（带短超时）取出当前 `botID` 的全部非空明文密钥，按字节长度降序排列后在完整原文上执行字面量替换为 `[REDACTED:BOT_SECRET]`（若 `SecretStore` 读库报错，立即 **Fail-Closed**：跳过通道 B 外部 LLM 观察并记入 `secret_store_err` 指标）；
   - 剥离隐藏/双向/标签区 Unicode 控制字符（复用 `training.go:hasHiddenOrControlUnicode`）；
   - 正则掩码常见凭据：`Authorization:\s*Bearer\s+\S+`、`sk-[A-Za-z0-9_-]{16,}`、`gh[pousr]_[A-Za-z0-9]{20,}`、`enc:v1:\S+`、`(?i)(token|api[_-]?key|secret|password|passwd|pwd)\s*[=:]\s*\S+` 及 URL `://[^/\s:@]+:[^/\s@]+@`。
2. **第二步 `CropSanitizedText(sanitized string, maxBytes int, mode head|tail|head_tail) string`（仅作用于已脱敏字符串）**：
   - 在已脱敏文本上按字节预算裁剪（UTF-8 rune 边界安全，且若裁剪点落在 `[REDACTED:...]` 占位符内部则自动收缩到占位符边界外）；
   - 对前台因 `Offloaded == true`、单字段 `> 32 KiB` 或信封总预算 `> 128 KiB` 而标记 `OmittedIncomplete == true` 的字段，统一渲染为 `"[omitted: incomplete or oversized payload]"`，**绝不向外发送或落盘任何被腰斩的原文片段**。
3. **Stage-1 落盘二次兜底**：`Spool.Append` 序列化前对 `FindingRecord` 各文本字段再次调用 `ScrubFullText` + `CropSanitizedText`（`title <= 200B`、`detail <= 2 KiB`、`evidence_excerpt <= 2 KiB`，单行总长 `< 8 KiB`）。

### 5.4 跨进程治理锁、轮转安全游标与两阶段暂存幂等提交协议（闭环 `R1-H2`、`R2-H1`、`R2-H2`、`R3-H1`）

由于一次正式治理需要更新四处持久化状态（`triage/<run_id>/`、`_global_invariants.jsonl`、`active_clusters.json`、`cursor.json`），而 POSIX 多文件操作无法天然原子回滚，本设计通过 **`triage.lock` + `staging/<run_id>/` 隔离暂存 + `pending_commit.json` 单点原子封条前滚（Write-Ahead Roll-Forward）** 严格定义故障与一致性语义：

1. **项目级跨进程治理互斥锁（`triage.lock`）与未完结封条优先恢复**：
   - 启动某项目的 Triage 前对 `<project_bucket>/triage.lock` 获取非阻塞排他锁（`syscall.Flock(fd, LOCK_EX|LOCK_NB)` + 进程内 `sync.Mutex`）；已被占用立即返回 `ErrTriageAlreadyRunning`（HTTP `409 Conflict`）。`Spool.Append` 绝不获取此锁。
   - **封条优先恢复规则（`ResumePendingCommitLocked`）**：
     - 若启动的是**正式治理（`DryRun == false`）**（以及 `findings.Service.Start` 守护进程启动自检），在获取 `triage.lock` 后**第一步先检查 `<bucket>/pending_commit.json` 是否存在**。若存在，说明上一次正式运行已完成分析与封板、但在四步发布中途（如更新 `cursor.json` 时）中断——此时**严禁重跑 LLM 分析或分配新 `run_id`**，立即调用 `ApplyPendingCommitLocked(pc)` 沿用封条记录的原 `pc.RunID` 幂等补完剩余发布步骤并清理封条。
     - 若启动的是**预演（`DryRun == true`）**，为严格兑现预演零磁盘写入承诺，即使发现存在未完结的 `pending_commit.json` 也**绝不在预演中修改磁盘**，而是以内存中的 `pc.NewCursor` 与暂存的 `active_clusters.json` 作为只读基线视图向后预览（零磁盘副作用）。
2. **分离 `ExpectedCursor` 与 `StartOffset` 的轮转安全读取（`R2-H1`）**：
   ```go
   type CursorState struct {
       Exists           bool      `json:"-"`               // cursor.json 是否已存在
       FirstRecordID    string    `json:"first_record_id"` // 偏移 0 处首行记录 ID（空文件为 ""）
       ByteOffset       int64     `json:"byte_offset"`     // 已消费完整行末尾字节偏移
       ProcessedRecords int64     `json:"processed_records"`
       LastTriageAt     time.Time `json:"last_triage_at,omitempty"`
       LastRunID        string    `json:"last_run_id,omitempty"`
   }

   type PendingBatch struct {
       BatchID        string          // sha256(ExpectedCursor + FirstRecordID + StartOffset + NextOffset + TargetHead)
       ExpectedCursor CursorState     // 读取前磁盘旧游标快照（专用于封板前 CAS 校验）
       Rotated        bool            // 账本清空/重建导致代际变更时为 true
       FirstRecordID  string          // 当前账本偏移 0 处首行记录 ID
       StartOffset    int64           // 本批实际读取起点（正常增量等于 ExpectedCursor.ByteOffset；首次或 Rotated 时为 0）
       NextOffset     int64           // StartOffset + 本批实际消费的完整 '\n' 结尾行总字节数
       Records        []FindingRecord
       MalformedLines int
       HasMore        bool
   }
   ```
   - `ReadPending` 读取旧游标快照存入 `ExpectedCursor`。当 `oldCursor.Exists` 且（`fileSize < oldCursor.ByteOffset` 或 `currentFirstID != oldCursor.FirstRecordID`）时置 `Rotated = true, StartOffset = 0`（涵盖清空为 `0` 字节、重建后小于旧偏移、重建后大于旧偏移）。
3. **两阶段暂存与 `pending_commit.json` 封板前滚协议（`R3-H1`）**：
   - **阶段一：隔离暂存与封板前代际复核（Pre-Seal Staging — 失败可 100% 干净撤销）**
     1. 将本批生成的 `report.md`、`proposals.json`、新的 `active_clusters.json` 以及待导出的 `global_exports.jsonl` **全部写入隔离暂存目录 `<bucket>/staging/<run_id>/`** 并 `fsync`（该目录对 `GET /v1/findings/triage` 等对外查询接口完全不可见）。
     2. 在写封条前最后一次复核磁盘 `cursor.json == batch.ExpectedCursor`，且当前 `findings.jsonl` 的首行 ID 仍等于 `batch.FirstRecordID`、`currentFileSize >= batch.NextOffset`。
     3. **封板前中止语义**：在原子生成 `pending_commit.json` **之前**发生的任何错误（LLM 报错、上下文取消、磁盘写暂存失败、或治理期间账本被人为轮转清空导致代际复核不通过），直接在 `defer` 中 `os.RemoveAll(<bucket>/staging/<run_id>)` 返回错误——此时 `triage/`、`_global_invariants.jsonl`、`active_clusters.json`、`cursor.json` **四处正式状态 100% 分毫未动**。
   - **阶段二：原子封板与幂等前滚发布（Post-Seal Roll-Forward — 中断必沿原 `run_id` 幂等续交）**
     1. **唯一原子提交点**：计算新游标 `newCursor`（`FirstRecordID: batch.FirstRecordID, ByteOffset: batch.NextOffset`；`Rotated` 时 `ProcessedRecords` 归零重计），将 `{run_id, batch_id, target_head, new_cursor, advance_cursor: batch.NextOffset > batch.StartOffset || batch.Rotated}` 写入 `pending_commit.json.<pid>.tmp`（`fsync`）并 `os.Rename` 为 `<bucket>/pending_commit.json`。**封条一旦落盘，本次批次即视为已提交**（只读查询 API 若看到 `pending_commit.json` 存在，直接以 `pending_commit.new_cursor` 作为有效消费水位线，对外消除“已发布结果与旧游标并存”的撕裂窗口）。
     2. **`ApplyPendingCommitLocked(pc)` 五步幂等发布（暂存区只读保持，可任意中断重入）**：
        - **Step C1（幂等发布正式报告）**：若 `<bucket>/triage/<pc.RunID>/committed.json` 尚不存在，将 `<bucket>/staging/<pc.RunID>` 中的 `report.md` 与 `proposals.json` 写入 `<bucket>/triage/<pc.RunID>/`（通过 `.tmp` + `os.Rename` 最后落 `committed.json` 标记；只读 API 仅枚举含 `committed.json` 的报告目录，重试时若已存在则跳过，**绝不产生第二份报告目录**）；
        - **Step C2（幂等全局导出）**：若暂存区含 `global_exports.jsonl`，持 `_global_invariants.lock` 按 `source_finding_id` 查重追加至 `_global_invariants.jsonl`（重试时已导出的 ID 自动跳过）；
        - **Step C3（幂等更新活跃簇）**：从暂存区读取 `active_clusters.json` 写入 `<bucket>/active_clusters.json.<pid>.tmp` 并 `os.Rename` 覆盖 `<bucket>/active_clusters.json`（不移走暂存区源文件，保证后续重试仍可重入）；
        - **Step C4（幂等更新游标）**：若 `pc.AdvanceCursor` 为真，通过 `tmp + os.Rename` 将 `pc.NewCursor` 写入 `<bucket>/cursor.json`（若封板后账本又被轮转，下一轮 `ReadPending` 会依据 `pc.NewCursor.FirstRecordID` 正常识别新一轮代际变更）；
        - **Step C5（先删封条、后清暂存）**：**先执行 `os.Remove(<bucket>/pending_commit.json)`**（标志本次提交彻底完结），**再执行 `os.RemoveAll(<bucket>/staging/<pc.RunID>)`**（若两步之间崩溃，无封条对应的孤儿 `staging/*` 目录在下次获取 `triage.lock` 时自动清扫），最后异步发送一次 `EventFindingsTriaged`。若恢复完后无新的待治理增量，本次 `Triage` 直接返回已恢复的原 `pc.RunID` 报告，不启动空分析。

---

## 6. 按项目集中处理闭环（L4 `Batch Triage, Active Re-verify & Contrastive Probe`）

### 6.1 触发条件（覆盖增量记录、存量 `active` 跨提交复验与未完结封条续交）

某项目满足以下**任一条件**即具备有效治理工作（两者均不满足且无 `pending_commit.json`、未传 `--force` 时零 Token 直接跳过）：
1. **存在未完结提交封条**：`<bucket>/pending_commit.json` 存在（正式运行进入后零 LLM 消耗直接完成幂等续交）；
2. **存在未消费新增记录**：`findings.jsonl` 在有效游标 `ByteOffset` 之后有新增完整行，或发生了代际轮转；
3. **存在待复验存量活跃簇（`R2-M1`）**：`<bucket>/active_clusters.json` 非空，且项目当前已提交 `HEAD` SHA 与 `active_clusters.json` 的 `last_checked_head` 不同。

### 6.2 四阶段集中治理流水线

```text
[获取 triage.lock]
  ├─ 若 DryRun == false 且存在 pending_commit.json → 先执行 ApplyPendingCommitLocked 沿原 run_id 补完上次提交
  └─ ReadPending 读取增量批次 + 加载 active_clusters.json（无待办且非 --force 则释放锁退出）
       │
       ▼
  Stage 1: 锁定 target_head 与分离只读检出树 (R1-M2)
  • 解析项目当前已提交 HEAD SHA 记为 target_head（非 Git 仓降级为只读目录扫描，禁用 resolved_upstream 与 verify）
  • 通过 git worktree add --detach <bucket>/triage_view <target_head> 创建干净只读快照（defer 强制清理）
  • 对比业务目录 git status --porcelain 记录 dirty_files 集合（仅作未提交提示标签）
       │
       ▼
  Stage 2: 增量 + 存量联合聚类与 target_head 源码实证核查 (只读 Triage Agent, 锚定 triage_view)
  • 将本批新记录与 active_clusters 按同一根因合并聚类（按唯一 source_finding_ids 集合去重计数）
  • 在干净的 triage_view (target_head) 上实地核查源码：
      - target_head 已提交树中确已修复 → 标记 status: "resolved_upstream"（存量 active 簇在此自动销账）
      - target_head 仍存在缺陷、但业务工作区 dirty_files 修改了该文件 → 保留 status: "active"，
        标注 workdir_has_uncommitted_edits: true
      - 误报或一次性外部抖动 → 标记 status: "dismissed" 附证据说明
  • 拉取 gh issue list --state open 查重，关联已有在案 Issue 编号
       │
       ▼
  Stage 3: 候选方案生成 (Propose) 与目标用例级双臂对照验证 (Contrastive Probe, R1-M3)
  • 生成候选提案（project_domain → Issue 提案 / 按需 .deepai/skills / .dwf.js 草案；agent_invariant → 待导出项）
  • 若含 .dwf.js 草案 → 调用 workflow.ValidateFile 静态校验（失败降为 unverified_draft）
  • 若开启 --mode verify 且 DryRun == false，在独立验证 worktree 执行试修，强制通过【目标用例级四重对照门禁】：
      1. [同名目标用例双侧实跑]：声明 repro_spec{command, target_test_name, expected_fail_pattern}，
         断言 Baseline (target_head + 仅复现测试 hunk) 与 Patched (target_head + 测试 + 修复 hunk) 两侧均编译成功
         并**实际运行了 target_test_name**（依赖失败、编译报错、超时或 0 tests run 一律判 probe_inconclusive）；
      2. [Baseline 命中预期缺陷失败 (Red)]：Baseline 侧 target_test_name 明确失败且输出匹配 expected_fail_pattern；
      3. [Patched 消除失败且回归全绿 (Green)]：Patched 侧 target_test_name 通过且受影响包回归套件全绿；
      4. [严格降级]：1~3 任一未满足一律自动降级为 issue_proposal。
       │
       ▼
  Stage 4: [--dry-run 零副作用分界门 (R2-H2)] 与两阶段暂存幂等提交 (R3-H1)
  • 若 DryRun == true：
      清理临时 triage_view 后直接返回内存预览 TriageReport（零 staging 残留、零封条、零正式写入、零游标变更）！
  • 若 DryRun == false：
      1. 全部产物先写入隔离暂存区 <bucket>/staging/<run_id>/ 并 fsync（期间失败直接删 staging，正式区零改动）；
      2. 复核磁盘 cursor.json == batch.ExpectedCursor 且 findings.jsonl 代际与长度有效（不符则删 staging 干净报错）；
      3. 原子写入 <bucket>/pending_commit.json 封条；
      4. 调用 ApplyPendingCommitLocked(pc) 幂等执行 C1(提升 triage/<run_id>) → C2(全局导出) → C3(active_clusters)
         → C4(cursor.json) → C5(删除封条并广播 EventFindingsTriaged)。
```

> **安全红线**：集中治理引擎严格执行 **Human-in-the-Loop 审阅交付**——不向业务项目主工作区或 `main` 分支执行任何写入、`git commit` 或 `git push`，也不自动刷 GitHub Issues；所有通过四重双臂对照验证的 `verified_patch` 分支、去重后的 `issue_proposal` 正文与新增 Skill/Workflow 草案均收敛于治理报告中，由开发者确认后一键采纳。

---

## 7. 接口契约：HTTP API、CLI 与可观测性

### 7.1 HTTP API（挂载于 `internal/bot/server.go`，继承 Token 与 RBAC）

| 方法与路径 | 权限要求 | 说明 |
|---|---|---|
| `GET /v1/findings/projects` | Read (`GET`) | 列出所有工作区的 Findings 统计（总条数、基于有效游标的未消费记录数、存量 `active` 簇数、`HEAD` 是否领先 `last_checked_head`、锁状态、最近已正式提交报告） |
| `GET /v1/findings?work_dir=<path>&status=pending\|all&limit=100` | Read (`GET`) | 按项目分页读取原始 `findings.jsonl` 记录（若存在 `pending_commit.json` 则以其 `new_cursor` 判定 `pending`，消除中间态撕裂） |
| `POST /v1/findings` | Write (`CanWrite`) | 显式补录一条项目问题（`<= 8 KiB`，经 `ingestCh` 完整原文脱敏后落盘，返回 `202 Accepted`） |
| `POST /v1/findings/triage` | Write (`CanWrite`) | 对指定 `work_dir` 启动集中治理（支持 `{"dry_run": true, "mode": "report\|verify"}`；`triage.lock` 占用时返回 `409 Conflict`） |
| `GET /v1/findings/triage?work_dir=<path>` | Read (`GET`) | 仅列出该项目已正式发布的 `<bucket>/triage/<run_id>/` 报告与 `active_clusters.json`（隔离暂存区 `staging/` 绝不暴露） |

### 7.2 CLI 子命令（`cmd/deepai-app/findings_cmd.go`）

```bash
deepai-app findings status                         # 汇总所有项目的未消费记录数、存量 active 簇数、游标与锁/封条状态
deepai-app findings list [-w ~/github.com/proj]    # 查看指定项目未处理的原始发现流水与存量 active 簇（支持 --all / --json）
deepai-app findings add [-w ~/github.com/proj] "描述" # 手动随手记一条问题入当前项目池（退出前排空确保落盘）
deepai-app findings triage [-w ~/github.com/proj]  # 获取 triage.lock（优先幂等续交未完结封条）并运行集中治理（--dry-run / --mode verify）
```

### 7.3 Prometheus `/metrics` 新增指标（`internal/bot/metrics.go`）

- `deepai_findings_recorded_total{channel="hard_signal|observer|manual", axis="project_domain|agent_invariant"}`
- `deepai_findings_dropped_total{reason="ingest_budget_exceeded|ingest_queue_full|observer_queue_full|rate_limited|secret_store_err|write_error"}`
- `deepai_findings_ingest_inflight_bytes`（实时反映采集队列在途保留内存字节数，硬上限 `32 MiB`）
- `deepai_findings_observer_runs_total{status="ok|empty|error"}`
- `deepai_findings_triage_runs_total{status="ok|dry_run|recovered|busy|error"}`
- `deepai_findings_pending_records{project="<slug>"}`
- `deepai_findings_active_clusters{project="<slug>"}`

---

## 8. 分阶段实施计划与子任务拆解（供评审后建 Issue）

待本设计 PR 评审通过并合入后，创建 **1 个 Master Tracking Issue** 与以下 **5 个边界正交、可独立回归测试的子任务 Issue** 按序推进：

### Task 1：项目分桶存储层、完整原文脱敏裁剪管道、轮转安全游标与两阶段暂存提交器（`internal/findings` 基础层）
- **涉及文件**：`internal/findings/types.go`、`internal/findings/spool.go`、`internal/findings/spool_test.go`
- **实施要点**：
  1. 实现项目路径规范化、Swarm / Workflow Worktree 反向溯源（`ResolveProjectDir`）及 `<slug>-<hash8>` 分桶目录管理；
  2. 实现后台带 `500ms` 超时与 `5s` TTL 的 `git status --porcelain=v2 --branch -uno` 快照读取；
  3. 实现先 `ScrubFullText`（`SecretStore` 明文降序替换 + 控制字符剥离 + 凭据正则掩码）后 `CropSanitizedText`（不切裂 `[REDACTED:...]`，对 `OmittedIncomplete` 整段渲染省略提示）的两步管道；
  4. 实现无锁 `Spool.Append`、`AcquireTriageLock`、分离 `ExpectedCursor` 与 `StartOffset` 的 `ReadPending`、以及 **`StageCommit` + `pending_commit.json` 封条 + `ApplyPendingCommitLocked` 幂等前滚提交器**（含封条存在时的有效游标读取视图）。
- **可证伪验收标准**：
  - `go test -race ./internal/findings -run TestSpool` 100% 通过：
    - **并发追加无撕裂**：20 并发 Goroutine 在持有 `triage.lock` 期间同时 `Append`，零阻塞、零行撕裂；
    - **处理中追加不漏单（`R1-H2`）**：`ReadPending` 读出批次 `A` 后并发 `Append` 记录 `B`，提交后游标等于 `A.NextOffset`，下次 `ReadPending` 完整返回 `B`；
    - **账本轮转重建首次提交成功（`R2-H1`）**：旧游标推进至 `1000`（首行 ID `fnd_A`）后替换为首行 ID `fnd_B` 的新账本，分别覆盖 `< 1000`（`600B`）与 `> 1000`（`1500B`）两种情况，断言首次提交成功、累计计数归零重计、下次读取零重复；
    - **跨裁剪边界凭据零残片泄漏（`R1-H4`）**：在 `4 KiB` 字符串第 `2035..2075` 字节放置合成密钥，经 `ScrubFullText` → `CropSanitizedText(2048)` 后零残片；
    - **两阶段封板前中止与封板后中断幂等续交（`R3-H1`）**：① 封板前账本被轮转清空 → 断言暂存区自动清理，四类正式文件零改动；② 封板落盘后注入 Step C4（`cursor.json` 替换）失败 → 断言对外有效游标已无撕裂，随后恢复并调用 `ResumePendingCommitLocked` 断言**沿用同一 `run_id` 补完 `cursor.json`**，`triage/` 下仅存在唯一一份 `<run_id>` 报告且 `_global_invariants.jsonl` 零重复导出。

### Task 2：窄字段投影有界内存摄入通道、全派生链路（含 `TriggerChain`）防递归与硬信号采集（L1 + 通道 A）
- **涉及文件**：`go.mod`（同步 `deepai` 版本）、`internal/store/store.go`、`internal/bot/agentruntime.go`、`internal/bot/runtime.go`、`internal/bot/queue.go`、`internal/bot/manager.go`、`internal/bot/swarm_bridge.go`、`internal/swarm/board.go`、`internal/swarm/manager.go`、`internal/swarm/tools.go`、`internal/bot/workflow_bridge.go`、`internal/wfsvc/manager.go`、`internal/wfsvc/tools.go`、`internal/schedule/types.go`、`internal/schedule/store_sqlite.go`、`internal/schedule/service.go`、`internal/schedule/automation.go`、`internal/schedule/tool.go`、`internal/bot/schedule.go`、`internal/findings/tap.go`、`internal/findings/tap_test.go`
- **实施要点**：
  1. 在 `agentConversation.RunTurn` 挂载 `turnMetricsCollector` 回传 `[]agent.ToolResultMetric`；
  2. 按 §4.5 矩阵补齐全部派生跃点持久化 `DisableFindings`（含 `triggerDownstreamChainsLocked` 子 `Run` 继承与 `ScheduleDispatcher.Fire` 消费 `run.DisableFindings`、3 处 `EnsureSwarm` + `WakeCoordinator`、3 处 `wfsvc.StartRun`）；
  3. 实现 `Tap` 前置容量/在途字节原子预算检查（`maxIngestInflightBytes = 32 MiB`，`ingestCh cap = 256`）与窄值类型 `StepSample` 投影提取（不克隆 `models.Message`，剥离 `Images`/`ThinkingBlocks`/成功工具大输出，单字段 `<= 32 KiB`、单信封 `<= 128 KiB` / `<= 32` 步，超预算整字段舍弃正文保留状态标量），以及后台 Ingest Worker 通道 A 硬信号落盘。
- **可证伪验收标准**：
  - `go test -race ./internal/findings ./internal/bot/... ./internal/schedule/... ./internal/wfsvc/...` 全部通过：
    - **慢盘零阻塞前台证明（`R1-H1`）**：阻塞 `Spool` 写入器并触发工具失败，断言释放写入器前已收到 `EventTurnEnd` 且 `turn.Done()` 已关闭；
    - **慢消费者下的总内存硬上限与满载零分配证明（`R3-M1`）**：阻塞后台 Ingest Worker，向 `Tap.OnTurnSettled` 连续灌入 `600` 个回合（每回合含 20 条内容彼此独立的 `16 KiB` 失败工具消息 + `2 MiB` `MessageImage` + `64 KiB` `ThinkingBlocks` + `128 KiB` 成功 `read_file` 输出），断言：① 信封内 `Images`/`ThinkingBlocks`/成功工具正文保留字节为 `0`；② 单信封 `RetainedBytes <= 128 KiB`，全局 `inflightBytes` 严格 `<= 32 MiB`；③ 预算/队列满后的后续调用不保留任何消息引用且快速丢弃计数准确递增；④ 超预算被整段舍弃错误正文的回合，通道 A 仍能凭工具状态标量准确落盘 `tool_error_chain`；
    - **Workflow 全终态覆盖（`R1-M1`）** 与 **全派生链路（含 `TriggerChain`）防递归证明（`R1-H3`）** 全部通过。

### Task 3：前置完整脱敏异步语义观察员队列与模型信任边界（L2 通道 B）
- **涉及文件**：`internal/findings/observer.go`、`internal/findings/observer_test.go`
- **实施要点**：
  1. 消费 Ingest Worker 已完成完整原文 Stage-0 脱敏与安全裁剪的 `ObserveJob`（`SecretStore` 故障时 Fail-Closed 不投递 `observerCh`；`OmittedIncomplete` 字段已整段替换为省略提示）；
  2. 实现三类高信息密度唤醒门控、`cap=128` 满载即弃队列、`6 次/分钟` 令牌桶限流、`cfg.Models` 受信模型校验（默认同源复用当前回合模型别名）与 `<untrusted_trajectory_data>` 定界隔离；
  3. 观察员输出经 Stage-1 二次清洗后追加至 `Spool`，空数组零落盘。
- **可证伪验收标准**：
  - `go test -race ./internal/findings -run TestObserver` 通过：覆盖跨 `2 KiB` 裁剪边界合成密钥请求体与落盘账本双零残片泄漏（`R1-H4`）、`Offloaded`/超预算字段零残缺片段外发、顺畅回合零 LLM 调用、`SecretStore` 报错时 Fail-Closed 零外部调用。

### Task 4：按项目集中治理引擎、`--dry-run` 零副作用、存量复验、四重双臂对照与两阶段幂等发布（L4 `Triage`）
- **涉及文件**：`internal/findings/triage.go`、`internal/findings/triage_test.go`
- **实施要点**：
  1. 治理入口获取 `triage.lock`；若 `!DryRun` 且存在 `pending_commit.json` 先调用 `ApplyPendingCommitLocked` 沿用原 `run_id` 幂等续交；读取 `PendingBatch` 与 `active_clusters.json` 判定触发条件；锁定 `target_head` 创建 `triage_view` 只读快照（`defer` 清理）；
  2. 只读 Triage Agent 锚定 `triage_view`（`DisableFindings: true`）联合新记录与存量 `active_clusters` 聚类、核查 `target_head` 源码与 `gh issue list`；
  3. 实现 `--mode verify` 下的目标用例级四重双臂对照 Probe 门禁（`repro_spec` 双侧实跑同名测试 + 基线命中预期失败 + 补丁通过且回归全绿，否则降级 `issue_proposal`）；
  4. 实现 `--dry-run` 零持久化分界门，以及正式运行的 `staging/<run_id>/` → 代际复核 → `pending_commit.json` 封板 → 四步幂等发布闭环。
- **可证伪验收标准**：
  - `go test -race ./internal/findings -run TestTriage` 通过：
    - **`--dry-run` 零副作用证明（`R2-H2`）**：预演后正式区、游标、暂存区与封条均零残留，随后正式运行完整消费原批次；
    - **提交前失败零泄漏 + 提交中断单次发布证明（`R3-H1`）**：① 注入 Stage 3 错误或封板前账本轮转 → 断言 `triage/`、`_global_invariants.jsonl`、`active_clusters.json`、`cursor.json` 全无写入；② 封板后注入 Step C4（`cursor.json` 替换）失败，检查对外有效游标一致，随后重启重试 `Triage`，断言**不重跑分析 LLM、沿用原 `run_id` 完成提交，同一批次在 `triage/` 与 `_global_invariants.jsonl` 中严格只发布一次**；
    - **未提交修改保留 + 提交后无新记录自动复验销账证明（`R1-M2` + `R2-M1`）** 与 **四重双臂对照防伪证明（`R1-M3`）** 全部通过。

### Task 5：CLI 子命令、HTTP REST 接口与 Web 工作台项目问题池抽屉
- **涉及文件**：`cmd/deepai-app/findings_cmd.go`、`cmd/deepai-app/serve.go`、`cmd/deepai-app/runtime.go`、`internal/bot/findings_bridge.go`、`internal/bot/protocol.go`、`internal/bot/server.go`、`internal/bot/web/index.html`、`internal/bot/web/app.js`、`internal/bot/web/styles.css` 及对应 HTTP 集成单测
- **实施要点**：
  1. 接入 `deepai-app serve` 启停生命周期（启动时后台检查并续交遗留 `pending_commit.json`；关闭时在 `mgr.Close` 之后调用 `findingsSvc.Close` 排空队列，`--ephemeral` 跳过）；
  2. 实现 `deepai-app findings status|list|add|triage` CLI 与 `/v1/findings/*` HTTP 路由（只暴露已提交的 `triage/<run_id>/`，绝不暴露 `staging/`；`triage.lock` 冲突返回 `409 Conflict`）；
  3. Web 工作台左栏工作区展示待处理徽章、消息气泡增加「📌 记入项目问题池」按钮、支持打开项目 Findings 抽屉审阅流水与治理提案。
- **可证伪验收标准**：
  - `go vet ./... && go test -race ./...` 全仓通过；新增 `findings_http_test.go` 覆盖只读 Token `403` 拦截、并发 Triage `409 Conflict`、`staging/` 未完结目录不可见性、`dry_run: true` 预览零副作用与跨工作区隔离。

---

## 9. 评审修订记录

### 9.1 初审修订（v1 → v2，提交 `72dcbf1`）

| 评审编号 | 严重度 | 初审指出的缺陷 | 修订方案 |
|---|---|---|---|
| **R1-H1** | High | 通道 A 硬信号在结算回调内同步执行 Git 快照与文件追加，慢盘会拖延 `TurnEnd` | 四个结算回调改为纯内存非阻塞投递后台 `ingestCh`；Git 快照、脱敏、通道 A 落盘全部移至后台 Worker |
| **R1-H2** | High | 按实时 EOF 推进游标漏单、并发治理逆序回退、全局导出中断重试重复 | 引入跨进程 `triage.lock`（不锁 `Append`）、定界批次 `NextOffset` 提交及 `_global_invariants.jsonl` 按 `source_finding_id` 幂等导出 |
| **R1-H3** | High | `DisableFindings` 仅在入口传参，派生执行丢失治理标记 | 升级为跨跃点持久化实体属性（v2 覆盖队列、Swarm、普通 Schedule 与 Workflow；链式 Schedule 在 v3 补齐） |
| **R1-H4** | High | 观察员请求早于脱敏，跨服务商外发存在凭据泄漏风险 | 在后台组装观察员请求前增加 Stage-0 脱敏并收敛模型信任边界（跨截断边界问题在 v3 闭环） |
| **R1-M1** | Medium | Workflow 失败枚举写 `failed/stalled`，遗漏 `OutcomeError` 等真实枚举 | 对齐 `pkg/workflow/runstore.go:19-28` 与 `wfsvc/manager.go:959-965`，精确匹配 `{OutcomeError, OutcomeStalled, OutcomeTimeout, OutcomeMemory}` |
| **R1-M2** | Medium | 直接读脏工作区会把未提交修改误判为 `resolved_upstream` | 离线 Triage 锁定 `target_head` 并通过 `git worktree add --detach` 在干净只读视图核实 `resolved_upstream` |
| **R1-M3** | Medium | Probe 门禁只验补丁后单测全绿，缺少基线失败对照 | 引入基线 Red → 补丁 Green 双臂对照（目标用例实跑校验在 v3 进一步收紧） |

### 9.2 第 2 轮复审修订（v2 → v3，提交 `871f734`）

| 评审编号 | 严重度 | 复审指出的缺陷 | 修订方案 |
|---|---|---|---|
| **R2-H1** | High | 账本轮转后 `StartOffset = 0` 与磁盘旧游标 CAS 比较冲突，永远无法提交 | 在 `PendingBatch` 分离读前磁盘快照 `ExpectedCursor`（用于 CAS）与实际读取起点 `StartOffset`（轮转时为 `0`），轮转时重置累计计数 |
| **R2-H2** | High | v2 误删 `--dry-run` 不推进游标约束 | 设立 `--dry-run` 零持久化分界门，预演跳过全部持久化步骤 |
| **R1-H3 (续)** | High | 遗漏 `triggerDownstreamChainsLocked` 链式子 `Run` 继承 | 链式子 `Run` 强制继承 `upstream.DisableFindings \|\| ds.Options.DisableFindings`，`Fire` 统一消费 `run.DisableFindings` |
| **R1-H4 (续)** | High | 前台 `2 KiB` 预截断切裂跨边界密钥导致字面量匹配失效 | 取消脱敏前字节截断，后台先 `ScrubFullText` 完整脱敏再 `CropSanitizedText` 裁剪，残缺字段整段舍弃 |
| **R2-M1** | Medium | 存量 `active` 记录在仅 `git commit` 无新 Finding 时缺复验入口 | 新增 `active_clusters.json`（含 `last_checked_head`），`HEAD` 推进时自动触发存量复验销账 |
| **R1-M3 (续)** | Medium | 任意非零退出码误充当基线复现 | 收紧为目标用例级四重对照门禁（`repro_spec` 双侧实跑同名用例 + 基线命中预期失败 + 补丁通过） |

### 9.3 第 3 轮复审修订（v3 → v4）

| 评审编号 | 严重度 | 第 3 轮复审指出的缺陷 | v4 定稿闭环方案与对应章节 |
|---|---|---|---|
| **R3-H1** | High | 多文件正式写入（报告、全局导出、活跃簇）发生在最后一步游标 CAS 之前；若 Step 4.4 失败，已发布产物与旧游标并存，重试还会生成重复报告，且“任意失败零写入”承诺与多文件非原子现实冲突 | 修正 §0 #2、§5.4、§6.2 Stage 4 与 §8 Task 1/4：明确区分 **预演（零写入）**、**封板前失败（仅写隔离 `staging/<run_id>/`，复核代际/游标失败或报错时整目录删除，正式区 100% 零改动）** 与 **封板后中断（原子落盘 `pending_commit.json` 封条后即进入必达前滚态，读取侧以封条 `new_cursor` 消除中间态撕裂，重启或重试在 `triage.lock` 下优先沿用原 `run_id` 幂等补完 C1~C5，保证同一批次严格只发布一次）** |
| **R3-M1** | Medium | `slices.Clone([]models.Message)` 仍复制大结构体并保留 `Images`、`ThinkingBlocks`、`Data` map 与成功工具大输出；单字段 `256 KiB` 上限无法约束 `512` 队列总内存（极端可达 GiB 级），且队列已满时仍先分配克隆 | 修正 §0 #1、§2 F2、§4.1、§7.3 与 §8 Task 2：① 入队前先做容量（`cap=256`）与全局在途字节原子计数器（`maxIngestInflightBytes = 32 MiB`）预检，满载 **0 分配立即返回**；② **绝不克隆 `models.Message`**，仅投影提取窄值类型 `StepSample`（彻底剥离 `Images`/`ThinkingBlocks`/`Data`/`Metadata` 及成功工具正文输出，仅提取白名单标量参数键与失败工具错误文本）；③ 施加单字段 `<= 32 KiB`、单信封 `<= 128 KiB` / `<= 32` 步硬预算，超预算**整字段舍弃正文但保留工具状态标量**（兼顾 `R1-H4` 绝不腰斩凭据与通道 A 准确入账），Task 2 补齐慢消费者内存预算硬单测 |
