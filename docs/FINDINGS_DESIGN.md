# Project Findings：`deepai-app` 旁路问题发现与按项目集中治理架构设计（供评审）

> 状态：**草案 v3（已全量响应 PR #1 初审 `R1-*` 与复审 `R2-*` 全部意见，见 §9「评审修订记录」）**。日期 2026-12-26。
> 目标：借鉴 `google-research/harness2`（*Harness²: Recursive Agent Harnessing for an Open World*，arXiv:2610.14224）的双层解耦与行为反差对照经验，在 `deepai-app` 日常多项目使用过程中，以**前台绝对零阻塞、零上下文税、写时零去重**的方式旁路捕获项目缺陷与 Agent 执行摩擦，**按项目（Workspace）分组追加沉淀**，并在后续按项目统一聚类、基线-补丁双臂对照验证（Contrastive Probe）与分流落地。
> 前置与参照：`deepai-app` 多工作区与会话运行时（`internal/bot`）、异构蜂群编排（`internal/swarm`）、脚本化工作流服务（`internal/wfsvc` 及 `deepai` 主仓 `pkg/workflow` / `docs/WORKFLOW_DESIGN.md`）、定时任务与链式触发服务（`internal/schedule`）、异步后台队列与安全扫描（`internal/memory/queue.go`、`internal/memory/security.go`、`internal/bot/training.go`）、以及引擎自进化水位线机制（`millken/deepai-eval` `internal/evalcmd/evolve.go`）。
> 不在本文范围：在线热路径自动改写系统提示词、未经人工确认静默向业务主分支提交/推送代码、写入阶段实时跨会话向量查重。

---

## 0. 结论（一句话）

新增高内聚的 `internal/findings` 包，并在 `deepai-app` 的四个结算边界（Chat Turn、Swarm 事件、Workflow 完结、Schedule 运行完结）挂载**纯内存零截断句柄引用拷贝 + 非阻塞入队**的旁路探针（`Tap`）：所有 Git 快照、**完整原文前置脱敏后再裁剪**、**零 Token 硬摩擦信号落盘（通道 A）**与**高价值行为反差触发的异步轻量观察员（通道 B）**均在后台独立 Worker 中执行，按归一化宿主项目路径只追加写入 `~/.deepai/app/findings/<project_id>/findings.jsonl`；集中处理阶段通过跨进程项目级互斥锁（`triage.lock`，不锁 `Append`）、分离 `ExpectedCursor` 与 `StartOffset` 的定界批次游标（兼容账本轮转重建）以及 `active_clusters.json` 跨提交跟踪清单，基于固定提交快照（`target_head`）完成**时效淘汰 → 同源聚类 → 双轴分流 → 目标用例级红绿双臂对照验证（Contrastive Probe） → 审阅报告交付**（`--dry-run` 严格零持久化副作用）。

五条核心不变量：

1. **前台回调纯内存非阻塞（Zero-I/O & Zero-PreSlice Hot Path）**：四个结算回调线程内**严禁执行任何磁盘读写、文件锁、`git` 子进程或正则扫描**，仅拷贝不可变 Go 字符串切片头与指标副本并非阻塞 `select` 入队（满载立即丢弃并计入 `/metrics`），确保慢盘、Git 锁竞争或外部 LLM 超时对 `TurnEnd` 与 SSE/WS 推流**零延迟影响**（`R1-H1`）。
2. **写时无锁纯追加、轮转安全的定界游标与 `--dry-run` 零副作用**：在线写入仅做单次 `O_APPEND`；离线集中治理按项目加 `triage.lock` 跨进程串行化（绝不阻塞在线 `Append`）。`PendingBatch` 严格区分读前磁盘游标快照 `ExpectedCursor`（用于 CAS）与实际读取起点 `StartOffset`（轮转时为 `0`），仅在正式运行（`!DryRun`）全部落盘成功后将游标推进至本批最后完整行末尾 `NextOffset`；**`--dry-run`、取消或中途报错绝不导出全局账本、绝不改写 `active_clusters.json`、绝不推进 `cursor.json`**（`R1-H2`、`R2-H1`、`R2-H2`）。
3. **先完整原文脱敏再裁剪 + 零业务工作区污染**：所有落盘账本、游标、活跃簇清单与临时检出视图均位于 `~/.deepai/app/findings/` 下，绝不污染业务仓 `git status`。前台采集绝不在脱敏前按固定字节切碎字符串（防止跨截断边界切裂凭据导致字面量匹配失效）；后台 Ingest Worker **先对完整原始字段执行 `SecretStore` 明文字面量替换与正则清洗，再裁剪至提示词/落盘长度预算**，对已被外部截断/卸载且无法恢复完整原文的字段保守整段舍弃（`R1-H4`）。
4. **全派生链路（含 Schedule 链式触发）持久化防自激递归**：治理标记 `DisableFindings: true` 持久化贯穿 `sessions`、`QueuedMessage`、`SwarmState`（含盘中建群与 `WakeCoordinator`）、`schedule.Options` → `schedule.Run`（含 **`TriggerChain` 下游子 `Run` 继承 `upstream.DisableFindings`**）及 `wfsvc.RunView`（含会话内 `workflow_run` 工具 `ctx` 继承），四个 `Tap` 统一短路（`R1-H3`）。
5. **固定 `target_head` 判时效、`active` 跨提交复验与目标用例级双臂对照验证**：时效淘汰严格针对本批锁定的已提交树 `target_head` 分离只读视图，并维护 `active_clusters.json` 支持无新增 Finding 时的后续提交自动复验销账（`R1-M2`、`R2-M1`）；`--mode verify` 要求**同一命名复现用例在两侧均实际执行**，且基线 `target_head` 命中预期用例失败证据（非编译/依赖/超时等环境错误）、补丁树消除该失败并通过回归单测，否则一律降级为 `issue_proposal`（`R1-M3`）。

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

本设计建立在对 `millken/deepai-bot`（模块 `github.com/millken/deepai-app`）及 `millken/deepai` 当前源码逐行核实的 10 条事实之上：

| # | 代码事实 | 源码位置 | 对架构设计的约束与决策 |
|---|---|---|---|
| **F1** | **全局事件总线 `m.global` 不承载工具级与插话明细，且慢消费者会被直接断开**：`m.global`（`m.SubscribeAll`）仅发布 `session_created/deleted`、`turn_start/end`、`schedule_*`、`bot_*`、`swarm_*`、`workflow_*`；回合内的 `tool_call_end`、`steer_applied`、`compact`、`error` **仅发往单会话 `s.bus`**，且 `translateAgentEvent` 已将 `te.Result = nil` 置空。此外 `bus.publish` 在订阅者 `1024` 缓冲满时直接调用 `s.closeLocked(true)` 断开订阅 | `internal/bot/manager.go:1296,1418-1444,1593-1598`、`internal/bot/agentruntime.go:504-519`、`internal/bot/bus.go:17,95-101` | **不走 `m.SubscribeAll` 反向拼装轨迹**：直接在四个结算锚点调用纯内存非阻塞 `Tap` 接口，浅拷贝不可变消息切片头投入后台 `ingestCh`（`R1-H1`） |
| **F2** | **`deepai-app` 尚未挂载 `AgentConfig.Metrics`**：`agentConversation.RunTurn` 构造 `agent.New(agent.AgentConfig{...})` 时未传 `Metrics` 字段（为 `nil`），导致 `deepai` 核心已有的 `TurnMetrics` / `ToolResultMetric`（含 `Status:"failed"`、`Offloaded`、`DurationMs`、`run_code` 的 `Outcome: ok\|error\|timeout\|call_limit\|memory\|cancelled`）在 `deepai-app` 中被丢弃 | `internal/bot/agentruntime.go:286-312`、`../deepai/pkg/agent/metrics.go:49-93` | 在 `agentConversation.RunTurn` 内注入回合级内存收集器 `turnMetricsCollector`（实现 `agent.MetricsSink`），随 `TurnOutput` 一并返回给 `runTurn` |
| **F3** | **多工作区路径已有统一归一化实现，Swarm 与 Workflow 均保留宿主项目根路径**：工作区通过 `canonicalDir`（`~` 展开 + `Abs` + `EvalSymlinks` + `Clean`）归一化；Swarm 即使为 `coder` 创建 `~/.deepai/app/worktrees/<swarm_id>/<member>`，`SwarmState.WorkDir` 仍记录宿主项目根路径；`wfsvc.RunView.WorkDir` 同样记录宿主项目根路径 | `internal/bot/workspaces.go:14-35`、`internal/swarm/board.go:70-73,203`、`internal/swarm/worktree.go:78`、`internal/wfsvc/manager.go:118` | 后台 Ingest Worker 统一通过 `ResolveProjectDir` 还原宿主项目根路径（Swarm 取 `SwarmState.WorkDir`，Workflow 剥离 `/.worktrees/<name>`），确保四平面问题 100% 落入同一项目桶 |
| **F4** | **多条派生执行路径会重建 `SendOptions` 或跨任务派生子 `Run`（防递归断链隐患）**：① 队列出队 `startNextQueued` 重建 `SendOptions`，未消费 `steer` 转入队列同理；② Swarm `WakeCoordinator` 构造全新 `SendOptions`；③ `scheduleObserver.RunChanged(run)` 持 `Service.mu` 调用且仅传 `Run`；④ **`Service.FinishRun` 内部 `triggerDownstreamChainsLocked` 会为 `TriggerChain` 下游任务创建全新的子 `Run`**；⑤ `wfsvc.finishLiveRun` 广播的是 `RunView` 快照 | `internal/bot/queue.go:45,270,303,480`、`internal/bot/manager.go:1615-1621`、`internal/bot/swarm_bridge.go:131-158,350`、`internal/swarm/tools.go:79,213`、`internal/schedule/service.go:1538,1554,1592`、`internal/schedule/automation.go:617-680`、`internal/bot/schedule.go:156,193,355,369`、`internal/wfsvc/manager.go:972`、`internal/wfsvc/tools.go:95` | **将 `DisableFindings` 做成跨跃点持久化的实体属性**，并在 `triggerDownstreamChainsLocked` 中显式执行 `child.DisableFindings = upstream.DisableFindings \|\| ds.Options.DisableFindings`，派发统一消费 `run.DisableFindings`（`R1-H3`，详见 §4.5） |
| **F5** | **Workflow 真实终态枚举为 `OutcomeError` / `OutcomeTimeout` / `OutcomeStalled` / `OutcomeMemory`，不存在 `"failed"`**：`pkg/workflow/runstore.go` 定义 `OutcomeRunning`、`OutcomeOK`、`OutcomeError`、`OutcomeCancelled`、`OutcomeTimeout`、`OutcomeStalled`、`OutcomeMemory`；且 `wfsvc/manager.go:959-965` 在 `res.Summary.RunID == ""` 分支显式赋值 `workflow.OutcomeError` | `../deepai/pkg/workflow/runstore.go:19-28`、`internal/wfsvc/manager.go:938-966` | 通道 A 严格匹配 `{OutcomeError, OutcomeStalled, OutcomeTimeout, OutcomeMemory}`，排除 `OutcomeOK`、`OutcomeRunning` 与主动 `OutcomeCancelled`（`R1-M1`） |
| **F6** | **Bot 加密密钥库与工具大输出卸载语义**：`SecretStore` 按 `botID` 存储第三方明文密钥，`training.go:rejectStoredBotSecrets` 确立了枚举非空密钥防泄漏范式；同时 `deepai` 在工具结果超 `ToolOffloadBytes` 时会将 `RoleTool.Content` 替换为卸载摘要（`ToolResultMetric.Offloaded == true`） | `internal/bot/secrets.go:38-45`、`internal/bot/training.go:40-77,390`、`internal/memory/security.go:11-69`、`../deepai/pkg/agent/metrics.go:76` | **严禁在脱敏前做字节截断**：后台 Ingest Worker 先对完整原文做 `SecretStore` 明文替换 + 正则脱敏，**脱敏完成后再裁剪**；对已卸载（`Offloaded == true`）或超 `256 KiB` 保护上限无法在内存完整脱敏的字段，整段保守舍弃不外发（`R1-H4`） |
| **F7** | **`.git/HEAD` 仅能解析提交 SHA，无法反映工作区脏状态**：直接读 `.git/HEAD` 与 refs 拿不到未暂存/未提交变更；同时业务目录 `WorkDir` 可能处于用户编辑半途的脏状态 | 标准 Git 工作区语义 | Git 快照移入后台 Ingest Worker（`git status --porcelain=v2 --branch -uno`，带 `500ms` 超时与 `5s` TTL 缓存）；离线治理判 `resolved_upstream` 时强制固定 `target_head` 并在分离只读检出树核查（`R1-M2`） |
| **F8** | **`appHomeFn` 支持无全局污染的单测隔离**：`cmd/deepai-app/runtime.go` 通过可覆盖的 `appHomeFn` 定位 `~/.deepai/app/`，避免单测过早触发 `config.Home()` 的 `sync.Once` | `cmd/deepai-app/runtime.go:85-97` | `findings.Service` 显式接收 `BaseDir string`（生产环境为 `filepath.Join(appHome(), "findings")`，单测为 `t.TempDir()`；`--ephemeral` 模式不启用） |
| **F9** | **HTTP Server 已具备 Token 鉴权与只读/管理员 RBAC 拦截**：非 `GET`/`HEAD` 请求自动校验 `p.CanWrite()`，只读 Token 无法触发状态变更 | `internal/bot/server.go:262-326` | `/v1/findings/*` 直接挂载于 `s.auth(...)` 下：只读 Token 仅可读取列表与报告，补录与触发 Triage（含 `--dry-run` 预览触发模型调用）天然要求 `CanWrite()` |
| **F10** | **`go.mod` 本地 `replace` 与版本钉死状态**：`deepai-bot/go.mod` 第 117 行 `replace github.com/millken/deepai => ../deepai`，但第 7 行 `require` 伪版本仍停在 `4c85555` | `go.mod:7,117` | 正式提交实施代码 PR 前同步升级 `github.com/millken/deepai` 依赖伪版本，确保独立编译通过 |

---

## 3. 总体架构与模块拓扑

### 3.1 四层全异步旁路数据流架构

```text
┌──────────────────────────────────────────────────────────────────────────────┐
│ [在线执行环 Execution Harness] — 零额外 Prompt、结算回调零 I/O 零预截断      │
│                                                                              │
│  ① Chat Session Turn     ② Heterogeneous Swarm     ③ Workflow     ④ Schedule │
│    (manager.runTurn)       (claude/agy/codex/deepai)  (wfsvc)       (Service)│
└───────────┬─────────────────────────┬────────────────────┬─────────────┬─────┘
            │ O(1) 浅拷贝不可变 string 引用头（超 256KiB 或已卸载字段标记整段舍弃，绝不腰斩）
            │ 非阻塞 select 投递 ingestCh (cap=512)；DisableFindings==true 入口直接短路
            ▼                         ▼                    ▼             ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│ [L1+L2A 后台摄入 Worker] (internal/findings/tap.go — 独立 Goroutine)         │
│  1. 项目路径归一化 + Worktree → 宿主 BaseDir 反向溯源                         │
│  2. 后台带超时 (500ms) + 5s TTL 缓存获取 git_head 与三态 git_dirty            │
│  3. Stage-0 完整原文前置脱敏：对未截断完整字段执行 SecretStore 明文字面量替换 │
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
│  • project.json         — 项目规范路径、slug、git remote 元信息               │
│  • findings.jsonl       — 纯追加原始账本（写时零去重、带 git_head 与证据指针）│
│  • cursor.json          — 已消费游标（FirstRecordID + ByteOffset）            │
│  • active_clusters.json — 上轮未销账 active 问题簇快照（支持后续提交自动复验）│
│  • triage.lock          — 跨进程项目级治理互斥锁（仅互斥 Triage，不锁 Append）│
└──────────────────────────────────────┬───────────────────────────────────────┘
                                       │ 获取 triage.lock → ReadPending (ExpectedCursor + [Start, Next))
                                       │ + 加载 active_clusters.json
                                       ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│ [L4 按项目集中治理闭环 Batch Triage] (internal/findings/triage.go)            │
│  1. 锁定基线 target_head：创建分离只读检出视图 triage_view/ (不读脏工作区)    │
│  2. 增量 + 存量联合复验：新记录与 active_clusters 合并聚类；仅 target_head    │
│     已修复才标 resolved_upstream 销账                                         │
│  3. [--dry-run 分界门]：若 DryRun==true，清理 triage_view 后直接返回预览报告，│
│     零全局导出、零写报告目录、零改 active_clusters.json、零推进 cursor.json！ │
│  4. 目标用例级双臂对照门禁 (Contrastive Probe)：                              │
│     • 同一命名复现用例须在两侧均真实执行：target_head 命中目标失败 (Red)，    │
│       补丁树消除失败且回归全绿 (Green)；环境错误/未跑目标用例一律降级为提案   │
│  5. 正式落盘：写 report/proposals → 幂等导出全局项 → 更新 active_clusters →   │
│     按 ExpectedCursor CAS 提交 ByteOffset = NextOffset（轮转时重置计数）      │
└──────────────────────────────────────────────────────────────────────────────┘
```

### 3.2 包与文件布局（高内聚线性组织）

遵循线性高内聚原则，不拆分碎片小文件或单实现接口，全部核心逻辑收敛在 `internal/findings` 包的 5 个文件中，外加薄桥接层：

```text
internal/findings/
  types.go       — 核心数据结构：FindingRecord、SettlementEnvelope、CursorState、PendingBatch、ActiveCluster、TriageReport、枚举常量
  spool.go       — 项目分桶 ID、Worktree 反向溯源、Git 快照缓存、完整原文脱敏与安全裁剪、O_APPEND 写入、区分 ExpectedCursor/StartOffset 的 ReadPending、triage.lock、cursor.json CAS 提交、active_clusters.json 读写与幂等全局导出
  tap.go         — Service 生命周期（Start/Close 排空）、四平面纯内存零预截断入口、后台 Ingest Worker 与通道 A 硬信号提取规则
  observer.go    — 通道 B 反差门控判定、有界异步 Worker（消费已脱敏 ObserveJob）、受信模型约束、令牌桶限流与 JSON 提取
  triage.go      — L4 按项目集中治理引擎：target_head 分离只读检出视图、增量+存量 active 联合聚类核实、`--dry-run` 零副作用短路、目标用例级双臂对照 Probe 门禁与报告落盘
internal/bot/
  findings_bridge.go — bot.Manager 结算钩子接线、四平面派生链路 DisableFindings 传递、/v1/findings/* HTTP 路由与 Prometheus 指标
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
5. **后台带超时 Git 快照缓存（`R1-M2`）**：
   - 在后台 Ingest Worker 内按 `project_dir` 维护 `5s` TTL 缓存，通过 `500ms` `context.WithTimeout` 执行 `git -C <project_dir> status --porcelain=v2 --branch --untracked-files=no`（单次调用同时拿到 `branch.oid` 即 40 位 `git_head` 与已跟踪文件脏状态 `git_dirty`）。
   - 若非 Git 仓库或 `500ms` 超时，记录 `git_head: ""` 与 `git_dirty: nil`（三态 `*bool`），绝不阻塞入账。

---

## 4. 双通道旁路发现与全链路防递归隔离（L1 + L2 详细规格）

### 4.1 前台纯内存零预截断入队契约（响应 `R1-H1` 与 `R1-H4`）

四个结算钩子（`Tap.OnTurnSettled`、`Tap.OnSwarmEvent`、`Tap.OnWorkflowFinished`、`Tap.OnScheduleFinished`）严格遵守**“四不原则”**：**不碰磁盘、不调子进程、不等待锁、不在脱敏前腰斩字符串**。

1. 首行检查信封上的 `DisableFindings` 布尔位，为 `true` 立即 `O(1)` 返回。
2. **零字节拷贝与零腰斩采集（修复 `R1-H4` 跨截断边界泄漏）**：
   - Go `string` 底层不可变：前台回调仅浅拷贝本轮新增消息切片头 `slices.Clone(out.Messages[len(history):])` 与 `[]agent.ToolResultMetric` 切片副本（仅复制 16 字节 `string` 头，零堆内存复制、零截断）。
   - **完整性与内存保护边界**：若某条工具结果已被 `deepai` 运行时卸载截断（对应 `ToolResultMetric.Offloaded == true`），或某个单字段原始字节长度超过防 OOM 安全上限（`maxRawFieldBytes = 256 KiB`），前台直接将该字段标记为 `OmittedIncomplete: true` 并置空其原文引用（**宁可整段丢弃该大字段正文、仅保留工具名与退出状态，也绝不在 `2 KiB` 等任意位置腰斩可能横跨边界的密钥字面量**）。
3. 非阻塞投递后台摄入通道 `ingestCh`（`cap = 512`）：
   ```go
   select {
   case s.ingestCh <- env:
   default:
       s.metrics.IncFindingsDropped("ingest_queue_full")
   }
   ```
4. 后台 Ingest Worker 取出 `SettlementEnvelope` 后：
   - 第一步：对所有未标记 `OmittedIncomplete` 的**完整原始字符串**执行 §5.3 Stage-0 全量脱敏（`SecretStore` 明文字面量替换 + 凭据正则掩码 + 控制字符清理）；
   - 第二步：**仅在完整原文脱敏完成之后**，按预算执行安全裁剪（单条工具参数/结果保留头尾共 `2 KiB`、`FinalOutput` 保留尾部 `4 KiB`，且裁剪点自动避开 `[REDACTED:...]` 占位符内部）；
   - 第三步：立即同步评估通道 A 硬信号并 `O_APPEND` 落盘（无需等待任何 LLM）；若同时满足通道 B 门控且 Stage-0 脱敏未发生 `SecretStore` 读库错误，再将**已脱敏且已裁剪**的 `ObserveJob` 非阻塞投递至 `observerCh`（`cap = 128`）。

### 4.2 通道 A：零 Token 确定性硬摩擦信号（`R1-M1`）

后台 Ingest Worker 对已完成脱敏与裁剪的 `SettlementEnvelope` 执行纯 Go 判定，命中即刻写入项目 `findings.jsonl`：

| 信号枚举 (`signal_kind`) | 触发条件（精确对齐运行时枚举） | 默认 `axis` | 默认 `target_hint` |
|---|---|---|---|
| `tool_error_chain` | 单 Turn 内存在 `ToolResultMetric.Status == "failed"`：若后续同工具重试成功记为“摩擦恢复链”；若至回合结束仍失败记为“未恢复工具失败” | `agent_invariant`（内置工具）或 `project_domain`（`bash` 编译/测试失败） | `tool_guidance` 或 `code_or_issue` |
| `runcode_degradation` | `ToolResultMetric.ToolName == "run_code"` 且 `Outcome` 属于 `{"call_limit", "timeout", "memory", "error"}`，且同回合后续出现 `>= 3` 次串行 `bash` 或单文件读调用 | `agent_invariant` | `global_harness` |
| `turn_abnormal_end` | `TurnSummary.Status` 为 `TurnFailed` 或 `TurnTimedOut`（排除 `CancelSource == "client"` 与 `"shutdown"`） | `agent_invariant` | `global_harness` |
| `swarm_member_alert` | Swarm 产生 `Alert`（`Kind` 为 `"error"` \| `"stall"` \| `"worktree"`，排除外部账号 `"quota"` 限额） | `project_domain` / `agent_invariant` | `workflow_guard` |
| `workflow_run_failed` | `wfsvc.RunView.Outcome` 属于 **`{workflow.OutcomeError, workflow.OutcomeStalled, workflow.OutcomeTimeout, workflow.OutcomeMemory}`**（覆盖 `RunStore` 终态及 `wfsvc/manager.go:960` 中 `Summary.RunID == ""` 的提前失败分支；排除 `OutcomeOK`、`OutcomeRunning` 与主动 `OutcomeCancelled`） | `project_domain` | `workflow_guard` |
| `schedule_run_degraded` | `schedule.Run.Status` 属于 `{schedule.RunFailed, schedule.RunTimedOut}`，或 `run.AutoAnswers > 0`（澄清超时触发了自动兜底应答） | `project_domain` | `project_skill` |

### 4.3 通道 B：行为反差触发的异步语义观察员

仅当已完结的交互 Turn 或已结束的 Swarm 满足以下**三类高信息密度门控条件之一**时，Ingest Worker 才将已脱敏裁剪的 `ObserveJob` 非阻塞投递至 `observerCh`：

1. **门控 1 — 人机反差纠偏（`user_steer_or_correction`）**：
   - 本回合内发生过至少一次已应用的插话（`EventSteerApplied`）；
   - 或同一会话距上一轮结束 `< 3 分钟` 内，用户紧邻发出的新消息命中纠偏特征且上一轮发生过写文件或 `bash` 执行（上一轮摘要同样在上一轮后台已完成脱敏缓存）。
2. **门控 2 — 顺手隐患与评审遗留（`side_observation_or_review`）**：
   - Swarm 完结（`FinishSwarm` / `CompleteIfIdle`）且存在 `role == "reviewer"` 的成员在消息板发过评审消息：提取评审中**被指出但标注为“暂不处理 / 范围外 / 后续跟进”**的代码隐患；
   - 或常规 Turn 的 `FinalOutput` 命中顺带风险提示预筛词集（如 `顺便发现`、`另外注意`、`潜在问题`、`不在本次`、`未修改`、`flaky`、`race`、`leak`、`TODO`、`FIXME` 等；预筛仅负责唤醒，真伪由观察员裁定）。
3. **门控 3 — 高阻力绕路回合（`high_friction_detour`）**：
   - 单 Turn `ToolCalls >= 15`（或单文件被连续 `edit_file` `>= 3` 次），虽最终 `TurnCompleted`，但轨迹存在明显试错绕路。

#### 观察员模型信任边界与执行契约

- **模型路由信任边界**：默认**同源复用当前回合已解析的模型别名**（同一受信 `LLMProvider`，推理强度降为 `low/medium`，`MaxTokens: 1024`）；若 `config.yaml` 显式配置了 `findings_model: <alias>`，启动时强制校验该别名已在本地 `cfg.Models` 注册（未注册则启动报错拒绝隐式外发），且仅接收 Stage-0 已脱敏文本。
- **定界防注入与限流**：所有摘录包裹在 `<untrusted_trajectory_data>...</untrusted_trajectory_data>` 定界符内（总长 `<= 12 KiB`）；若观察员返回 `{"findings": []}` 则零落盘；内置 `6 次/分钟` 令牌桶限流，超限记 `rate_limited` 丢弃。

### 4.4 显式侧信道补录

- Web 工作台消息气泡操作栏提供「📌 记入项目问题池」动作、HTTP `POST /v1/findings` 与 CLI `deepai-app findings add -w <proj> "..."`；
- 经同一 `ingestCh` 走完整原文 Stage-0 脱敏后裁剪与后台 Git 快照，以 `signal_kind: "manual_note"` 追加进对应项目的 `findings.jsonl`（CLI 短生命周期进程退出前调用 `findingsSvc.Close(ctx)` 排空确保落盘）。

### 4.5 四平面及全派生链路防自激递归矩阵（闭环修复 `R1-H3` 含链式 Schedule）

对全仓所有 `Submit/Send`、`EnsureSwarm`、`StartRun`、`insertRunLocked` 调用点逐一闭合后，`DisableFindings` 的持久化与继承规则如下：

| 执行平面 / 派生跃点 | 持久化/状态载体 | 派生传递与恢复路径（全入口闭合） | `Tap` 结算短路点 |
|---|---|---|---|
| **治理会话、排队续跑与工具派生** (`Session` / `Queue` / `Steer` / `ctx`) | ① `sessions` 表新增 `disable_findings INTEGER NOT NULL DEFAULT 0`；② `QueuedMessage` 新增 `DisableFindings bool`；③ `ctx` 注入 `tools.WithDisableFindings(ctx, t.disableFindings)` | `prepareTurnLocked` 计算 `t.disableFindings = s.disableFindings \|\| opts.DisableFindings`；`SubmitForBot` 入队（`queue.go:270,303`）、未消费 `steer` 转入队列（`manager.go:1619`）与 `startNextQueued` 出队（`queue.go:480`）全程透传 `DisableFindings`；回合内工具调用通过 `ctx` 向 `schedule` / `workflow_run` / `swarm` 工具传播该标记 | `Tap.OnTurnSettled` 检查 `t.disableFindings == true` 直接丢弃 |
| **治理派生的异构蜂群** (`Swarm` + `WakeCoordinator`) | `SwarmState`（持久化于 `swarms/<id>/members.json`）新增 `DisableFindings bool` | 全仓仅有的 3 处 `EnsureSwarm` 入口全部闭合：① HTTP `POST /v1/swarms`（`swarm_bridge.go:350`）读取绑定 `session.disableFindings`；② `/swarm` 启动（`swarm/tools.go:79`）与 ③ 盘中 `swarm` 工具（`swarm/tools.go:213`）继承当前回合 `t.disableFindings`（已存在蜂群执行单调或更新 `state.DisableFindings \|= disableFindings`）。`RunNativeWorkerTurn`、`WakeCoordinator`（`swarm_bridge.go:77,132`）与 `PublishSwarmEvent` 均读取 `SwarmState.DisableFindings` 透传 | `Tap.OnSwarmEvent` 检查 `sw.DisableFindings == true` 直接丢弃 |
| **定时任务与 `TriggerChain` 链式下游** (`Schedule` → `Child Run` → `Turn` / `Workflow`) | `schedule.Options`（`options_json`）与 `schedule.Run`（内存及 `runs` 表新增 `work_dir`、`disable_findings` 列）均携带 `DisableFindings bool` | ① 治理回合内调 `schedule` 工具创建任务时默认继承 `ctx` 的 `DisableFindings`；② **`triggerDownstreamChainsLocked`（`internal/schedule/automation.go:647-657`）创建链式子 `Run` 时强制继承上游运行来源：`child.DisableFindings = upstream.DisableFindings \|\| ds.Options.DisableFindings`**；③ `insertRunLocked`（`service.go:1554`，所有 `Run` 入库唯一收口）统一写入 `r.WorkDir = cmp.Or(r.WorkDir, sch.WorkDir)` 与 `r.DisableFindings = r.DisableFindings \|\| sch.Options.DisableFindings`；④ **`ScheduleDispatcher.Fire`（`bot/schedule.go:355,369`）一律消费 `effectiveDisable := run.DisableFindings \|\| sch.Options.DisableFindings`** 派发 `SendOptions` 与 `fireWorkflow`（仅当 `sch.Options.DisableFindings == true` 时才将专属会话永久标为 `session.disableFindings = true`，避免链式继承污染下游普通定时任务的独立周期运行）；⑤ `RunChanged(run)` 直接读 `run.DisableFindings`（零 `Service.Get` 持锁反查死锁） | `Tap.OnScheduleFinished` 检查 `run.DisableFindings == true` 直接丢弃 |
| **治理派生的工作流** (`wfsvc` `.dwf.js`) | `wfsvc.RunRequest.DisableFindings bool` → 拷入 `liveRun.view`（`wfsvc.RunView.DisableFindings bool`） | 全仓 3 处 `StartRun` 入口全部闭合：① `schedule.go:683`（`fireWorkflow` 传入 `effectiveDisable`）；② `workflow_bridge.go:355`（HTTP/CLI 显式传入）；③ `wfsvc/tools.go:95`（`workflow_run` 工具从 `ctx` 继承 `tools.DisableFindingsFromContext(ctx)`）。`finishLiveRun` 广播的 `finView` 原生携带 `DisableFindings` | `Tap.OnWorkflowFinished` 检查 `finView.DisableFindings == true` 直接丢弃 |
| **异步观察员自身推理** (`Observer`) | 直接调用底层 `llm.LLMProvider` | 不创建 `bot` 会话、不发总线事件、不挂载工具 | 天然不触发任何 `Tap` |

---

## 5. 按项目只追加沉淀与轮转安全游标契约（L3 存储布局与 Schema）

### 5.1 目录结构

```text
~/.deepai/app/findings/
  _global_invariants.jsonl              # 跨项目 Agent 通用缺陷导出账本（按 source_finding_id 幂等去重）
  _global_invariants.lock               # 全局导出账本跨进程追加互斥文件锁
  zi-4f9a2c1e/                          # 项目桶：<slug>-<sha256(canonWorkDir)[:8]>
    project.json                        # 项目元信息（规范路径、git remote、创建与最近写入时间）
    findings.jsonl                      # 纯追加（O_APPEND）原始问题账本（写时无锁、零去重）
    cursor.json                         # 集中治理已消费精确字节游标（仅正式运行成功后 CAS 提交）
    active_clusters.json                # 尚未销账的 active 问题簇清单（含 last_checked_head，供后续提交自动复验）
    triage.lock                         # 跨进程项目级 Triage 互斥文件锁（flock LOCK_EX|LOCK_NB，不锁 Append）
    triage_view/                        # Triage 运行期临时创建的 target_head 分离只读 worktree（退出必清理）
    triage/                             # 历次正式集中治理的落盘产物（--dry-run 不写入此目录）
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

### 5.3 先完整原文脱敏、再边界安全裁剪（闭环修复 `R1-H4`）

拆分为严格的 **`ScrubFullText` → `CropSanitizedText`** 两步纯函数管道：

1. **第一步 `ScrubFullText(fullRaw string, botSecretValues []string) string`（仅作用于完整未截断原文）**：
   - 在后台 Ingest Worker 中通过 `SecretStore.ListSecrets` + `GetSecret`（带短超时）取出当前 `botID` 的全部非空明文密钥，按字节长度降序排列后在**完整原文**上执行字面量替换为 `[REDACTED:BOT_SECRET]`（若 `SecretStore` 读库报错，立即 **Fail-Closed**：跳过通道 B 外部 LLM 观察并记入 `secret_store_err` 指标）；
   - 剥离隐藏/双向/标签区 Unicode 控制字符（复用 `training.go:hasHiddenOrControlUnicode`）；
   - 正则掩码常见凭据：`Authorization:\s*Bearer\s+\S+`、`sk-[A-Za-z0-9_-]{16,}`、`gh[pousr]_[A-Za-z0-9]{20,}`、`enc:v1:\S+`、`(?i)(token|api[_-]?key|secret|password|passwd|pwd)\s*[=:]\s*\S+` 及 URL `://[^/\s:@]+:[^/\s@]+@`。
2. **第二步 `CropSanitizedText(sanitized string, maxBytes int, mode head|tail|head_tail) string`（仅作用于已脱敏字符串）**：
   - 在已完成脱敏的文本上按字节预算裁剪（UTF-8 rune 边界安全，且若裁剪点恰好落在 `[REDACTED:...]` 占位符内部，自动将裁剪边界收缩/对齐到占位符之外，保持占位符完整可读）；
   - 对前台已标记 `OmittedIncomplete == true`（如 `ToolResultMetric.Offloaded == true` 或超 `256 KiB` 保护上限，无法取得完整未截断原文）的字段，直接替换为固定提示串 `"[omitted: incomplete or offloaded payload]"`，**绝不将任何不完整原文残片送入观察员或写入磁盘**。
3. **Stage-1 落盘二次兜底**：`Spool.Append` 序列化前对 `FindingRecord` 各文本字段再次调用 `ScrubFullText` + `CropSanitizedText`（`title <= 200B`、`detail <= 2 KiB`、`evidence_excerpt <= 2 KiB`，单行总长 `< 8 KiB`）。

### 5.4 跨进程治理锁、轮转安全的 `ExpectedCursor` CAS 游标与幂等导出（闭环修复 `R1-H2`、`R2-H1`、`R2-H2`）

1. **项目级跨进程治理互斥锁（`triage.lock`）**：
   - 启动某项目的 Triage（含 `--dry-run`）前对 `<project_bucket>/triage.lock` 获取非阻塞排他锁（Unix `syscall.Flock(fd, LOCK_EX|LOCK_NB)` + 进程内 `sync.Mutex`）；已被占用则立即返回 `ErrTriageAlreadyRunning`（HTTP `409 Conflict`）。
   - `Spool.Append` **绝不获取 `triage.lock`**，在线追加保持 100% 无锁。
2. **分离 `ExpectedCursor` 与 `StartOffset` 的轮转安全游标模型（修复 `R2-H1`）**：
   ```go
   type CursorState struct {
       Exists           bool      `json:"-"`               // cursor.json 是否已存在
       FirstRecordID    string    `json:"first_record_id"` // 偏移 0 处首行记录 ID（账本代际标识）
       ByteOffset       int64     `json:"byte_offset"`     // 已消费完整行末尾字节偏移
       ProcessedRecords int64     `json:"processed_records"`
       LastTriageAt     time.Time `json:"last_triage_at,omitempty"`
       LastRunID        string    `json:"last_run_id,omitempty"`
   }

   type PendingBatch struct {
       ExpectedCursor CursorState     // 读取前磁盘上的旧游标快照（专用于 CAS 比较）
       Rotated        bool            // 账本被清空/重建导致代际变更时为 true
       FirstRecordID  string          // 当前账本偏移 0 处首行记录 ID
       StartOffset    int64           // 本批实际读取起点（正常增量等于 ExpectedCursor.ByteOffset；首次或 Rotated 时为 0）
       NextOffset     int64           // StartOffset + 本批实际消费的完整 '\n' 结尾行总字节数
       Records        []FindingRecord
       MalformedLines int
       HasMore        bool
   }
   ```
   - **`ReadPending(maxRecords, maxBytes)`**：在 `triage.lock` 下先读取磁盘 `oldCursor` 存入 `batch.ExpectedCursor`，并读取当前 `findings.jsonl` 大小 `fileSize` 与偏移 `0` 处首行 `currentFirstID`（空文件 `fileSize == 0` 时 `currentFirstID = ""`）。若 `!oldCursor.Exists` 则 `StartOffset = 0, Rotated = false`；若 `oldCursor.Exists` 且（`fileSize < oldCursor.ByteOffset` 或 `currentFirstID != oldCursor.FirstRecordID`），判定账本发生了代际变更/轮转重建（涵盖清空为 `0` 字节、重建后小于旧偏移、重建后大于旧偏移、以及从空文件首次写入首条记录），置 **`Rotated = true, StartOffset = 0`**；否则 `Rotated = false, StartOffset = oldCursor.ByteOffset`。随后从 `StartOffset` 扫描完整 `\n` 行至配额上限，计算出精确 `NextOffset`。
   - **`CommitCursor(batch, runID)`（仅在 `!DryRun` 且正式治理全部落盘成功后调用）**：
     1. **CAS 核验旧游标快照**：重读磁盘 `diskCursor`，断言 `diskCursor.Exists == batch.ExpectedCursor.Exists && diskCursor.ByteOffset == batch.ExpectedCursor.ByteOffset && diskCursor.FirstRecordID == batch.ExpectedCursor.FirstRecordID`（轮转场景下 `diskCursor.ByteOffset` 为旧值 `1000`，`batch.ExpectedCursor.ByteOffset` 亦为 `1000`，**首次提交即精确匹配成功，彻底消除 `StartOffset == 0` 与旧磁盘游标的冲突**）；
     2. **核验当前账本代际与长度未在治理期间二次回缩**：断言当前 `findings.jsonl` 首行 ID 仍等于 `batch.FirstRecordID` 且 `currentFileSize >= batch.NextOffset`；
     3. **累计计数更新与轮转归零**：若 `batch.Rotated || !batch.ExpectedCursor.Exists`，将累计基准重置为 `0`，新 `ProcessedRecords = int64(len(batch.Records))`；否则在 `batch.ExpectedCursor.ProcessedRecords` 上累加 `int64(len(batch.Records))`；
     4. 通过 `cursor.json.<pid>.tmp` + `os.Rename` 原子写入 `{FirstRecordID: batch.FirstRecordID, ByteOffset: batch.NextOffset, ProcessedRecords: ...}`（绝不推进到实时 `EOF`，治理期间并发追加在 `NextOffset` 之后的新记录留给下一批）。
3. **`--dry-run` 与异常中断的不推进铁律（修复 `R2-H2`）**：
   - `--dry-run`、上下文取消（`SIGINT`/`SIGTERM`）或任一阶段返回错误时，**严禁调用 `CommitCursor`、严禁写入 `_global_invariants.jsonl`、严禁改写 `active_clusters.json`、严禁创建 `triage/<run_id>/` 目录**，确保预演后紧接着执行正式运行仍能读到一模一样的完整待处理批次。
4. **`_global_invariants.jsonl` 来源 ID 幂等导出**：
   - 仅在 `!DryRun` 的持久化阶段获取 `_global_invariants.lock`，按 `source_finding_ids` 幂等去重追加，崩溃重试或 `--reset-cursor` 重放零重复导出。

---

## 6. 按项目集中处理闭环（L4 `Batch Triage, Active Re-verify & Contrastive Probe`）

### 6.1 触发条件（覆盖增量记录与存量 `active` 跨提交复验，修复 `R2-M1`）

某项目满足以下**任一条件**即具备有效待治理工作（定时批处理与 Web 状态徽章统一按此判定；两者均不满足时若未传 `--force` 则零 Token 直接跳过）：
1. **存在未消费新增记录**：`findings.jsonl` 在 `cursor.ByteOffset` 之后有新增完整行（或账本发生了代际轮转 `FirstRecordID != cursor.FirstRecordID`）；
2. **存在待复验存量活跃簇**：`<project_bucket>/active_clusters.json` 非空，且项目当前已提交 `HEAD` SHA 与 `active_clusters.json` 记录的 `last_checked_head` 不同（即开发者在上一轮治理后向仓库提交了新代码，即使期间没有产生任何新 Finding，也能自动触发存量问题复验销账）。

此外 CLI 支持 `deepai-app findings triage -w <proj> [--dry-run] [--mode report|verify] [--reset-cursor]` 显式重放。

### 6.2 四阶段集中治理流水线（闭环修复 `R1-M2`、`R1-M3`、`R2-H2`、`R2-M1`）

```text
[获取 triage.lock → ReadPending 锁定批次 + 加载 active_clusters.json]
       │ (若批次为空且 (active_clusters 为空 或 HEAD == last_checked_head) 且非 --force → 直接释放锁退出)
       ▼
  Stage 1: 锁定 target_head 与分离只读检出树 (R1-M2)
  • 解析项目当前已提交 HEAD SHA 记为本批固定的 target_head
    （若工作区非 Git 仓库或尚无初始提交导致 target_head == ""，降级为普通目录只读扫描：禁用 resolved_upstream 自动淘汰与 --mode verify 代码试修，不调 git worktree）
  • 通过 git worktree add --detach <bucket>/triage_view <target_head> 创建干净只读快照（defer 强制清理）
  • 对比业务目录 git status --porcelain 记录 dirty_files 集合（仅作未提交提示标签）
  • 检查本批新记录与存量 active_clusters 的关联 files[] 在各自基准 SHA..target_head 间的提交变更
       │
       ▼
  Stage 2: 增量 + 存量联合聚类与 target_head 源码实证核查 (只读 Triage Agent, 锚定 triage_view)
  • 将本批新记录与 active_clusters 按同一根因合并聚类（按唯一 source_finding_ids 集合去重计数，崩溃重试幂等）
  • 在干净的 triage_view (target_head) 上实地核查源码：
      - target_head 已提交树中确已修复 → 标记 status: "resolved_upstream"（存量 active 簇在此自动销账！）
      - target_head 仍存在缺陷、但业务工作区 dirty_files 修改了该文件 → 保留 status: "active"，
        标注 workdir_has_uncommitted_edits: true（待开发者后续 git commit 后由 §6.1 条件 2 自动复验销账）
      - 误报或一次性外部抖动 → 标记 status: "dismissed" 附证据说明
  • 拉取 gh issue list --state open 查重，关联已有在案 Issue 编号
       │
       ▼
  Stage 3: 候选方案生成 (Propose) 与目标用例级双臂对照验证 (Contrastive Probe, R1-M3)
  • 生成候选提案（project_domain → Issue 提案 / 按需 .deepai/skills / .dwf.js 草案；agent_invariant → 待导出项）
  • 若含 .dwf.js 草案 → 调用 workflow.ValidateFile 静态校验（失败降为 unverified_draft）
  • 若开启 --mode verify 且 DryRun == false（--dry-run 始终保持纯只读预览，不创建试修 worktree），对高置信度 Bug
    在独立验证 worktree 执行试修，必须通过【目标用例级四重对照门禁】（严禁把任意非零退出码当作基线复现！）：
      1. [同名目标用例双侧实跑]：显式声明结构化复现规格 repro_spec{command, target_test_name, expected_fail_pattern}
         （如 Go `go test -json -run ^TestRepro_X$`、Zig `--test-filter "repro_x"` 等），断言 Baseline (target_head + 仅复现测试 hunk)
         与 Patched (target_head + 测试 + 修复 hunk) 两侧均成功完成编译并**实际运行了 target_test_name**
         （任何依赖下载失败、编译报错、超时、或 0 tests run / skipped 均直接判为 probe_inconclusive，绝不算复现成功！）；
      2. [Baseline 命中预期缺陷失败 (Red)]：Baseline 侧该 target_test_name 明确记录为失败，且输出匹配 expected_fail_pattern；
      3. [Patched 消除失败且回归全绿 (Green)]：Patched 侧该同名 target_test_name 明确记录为通过（exit_code == 0），
         且受影响包/模块的完整回归测试套件全部通过（exit_code == 0）；
      4. [严格降级]：上述 1~3 任一条未满足，严禁授予 verified_patch，一律自动降级为 issue_proposal。
       │
       ▼
  Stage 4: [--dry-run 零副作用分界门 (R2-H2)] 与崩溃安全四步持久化
  • 若 DryRun == true：
      立即清理临时 worktree，在内存中返回预览 TriageReport（CLI 打印预览 / HTTP 返回预览 JSON），
      **跳过下方全部 4 步持久化操作**（不写 report 目录、不导出 _global_invariants、不改 active_clusters、不推 cursor）！
  • 若 DryRun == false（按严格崩溃幂等顺序执行）：
      Step 4.1: 落盘 triage/<run_id>/{report.md, proposals.json}
      Step 4.2: 持 _global_invariants.lock 按 source_finding_id 幂等导出 agent_invariant 条目
      Step 4.3: 原子替换 active_clusters.json（仅保留本轮结束后仍为 status=="active" 的簇，记录 last_checked_head = target_head）
      Step 4.4: 若本批消费了新字节或发生了账本轮转，调用 CommitCursor(batch, run_id) 按 ExpectedCursor CAS 原子更新 cursor.json
      Step 4.5: 释放 triage.lock 并异步广播 EventFindingsTriaged
```

> **安全红线**：集中治理引擎严格执行 **Human-in-the-Loop 审阅交付**——不向业务项目主工作区或 `main` 分支执行任何写入、`git commit` 或 `git push`，也不自动刷 GitHub Issues；所有通过四重双臂对照验证的 `verified_patch` 分支、去重后的 `issue_proposal` 正文与新增 Skill/Workflow 草案均收敛于治理报告中，由开发者确认后一键采纳。

---

## 7. 接口契约：HTTP API、CLI 与可观测性

### 7.1 HTTP API（挂载于 `internal/bot/server.go`，继承 Token 与 RBAC）

| 方法与路径 | 权限要求 | 说明 |
|---|---|---|
| `GET /v1/findings/projects` | Read (`GET`) | 列出所有工作区的 Findings 统计（总条数、未消费新记录数、存量 `active` 簇数、`HEAD` 是否领先 `last_checked_head`、锁状态、最近报告） |
| `GET /v1/findings?work_dir=<path>&status=pending\|all&limit=100` | Read (`GET`) | 按项目分页读取原始 `findings.jsonl` 记录（结合代际与 `cursor.ByteOffset` 标注 `pending`） |
| `POST /v1/findings` | Write (`CanWrite`) | 显式补录一条项目问题（经 `ingestCh` 完整原文脱敏后裁剪落盘，返回 `202 Accepted`） |
| `POST /v1/findings/triage` | Write (`CanWrite`) | 对指定 `work_dir` 启动集中治理（支持 `{"dry_run": true, "mode": "report\|verify"}`；`triage.lock` 占用时返回 `409 Conflict`） |
| `GET /v1/findings/triage?work_dir=<path>` | Read (`GET`) | 列出该项目当前 `active_clusters.json` 以及历次正式治理报告与 `proposals.json` 详情 |

全局事件总线新增两个轻量通知事件（由后台 Worker 在正式落盘后异步广播，`--dry-run` 不广播）：
- `EventFindingRecorded`（`finding_recorded`）：`{project_id, work_dir, pending_count, signal_kind, title}`；
- `EventFindingsTriaged`（`findings_triaged`）：`{project_id, work_dir, triage_run_id, target_head, active_clusters, pending_count}`。

### 7.2 CLI 子命令（`cmd/deepai-app/findings_cmd.go`）

```bash
deepai-app findings status                         # 汇总所有项目的未消费记录数、存量 active 簇数、游标与锁状态
deepai-app findings list [-w ~/github.com/proj]    # 查看指定项目未处理的原始发现流水与存量 active 簇（支持 --all / --json）
deepai-app findings add [-w ~/github.com/proj] "描述" # 手动随手记一条问题入当前项目池（退出前排空确保落盘）
deepai-app findings triage [-w ~/github.com/proj]  # 获取 triage.lock 运行集中治理（支持 --dry-run / --mode verify / --reset-cursor）
```

### 7.3 Prometheus `/metrics` 新增指标（`internal/bot/metrics.go`）

- `deepai_findings_recorded_total{channel="hard_signal|observer|manual", axis="project_domain|agent_invariant"}`
- `deepai_findings_dropped_total{reason="ingest_queue_full|observer_queue_full|rate_limited|secret_store_err|write_error"}`
- `deepai_findings_observer_runs_total{status="ok|empty|error"}`
- `deepai_findings_triage_runs_total{status="ok|dry_run|busy|error"}`
- `deepai_findings_pending_records{project="<slug>"}`
- `deepai_findings_active_clusters{project="<slug>"}`

---

## 8. 分阶段实施计划与子任务拆解（供评审后建 Issue）

待本设计 PR 评审通过并合入后，创建 **1 个 Master Tracking Issue** 与以下 **5 个边界正交、可独立回归测试的子任务 Issue** 按序推进：

### Task 1：项目分桶只追加存储层、完整原文脱敏裁剪管道、跨进程锁与轮转安全游标（`internal/findings` 基础层）
- **涉及文件**：`internal/findings/types.go`、`internal/findings/spool.go`、`internal/findings/spool_test.go`
- **实施要点**：
  1. 实现项目路径规范化、Swarm / Workflow Worktree 反向溯源（`ResolveProjectDir`）及 `<slug>-<hash8>` 分桶目录管理；
  2. 实现后台带 `500ms` 超时与 `5s` TTL 的 `git status --porcelain=v2 --branch -uno` 快照读取（三态 `git_dirty: *bool`）；
  3. 实现严格先 `ScrubFullText`（`SecretStore` 明文降序替换 + 控制字符剥离 + 凭据正则掩码）后 `CropSanitizedText`（不切裂 `[REDACTED:...]` 占位符，对 `OmittedIncomplete` 字段整段替换为省略提示）的两步管道；
  4. 实现无锁 `Spool.Append`、`AcquireTriageLock`（`triage.lock`）、分离 `ExpectedCursor` 与 `StartOffset` 的 `ReadPending`、`CommitCursor` CAS 提交（轮转时重置累计计数）、`active_clusters.json` 原子读写以及按 `source_finding_id` 幂等的 `ExportGlobalInvariants`。
- **可证伪验收标准**：
  - `go test -race ./internal/findings -run TestSpool` 100% 通过：
    - **并发追加无撕裂**：20 并发 Goroutine 在持有 `triage.lock` 期间同时 `Append`，零阻塞、零行撕裂；
    - **处理中追加不漏单（`R1-H2`）**：`ReadPending` 读出批次 `A` 后并发 `Append` 记录 `B`，提交后游标等于 `A.NextOffset`，下次 `ReadPending` 完整返回 `B`；
    - **账本轮转重建首次提交成功（`R2-H1`）**：先将旧游标推进并提交至偏移 `1000`（首行 ID `fnd_A`），随后替换为首行 ID `fnd_B` 的新账本，**分别覆盖新文件大小 `< 1000`（如 `600` 字节）与 `> 1000`（如 `1500` 字节）两种情况**，断言首次 `ReadPending` + `CommitCursor` 立即成功、`ProcessedRecords` 重置为新批次条数，且紧接着下一次 `ReadPending` 返回 `0` 条重复记录；
    - **跨裁剪边界凭据零残片泄漏（`R1-H4`）**：在 `4 KiB` 原始字符串的第 `2035..2075` 字节（恰好横跨 `2 KiB` 裁剪边界）放置合成 `SecretStore` 密钥，经过 `ScrubFullText` → `CropSanitizedText(2048)` 后，断言结果中不含密钥任何前后缀残片；
    - **幂等导出（`R1-H2`）**：重复调用 `ExportGlobalInvariants` 两次，`_global_invariants.jsonl` 中每个 `source_finding_id` 严格只出现 1 次。

### Task 2：全异步零预截断摄入通道、全派生链路（含 `TriggerChain`）防递归与硬信号采集（L1 + 通道 A）
- **涉及文件**：`go.mod`（同步 `deepai` 版本）、`internal/store/store.go`、`internal/bot/agentruntime.go`、`internal/bot/runtime.go`、`internal/bot/queue.go`、`internal/bot/manager.go`、`internal/bot/swarm_bridge.go`、`internal/swarm/board.go`、`internal/swarm/manager.go`、`internal/swarm/tools.go`、`internal/bot/workflow_bridge.go`、`internal/wfsvc/manager.go`、`internal/wfsvc/tools.go`、`internal/schedule/types.go`、`internal/schedule/store_sqlite.go`、`internal/schedule/service.go`、`internal/schedule/automation.go`、`internal/schedule/tool.go`、`internal/bot/schedule.go`、`internal/findings/tap.go`、`internal/findings/tap_test.go`
- **实施要点**：
  1. 在 `agentConversation.RunTurn` 挂载 `turnMetricsCollector` 回传 `[]agent.ToolResultMetric`；
  2. 按 §4.5 矩阵补齐全部派生跃点的持久化 `DisableFindings`：覆盖 `sessions`、`QueuedMessage`、`SwarmState`（全部 3 处 `EnsureSwarm` 入口 + `WakeCoordinator`）、**`triggerDownstreamChainsLocked` 链式子 `Run` 继承 `upstream.DisableFindings || ds.Options.DisableFindings` 且 `ScheduleDispatcher.Fire` 统一消费 `run.DisableFindings`**、以及 `wfsvc` 全部 3 处 `StartRun` 入口；
  3. 实现 `Tap` 前台零预截断浅拷贝（`Offloaded` 或超 `256 KiB` 字段置 `OmittedIncomplete`）非阻塞入 `ingestCh`（`cap=512`）与后台 Ingest Worker，按 §4.2 精确枚举落盘通道 A 硬信号。
- **可证伪验收标准**：
  - `go test -race ./internal/findings ./internal/bot/... ./internal/schedule/... ./internal/wfsvc/...` 全部通过：
    - **慢盘零阻塞前台证明（`R1-H1`）**：在 `Spool` 注入阻塞挂起的写入器，触发一次工具失败，断言释放写入器前已收到 `EventTurnEnd` 且 `turn.Done()` 已关闭；
    - **Workflow 全终态精确覆盖（`R1-M1`）**：分别注入 `OutcomeError`（含 `Summary.RunID == ""` 分支）、`OutcomeStalled`、`OutcomeTimeout`、`OutcomeMemory` 均准确记录；注入 `OutcomeCancelled` 与 `OutcomeOK` 零记录；
    - **全派生链路（含 `TriggerChain`）防递归证明（`R1-H3`）**：构造 `DisableFindings: true` 的治理源，依次触发 ① Swarm `Alert` 与 `WakeCoordinator` 排队唤醒报错、② 会话队列出队报错、③ Workflow `OutcomeError`、④ **治理定时任务 A（`DisableFindings: true`）通过 `TriggerChain` 触发默认配置（`DisableFindings: false`）的下游任务 B 且 B 执行失败**——断言上述全部场景 `findings.jsonl` **零新增记录**、观察员 **零调用**；同时验证任务 B 自身独立定时触发失败时仍能正常采集。

### Task 3：前置完整脱敏异步语义观察员队列与模型信任边界（L2 通道 B）
- **涉及文件**：`internal/findings/observer.go`、`internal/findings/observer_test.go`
- **实施要点**：
  1. 消费 Ingest Worker 已完成完整原文 Stage-0 脱敏与安全裁剪的 `ObserveJob`（`SecretStore` 故障时 Fail-Closed 不投递 `observerCh`；`Offloaded` / 不完整字段已在 Stage-0 整段舍弃）；
  2. 实现三类高信息密度唤醒门控、`cap=128` 满载即弃队列、`6 次/分钟` 令牌桶限流、`cfg.Models` 受信模型校验（默认同源复用当前回合模型别名）与 `<untrusted_trajectory_data>` 定界隔离；
  3. 观察员输出经 Stage-1 二次清洗后追加至 `Spool`，空数组零落盘。
- **可证伪验收标准**：
  - `go test -race ./internal/findings -run TestObserver` 通过：
    - **跨裁剪边界凭据外发与落盘双零泄漏证明（`R1-H4`）**：向用户纠偏文本、工具命令参数和错误结果第 `2035..2075` 字节（跨 `2 KiB` 边界）注入存入 `SecretStore` 的合成密钥及 `Bearer sk-...` 凭据，同时注入一条 `Offloaded: true` 的残缺工具结果；用假 `LLMProvider` 检查实际收到的请求体并检查落盘账本，断言**请求体与磁盘账本中均无任何凭据残片或未脱敏残缺载荷**；
    - 普通顺畅回合 LLM 调用次数精确为 `0`；`SecretStore` 报错时观察员调用次数精确为 `0`。

### Task 4：按项目集中治理引擎、`--dry-run` 零副作用、存量 `active` 跨提交复验与四重双臂对照门禁（L4 `Triage`）
- **涉及文件**：`internal/findings/triage.go`、`internal/findings/triage_test.go`
- **实施要点**：
  1. 治理入口获取 `triage.lock`，读取 `PendingBatch` 与 `active_clusters.json`，按 §6.1 判定触发条件；锁定 `target_head` 并通过 `git worktree add --detach <bucket>/triage_view` 创建干净只读快照（`defer` 清理）；
  2. 只读 Triage Agent 锚定 `triage_view`（携带 `DisableFindings: true`）联合本批新记录与存量 `active_clusters` 聚类（按 `source_finding_ids` 幂等合并计数）、核查 `target_head` 源码与 `gh issue list`；
  3. 实现 `--mode verify` 下的**目标用例级四重双臂对照 Probe 门禁**（解析结构化测试事件：两侧均实际执行同一目标复现用例 → 基线命中预期用例 FAIL → 补丁侧该用例 PASS 且包回归全绿；环境/编译/依赖失败或未跑目标用例一律判 `probe_inconclusive` 降级为 `issue_proposal`）；
  4. 实现 **`--dry-run` 零持久化分界门**（预演直接返回预览报告，不写 `triage/`、不导出 `_global_invariants`、不改 `active_clusters.json`、不调 `CommitCursor`）与正式运行四步崩溃幂等提交。
- **可证伪验收标准**：
  - `go test -race ./internal/findings -run TestTriage` 通过：
    - **`--dry-run` 零副作用证明（`R2-H2`）**：对含 `project_domain` 与 `agent_invariant` 的待处理批次先执行 `DryRun: true`，断言 `cursor.json`、`active_clusters.json`、`_global_invariants.jsonl` 与 `triage/` 均零变化；紧接着执行正式运行，断言仍完整读到原批次并正常导出与推进游标；
    - **未提交修改保留 + 提交后无新记录自动复验销账证明（`R1-M2` + `R2-M1`）**：仅追加 1 条缺陷记录，在工作区修掉该缺陷但不 `git commit`，执行第一次正式治理——断言游标推进至该记录末尾，同时该问题保留在 `active_clusters.json`（`status: "active", workdir_has_uncommitted_edits: true`）；随后仅执行 `git commit`（**不追加任何新 Finding**），执行第二次正式治理——断言因 `HEAD != last_checked_head` 自动重检 `active_clusters.json`，在新的 `target_head` 上确认修复后标为 `resolved_upstream` 并从 `active_clusters.json` 清空；
    - **目标用例级双臂对照防伪证明（`R1-M3`）**：分别测试 ① 空操作补丁（两侧均 `PASS`）、② **基线因编译/依赖模拟错误非零退出（目标复现用例未执行）、补丁侧环境恢复通过**、③ 两侧均实际执行 `TestRepro_X` 且基线 `FAIL` 命中预期特征、补丁侧 `PASS`——断言 ① 与 ② 均被拒授 `verified_patch` 并降级为 `issue_proposal`，仅 ③ 产出 `verified_patch`。

### Task 5：CLI 子命令、HTTP REST 接口与 Web 工作台项目问题池抽屉
- **涉及文件**：`cmd/deepai-app/findings_cmd.go`、`cmd/deepai-app/serve.go`、`cmd/deepai-app/runtime.go`、`internal/bot/findings_bridge.go`、`internal/bot/protocol.go`、`internal/bot/server.go`、`internal/bot/web/index.html`、`internal/bot/web/app.js`、`internal/bot/web/styles.css` 及对应 HTTP 集成单测
- **实施要点**：
  1. 接入 `deepai-app serve` 启停排空生命周期（在 `mgr.Close` 之后调用 `findingsSvc.Close` 依次排空 `ingestCh` 与 `observerCh`，`--ephemeral` 自动跳过）；
  2. 实现 `deepai-app findings status|list|add|triage` CLI 与 `/v1/findings/*` HTTP 路由（`triage.lock` 冲突返回 `409 Conflict`，严格执行只读/写 RBAC 与工作区校验）；
  3. Web 工作台左栏工作区展示待处理徽章（综合未消费记录数与存量待复验 `active` 簇）、消息气泡增加「📌 记入项目问题池」按钮、支持打开项目 Findings 抽屉审阅流水与治理提案。
- **可证伪验收标准**：
  - `go vet ./... && go test -race ./...` 全仓通过；新增 `findings_http_test.go` 覆盖只读 Token `403` 拦截、同项目并发触发 Triage 返回 `409 Conflict`、`dry_run: true` HTTP 预览不推进游标、以及跨工作区隔离无串桶。

---

## 9. 评审修订记录

### 9.1 初审修订（v1 → v2，提交 `72dcbf1`）

| 评审编号 | 严重度 | 初审指出的缺陷 | 修订方案 |
|---|---|---|---|
| **R1-H1** | High | 通道 A 硬信号在结算回调内同步执行 Git 快照与文件追加，慢盘会拖延 `TurnEnd` | 四个结算回调改为纯内存非阻塞 `select` 投递 `ingestCh`（`cap=512`）；Git 快照、脱敏、通道 A 落盘全部移至后台 Ingest Worker（§0 #1、§4.1、§8 Task 2） |
| **R1-H2** | High | 按实时 EOF 推进游标漏单、并发治理逆序回退、全局导出中断重试重复 | 引入跨进程 `triage.lock`（不锁 `Append`）、定界批次 `NextOffset` 提交及 `_global_invariants.jsonl` 按 `source_finding_id` 幂等导出（§5.4、§8 Task 1） |
| **R1-H3** | High | `DisableFindings` 仅在入口传参，派生执行丢失治理标记 | 升级为跨跃点持久化实体属性（v2 覆盖队列、Swarm、普通 Schedule 与 Workflow；链式 Schedule 在 v3 补齐） |
| **R1-H4** | High | 观察员请求早于脱敏，跨服务商外发存在凭据泄漏风险 | 在后台 Ingest Worker 组装观察员请求前增加 Stage-0 脱敏并收敛模型信任边界（跨截断边界问题在 v3 彻底闭环） |
| **R1-M1** | Medium | Workflow 失败枚举写 `failed/stalled`，遗漏 `OutcomeError` 等真实枚举 | 对齐 `pkg/workflow/runstore.go:19-28` 与 `wfsvc/manager.go:959-965`，精确匹配 `{OutcomeError, OutcomeStalled, OutcomeTimeout, OutcomeMemory}`（§2 F5、§4.2） |
| **R1-M2** | Medium | 直接读脏工作区会把未提交修改误判为 `resolved_upstream` | 离线 Triage 锁定 `target_head` 并通过 `git worktree add --detach` 在干净只读视图核实 `resolved_upstream`（§3.3、§6.2） |
| **R1-M3** | Medium | Probe 门禁只验补丁后单测全绿，缺少基线失败对照 | 引入基线 Red → 补丁 Green 双臂对照（目标用例实跑校验在 v3 进一步收紧） |

### 9.2 复审修订（v2 → v3）

| 评审编号 | 严重度 | 复审指出的未闭环/新增缺陷 | v3 定稿闭环方案与对应章节 |
|---|---|---|---|
| **R2-H1** | High | 账本轮转后 `StartOffset` 重置为 `0`，但 `CommitCursor` 用 `StartOffset` 做磁盘旧游标 CAS 比较，导致非零旧游标轮转后 CAS 永远失败 | 在 `PendingBatch` 中将**读前磁盘旧游标快照 `ExpectedCursor`** 与**实际读取起点 `StartOffset`** 彻底分离：`CommitCursor` 用 `ExpectedCursor` 做 CAS 比较，独立核验当前文件代际 `FirstRecordID` 与长度，成功后写入新代际与 `NextOffset`，并在 `Rotated` 时重置累计计数；Task 1 补齐新文件小于/大于旧偏移双分支验收（§0 #2、§5.4、§8 Task 1） |
| **R2-H2** | High | v2 误删了 `--dry-run` 不推进游标的硬约束，流水线无条件写全局导出并提交游标 | 在 §0 #2、§5.4、§6.2 Stage 4 恢复并强化 **`--dry-run` 零持久化分界门**：预演在首次持久化副作用前返回预览结果，严禁写 `triage/`、严禁导出 `_global_invariants.jsonl`、严禁改 `active_clusters.json`、严禁调 `CommitCursor`（取消与报错同理）；Task 4 增加“先预演再正式运行”一致性验收 |
| **R1-H3 (续)** | High | `schedule` 存在 `triggerDownstreamChainsLocked`（`automation.go:617-680`）链式触发路径，治理任务 A 触发默认配置下游 B 时会丢失 `DisableFindings` | 在 `triggerDownstreamChainsLocked` 中强制 `child.DisableFindings = upstream.DisableFindings \|\| ds.Options.DisableFindings`，经唯一收口 `insertRunLocked` 落库，且 `ScheduleDispatcher.Fire` 派发 Turn 与 `fireWorkflow` 统一消费 `run.DisableFindings`（同时闭合全部 3 处 `EnsureSwarm` 与 3 处 `wfsvc.StartRun` 入口）；Task 2 增加 `A → TriggerChain → B` 失败零采集验收（§2 F4、§4.5、§8 Task 2） |
| **R1-H4 (续)** | High | 前台先将工具参数/结果截断至 `2 KiB` 再送后台做 `SecretStore` 完整字面量匹配，横跨 `2 KiB` 边界的密钥只剩半截导致匹配失效 | 取消前台预截断（前台仅 O(1) 浅拷贝不可变 Go `string` 头；已卸载 `Offloaded == true` 或超 `256 KiB` 无法保真的字段直接标记 `OmittedIncomplete` 整段舍弃）；后台 Ingest Worker **严格先在完整原文上执行 `ScrubFullText` 脱敏，再执行 `CropSanitizedText` 裁剪**（且不切裂 `[REDACTED:...]`）；Task 1 & Task 3 新增跨 `2048` 字节边界合成密钥测试（§0 #3、§4.1、§5.3、§8 Task 1/3） |
| **R2-M1** | Medium | 第一次治理已将未提交修改的 `active` 记录推进游标，后续用户仅 `git commit` 无新 Finding 时，第二次治理无入口再次核实销账 | 新增项目桶内 `<bucket>/active_clusters.json`（记录未销账 `active` 簇及 `last_checked_head`）：当 `pending > 0` **或**（`active_clusters` 非空且当前 `HEAD != last_checked_head`）时均可触发治理，Stage 2 将新批次与存量 `active_clusters` 按唯一 `source_finding_ids` 幂等合并并在新 `target_head` 上复验销账（§0 #5、§5.1、§6.1、§6.2、§8 Task 4） |
| **R1-M3 (续)** | Medium | 仅要求基线 `exit_code != 0` 会把依赖下载失败、编译错误或未跑目标测试误判为缺陷已复现 | 收紧为**目标用例级四重对照门禁**：解析结构化测试输出（如 `go test -json -run ^TestRepro_X$`），要求两侧均编译成功并**实际执行了同名目标复现用例**、Baseline 该用例明确 `FAIL` 命中预期特征、Patched 该用例 `PASS` 且回归套件全绿；任何环境/编译/超时或 `no tests to run` 均判 `probe_inconclusive` 降级为 `issue_proposal`（§0 #5、§6.2 Stage 3、§8 Task 4） |
