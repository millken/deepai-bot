# deepai-deck

将 `deepai` Agent 作为**本机统一常驻 AI 工作台后台服务**运行：多工作区流式对话（类 Gemini Chat）、异构 **Swarm** 蜂群编排（进程内 `deepai` + 外部 `claude` / `agy` / `codex` 编码与只读评审）、内置三栏 Web 工作台、定时任务（`schedule`）与 IM Bot 网关（Telegram / 飞书 / OpenAI 兼容接口）。

> 注：`deepai-mcp-stdio` 保持独立，继续专注本地/远程 MCP 桥接。

## 数据目录与环境变量

- 默认状态目录：`~/.deepai/deck/`（`deck.db`、`swarms.db`、`findings.db`、`deck.json`、`deck.log`、`token`、`worktrees/`、`bots/`）。
- 环境变量：`DEEPAI_DECK_ADDR`、`DEEPAI_DECK_TOKEN`。

## 构建与安装

```bash
make build      # 编译 ./bin/deepai-deck
make install    # 安装到 ~/.local/bin/deepai-deck
make test       # go test -race ./...
```

## 常用命令

```bash
deepai-deck serve                         # 前台启动（默认多工作区模式）
deepai-deck start -w ~/github.com/proj    # 后台守护运行
deepai-deck status                        # 查看状态
deepai-deck stop                          # 优雅停止
deepai-deck token [--rotate]              # 查看或轮换主访问令牌
deepai-deck secret set <NAME> <VAL>       # 加密保存第三方 API 密钥

# Swarm 管理与观测
deepai-deck swarm list                    # 列出所有蜂群
deepai-deck swarm status <swarm_id>       # 查看蜂群快照
deepai-deck swarm watch <swarm_id>        # 通过 SSE 实时跟踪消息板事件

# 外部 CLI Worker 盘中读写消息板（通过 DEEPAI_SWARM_* 环境变量鉴权）
deepai-deck board read --since 0
deepai-deck board post "@reviewer 请检查最新提交"
```

启动后在浏览器打开打印的 `http://127.0.0.1:8787/#token=...` 即可进入内置三栏工作台：
- **左栏**：工作区切换（`/v1/workspaces`）、Bot 人设切换、对话 / 蜂群 / 定时任务列表。
- **中栏**：类 Gemini 流式 Markdown 对话、工具调用折叠卡片、中途插话（Steer）、排队（Queue）、附件上传及 `🐝 /swarm` 快捷开关。
- **右栏**：可折叠 **Swarm Live Pane**（Overview / Board `#seq` 跳转 / Members 异构徽章与日志抽屉 / Graph 拓扑回放 / Diffs 独立 Worktree 代码审阅）。

## 异构 Swarm 快速示例

在对话中输入 `/swarm` 或点击输入框的 `🐝 /swarm` 按钮：

> `/swarm 重构 internal/parser，用 claude 在独立 worktree 中编码，用 agy 只读模式做独立评审，完成后汇报给我`

Coordinator 会自动通过 `swarm` 工具编排：
- `coder`：`driver: "claude"`, `permission: "edit"`, `workspace: "share"`（自动创建 `git worktree` 与 `swarm/<id>/coder` 分支）
- `reviewer`：`driver: "agy"`, `permission: "readonly"`, `workspace: "inherit"`（通过 `--conversation` 续接多轮上下文，无需 Bash 权限也能经 Outbox 自动回写消息板与 `coder` 往返评审）
