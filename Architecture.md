# Architecture.md — 项目目录与文件功能索引

> 维护规则：仅用“一行一文件/目录”记录职责与关键入口；每个 Worktree 结束删除前，将 `.worktree/progress.md` 中的确定性结构变更合入本文件。

## 1. 运行形态与 2C2G 预算基线
- **拓扑**：`cmd/meshd`（2C2G 单进程，无 LLM，`GOMEMLIMIT=300MiB`）+ Postgres 16（`<= 400MiB`，`MaxConns=20`）+ 裸 Git（`<= 3` 并发 Pack，`<= 600MiB`） ↔ 机器端 `cmd/meshagent`（专用系统账户、无沙箱、出站 WebSocket + `/git/`）。

## 2. 目录与文件索引

### `contracts/` — 冻结契约层（协调者独占，仅依赖标准库）
- `contracts/ids.go`：实体前缀 ULID 生成与校验（`UserID`/`MachineID`/`TaskID`/`ProjectID` 等）及内容寻址 `ChangesetID`
- `contracts/errors.go`：线协议错误码 `*Error`；区分可重试（`machine_offline`/`unavailable`）与禁自动重放（`outcome_unknown`）
- `contracts/task.go`：任务状态转移表 `TaskTransitions`、租约栅栏 `Lease{Holder,Epoch}`、`OnLeaseExpiry`、输出字节上限常量
- `contracts/policy.go`：50 人权限纯函数（`CanDispatch`/`CheckSubmit`/`CheckDelegate`/`AuthorizeCall`/`CanConfirm`/`CanCancel`）
- `contracts/control.go`：`/v1/machine/connect` WebSocket `Envelope` 帧与控制消息定义（含 `boot.key`/`auth.challenge`/`auth.response`）
- `contracts/bootkey.go`：服务端每次启动生成的 RSA-2048 密钥对、`Katieo` 挑战加解密、密钥校验与分发契约接口
- `contracts/mcp.go`：暴露给权威 Agent 的 15 个本地与 `mesh_*` MCP 工具参数结构体及 JSON Schema（`ToolSpecs`）
- `contracts/workspace.go`：与底层 VCS 解耦的工作区接口 `Workspace` 与 `Promoter`
- `contracts/memory.go`：零 LLM 分作用域记忆接口 `Memory`（`user`/`machine`/`project`）与预算受限 `Brief`
- `contracts/im.go`：平台无关 IM 适配接口 `IM`（收消息、发消息、就地 `Edit`、确认卡片）
- `contracts/audit.go`：只追加审计事件 `AuditEvent` 与 `AuditSink`
- `contracts/services.go`：`Clock`、`Directory`/`DirectoryAdmin`、`TaskService`、`Broker`、`GrantStore`、`ConfirmGate`、`VCSAdmin` 接口
- `contracts/httpapi.go`：`meshctl <-> meshd` REST 路由常量、DTO 与 HTTP 状态码映射
- `contracts/fakes/*.go`：全接口内存参考实现（含 `grants.go` 单次 SHA-256 Grant 桩）
- `contracts/contracttest/suites.go`：真实模块必过的 4 套一致性测试（`RunDirectory`/`RunTaskService`/`RunWorkspace`/`RunMemory`）

### `cmd/` — 进程组装入口
- `cmd/meshd/{main,app,bootkey,http_api,migrate,audit_pg,grants_pg,meshd_test,bootkey_test}.go`：云端单二进制组装、启动 RSA 密钥生成与下发、内嵌幂等 SQL 迁移、Postgres 审计/Grant、REST 管理接口与租约清扫
- `cmd/meshagent/{main,register,register_test}.go`：机器端守护进程入口（支持 `mcp-stdio`/`mcp-config` 子模式、`-clis` 多 CLI 自动探测注册、`-key` 密钥文件 `Katieo` 解密自注册与本地 `machine.json`/`mesh.key` 持久化及 `wsclient.NewGit` / `-inmemory` 切换）
- `cmd/meshctl/main.go`：管理员与派单 CLI 入口，转调 `cli.Run`

### `cloud/` — 云端业务实现
- `cloud/identity/{identity,postgres,bootkey_pg}.go`：Postgres 目录服务，令牌与一次性 `/bind` 码 SHA-256 哈希落库、吊销回调及启动密钥分发资格/策略管理
- `cloud/broker/{broker,bootkey,session,rpc,mesh_tools}.go`：`/v1/machine/connect` WebSocket 会话、启动密钥 `Katieo` 握手与老机器自动推送、`TaskOffer` 广播、`Hop<=1` 跨机调用路由与 `MsgKill`
- `cloud/scheduler/{scheduler,postgres,offers,leases,events}.go`：Postgres `SKIP LOCKED` 抢单、`(lease_holder,lease_epoch)` 栅栏、事件幂等与过期清扫
- `cloud/memory/{memory,postgres,memory_test}.go`：Postgres `tsvector` + `pg_trgm` 检索与严格受 `BudgetBytes` 限制的 `Brief` 编译
- `cloud/imgw/{imgw,telegram,router,progress,confirm,bootkey_test}.go`：标准库 Telegram 长轮询网关（含启动密钥 `sendDocument` 推送与 `/key` 命令）、5s 节流编辑与档 2 确认卡片签发 `Grant`
- `cloud/vcs/{vcs,backend,guard,promote}.go`：`/git/` 裸仓库 Smart-HTTP（3 并发信号量、pre-CGI pkt-line 与 `pre-receive` 双重只追加防线及 `Promoter`）

### `machine/` & `cli/` — 机器端与命令行实现
- `machine/daemon/{daemon,keystore,conn,runner,subagent,mcp_http,mcp_stdio,tools,daemon_test}.go`：出站 WebSocket 重连续租、最新启动密钥文件持久化（`mesh.key`）与 `Katieo` 握手、`127.0.0.1:0` JSON-RPC MCP 宿主、15 工具路由及写后自动快照
- `machine/provider/{provider,mcp_config,agy,claude,codex,opencode,gemini,script,job_windows,job_unix,provider_test,mcp_config_test}.go`：统一 MCP 多 CLI 翻译注入（AGY/Claude/Codex/OpenCode/Gemini/Script）与 Windows Job Object（`KILL_ON_JOB_CLOSE`）/ Unix 进程组清理
- `machine/wsclient/{wsclient,git,repo,trailers,offline}.go`：Git `--filter=blob:none` 部分克隆、`--no-cone` 稀疏检出、`SnapshotMeta` Trailer 与 `pending.jsonl` 离线补推
- `cli/{cli,client,commands,mcp_serve,ide_install,ide_store,ide_skill,cli_test,ide_test}.go`：`meshctl` 完整 REST 客户端、常驻 IDE MCP Server（`mcp-serve`）、`agyide`/`gptide`/`cursor`/`vscode` 一键配置与 Skill 安装器及全部子命令实现

### `deploy/`、`.github/`、`docs/` & `test/` — CI/CD、部署、文档与验收
- `.github/workflows/ci-deploy.yml`：每次 Push 跑 `gofmt`/`vet`/`test -race -p 1`（含 Postgres 16 Service）并交叉编译；`main` 经 SSH 自动部署探活
- `deploy/migrations/{0001_init.sql,0002_mvp.sql,0003_boot_key.sql,0004_boot_key_policy.sql,embed.go}`：Postgres 16 表结构、GIN/部分索引、`grants`/`schema_migrations` 表、已连机器/IM 会话与用户密钥分发策略及嵌入式 SQL FS
- `deploy/postgres-2c2g.conf`、`deploy/docker-compose*.yml`、`deploy/Dockerfile*`、`deploy/meshd.service`、`deploy/demo-mvp.ps1`：2C2G 部署配置与 Windows 一键 MVP 演示脚本
- `docs/mvp-security-check.md`：四大系统不变量与依赖/Git 卫生审计报告
- `test/e2e/{p0_flow_test,helpers_test,pg_rest_helpers_test,mvp_real_test,binary_smoke_test}.go`：P0 契约闭环、真栈 8 场景 E2E 与真实三端二进制冒烟测试
- `test/{cloud,contracts,machine}/**/*_test.go`：与源码目录分离的 9 个独立黑盒测试文件（覆盖 `broker`/`identity`/`imgw`/`scheduler`/`vcs`/`fakes`/`wsclient` 公开 API 与契约回归）

### `.agents/` — Agent 工程配置
- `.agents/hooks.json` & `.agents/hooks/state_reminder.mjs`：新会话启动与上下文压缩时强制提醒回读 `.worktree/{design,progress,working}.md` 与 `Architecture.md`
- `.agents/skills/`：仅含 3 个一线编码执行 Skill（`test-driven-development`、`systematic-debugging`、`verification-before-completion`）
