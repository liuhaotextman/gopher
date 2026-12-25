# Go Systems Lab — 学习路线与进度

> **学习进度唯一入口**。Codex 每次进入仓库先读 `AGENTS.md` 和本文件，再查看当前代码。本文的勾选项必须经过验收，不能因为已写代码就勾选。

## 1. 总学习目标

- [ ] 熟练解释和应用 Go 的 Goroutine、Channel、Mutex、Context、错误处理及资源生命周期。
- [ ] 能独立实现并测试 TCP/HTTP 服务，正确处理协议边界、超时及连接关闭。
- [ ] 掌握缓存、日志持久化、任务队列、调度、负载均衡和时序数据的核心设计。
- [ ] 能解释至少一次投递、幂等、故障恢复、背压、租约等可靠性设计及其权衡。
- [ ] 会使用 `go test`、`-race`、Benchmark、pprof、故障注入定位和验证问题。
- [ ] 独立完成五个可运行、可测试的组件，并能让部分组件协同工作。
- [ ] 对每个组件输出自己的设计说明、测试证据、已知限制与复盘。

**学习原则**：优先独立设计与编码，AI 负责提问、提示、Review 和验收。**不以功能数量、代码量或日历时间作为完成标准**。

## 2. 当前状态（每次会话首先维护）

| 字段 | 当前值 |
|---|---|
| 当前模块 | B — Mini Redis（A 暂停于 A3-1） |
| 当前阶段 | B3 — 持久化与故障恢复 |
| 当前任务 | B3-1 — 快照或 AOF 子集，模拟崩溃后的恢复行为 |
| 任务状态 | B3-1 未开始（B2-2 已完成并通过验收） |
| 最近验证 | 2026-12-25：`go test -v -race -count=1 ./internal/miniredis/...`（全部通过，1.292s）、`go vet ./...`（通过）、`go test -race -count=1 ./...`（全部通过：`miniredis` 1.290s，`scheduler` 5.325s）。 |
| 当前阻塞 | 无 |
| 下次进入时第一步 | 比较“快照（RDB 子集） vs AOF（追加命令日志）”在实现复杂度、恢复丢失窗口、TTL 持久化语义（相对秒数 vs 绝对截止时间戳）上的权衡，确定 B3-1 的落盘方案与崩溃注入测试策略。 |

> **注意**：上面是默认起点，并不意味着仓库已初始化。每次开始都要核对实际文件和 `git status --short`。

## 3. 里程碑总览

| 模块 | 当前状态 | 验收重点 |
|---|---|---|
| A. Task Scheduler | 暂停 (A2-2 完成，断点在 A3-1) | 有界并发、任务生命周期、重试、恢复与压测 |
| B. Mini Redis | 进行中 (B2-2 完成) | TCP/RESP、KV/TTL、持久化及并发安全 |
| C. Mini MQ | 未开始 | ACK、重复投递、日志、消费组与背压 |
| D. API Gateway | 未开始 | 代理、路由、负载均衡、超时/限流/熔断 |
| E. Mini Monitor | 未开始 | 指标、时序存储、窗口聚合、告警 |
| F. 组件集成 | 未开始 | 协议/接口集成、端到端测试、故障演练 |

### A. Task Scheduler

- [x] **A0-1** 初始化单 Go module，确立包边界，首个 `go test ./...` 通过。
- [x] **A1-1** 单机任务模型与状态机：明确状态转换和错误语义。
- [x] **A1-2** 有界 Worker Pool：提交、执行、取消、优雅退出，无 Goroutine 泄漏。
- [x] **A1-3** 并发/边界测试：竞态检测、队列满、panic 与停止场景。
- [x] **A2-1** 重试、指数退避、超时与幂等策略。
- [x] **A2-2** 基础定时调度（明确时间语义与重复触发策略）。
- [ ] **A3-1** 持久化与重启恢复；用故障注入证明核心行为。
- [ ] **A4-1** 多 Worker 领取、租约、心跳与超时重新派发。
- [ ] **A5-1** Benchmark、pprof、指标、性能瓶颈复盘。
- [ ] **A-DONE** 通过模块验收，写下设计权衡和已知限制。

### B. Mini Redis

- [x] **B1-1** TCP Server：连接生命周期、读写边界、优雅退出。
- [x] **B1-2** RESP 协议子集解析/编码，处理半包、粘包和非法输入。
- [x] **B2-1** 并发安全 KV：`PING`、`GET`、`SET`、`DEL` 等最小命令集。
- [x] **B2-2** TTL 与过期清理，测试时间与竞态边界。
- [ ] **B3-1** 快照或 AOF 子集，模拟崩溃后的恢复行为。
- [ ] **B4-1** Benchmark、内存/锁竞争分析与复盘。
- [ ] **B-DONE** 通过模块验收，记录与真正 Redis 的差距。

### C. Mini MQ

- [ ] **C1-1** 生产/消费模型与内存队列，明确顺序和容量限制。
- [ ] **C1-2** Broker 通信协议、基本生产与消费。
- [ ] **C2-1** ACK、重新投递、可见性超时与重复处理验证。
- [ ] **C3-1** 持久化消息日志与重启恢复。
- [ ] **C3-2** 消费组、偏移量提交与消费进度恢复。
- [ ] **C4-1** 背压、积压实验、吞吐及延迟测试。
- [ ] **C-DONE** 通过模块验收，明确投递语义与已知风险。

### D. API Gateway

- [ ] **D1-1** 基于 Go HTTP 的反向代理与配置路由。
- [ ] **D2-1** 轮询等简单负载均衡与后端健康检查。
- [ ] **D2-2** 超时、取消与谨慎的重试策略。
- [ ] **D3-1** 令牌桶/漏桶等限流机制（选择一种并证明行为）。
- [ ] **D3-2** 熔断状态机与恢复行为。
- [ ] **D4-1** 指标、负载测试、边界与安全复盘。
- [ ] **D-DONE** 通过模块验收，记录故障场景与限制。

### E. Mini Monitor

- [ ] **E1-1** 指标模型与采集端点：Counter/Gauge 等基础类型。
- [ ] **E2-1** 时间序列存储，定义时间戳、保留期限和标签限制。
- [ ] **E2-2** 基础查询与窗口聚合。
- [ ] **E3-1** 简单阈值告警与抑制/恢复策略。
- [ ] **E4-1** 高基数、写入吞吐、查询延迟测试与复盘。
- [ ] **E-DONE** 通过模块验收，解释简化设计的代价。

### F. 集成与总结

- [ ] **F1-1** 为组件定义清晰的通信/集成边界。
- [ ] **F1-2** 至少一条端到端链路（如 Gateway → Scheduler/MQ → Worker）。
- [ ] **F1-3** 用 Monitor 观测至少两个组件的核心指标。
- [ ] **F2-1** 故障演练：重启、网络超时、重复请求、消息积压。
- [ ] **F-DONE** 完成总设计复盘、性能证据和下一轮改进计划。

## 4. 当前小任务卡

> **暂停模块断点（A. Task Scheduler）**：A2-2 与 Review 修复已完成并通过验收（见 2026-12-08 日志）；A3-1（持久化与重启恢复）未开始，恢复前需先定 Pending / Running / Retrying / 终态恢复表、待保存字段及存储格式，再做故障注入测试。
>
> **当前激活任务卡**：B2-2 已按验收标准完成（见 2026-12-25 日志）；任务卡切换到 **B3-1**。

**任务 ID**：B3-1  
**目标**：为 Mini Redis 增加最小持久化子集（快照 RDB 子集或 AOF 子集），并通过模拟崩溃/重启测试证明数据与 TTL 的恢复语义。

**本次范围**：
- 先在快照（RDB 子集）与 AOF（追加日志）之间做选型，明确写入时机（同步 `fsync` / 定期 / 退出时）。
- 明确带 TTL 键在持久化文件中的表示（绝对过期时间戳 vs 相对剩余秒数）与重启时已过期键的恢复行为。
- 模拟崩溃（截断末尾不完整记录、进程重启加载新 `Store`）并验证恢复一致性。

**明确不做**：AOF rewrite / 后台 fork BGSAVE、主从复制、Cluster 分片。

**先思考**：
1. 对比快照和 AOF：写文件途中突然断电（或文件末尾半截记录）时，两者各自怎么发现损坏并恢复，最多丢失多少数据？
2. 如果把 `SET k v EX 10` 原样记进 AOF，5 分钟后重启重放会发生什么？应该怎样记录过期信息？

**验收标准**：
- [ ] 单测覆盖正常重启恢复（含永久键、未过期 TTL 键、已过期键、覆盖/删除操作）。
- [ ] 故障注入测试覆盖末尾截断/损坏记录的恢复或明确报错行为。
- [ ] `go test -v -race -count=1 ./internal/miniredis/...`、`go vet ./...`、`go test -race -count=1 ./...` 全部通过。

**验证命令**：`go test -v -race -count=1 ./internal/miniredis/...`、`go vet ./...`、`go test -race -count=1 ./...`  
**下一任务候选**：B4-1 — Benchmark、内存/锁竞争分析与复盘。

## 5. 学习日志（只追加，不覆盖历史）

| 日期 | 模块/任务 | 实际完成与验证证据 | 学到什么 / 遗留问题 | 下一步 |
|---|---|---|---|---|
| 2026-11-20 | 项目规划 | 创建学习约定与路线文档；代码和测试尚未验证 | 五组件同仓库、先独立后集成；教学优先 | A0-1：确认 module path 并初始化 |
| 2026-11-20 | A0-1 | 确认 module 路径为 `github.com/liuhaotextman/gopher`；建立 `internal/scheduler/` 并在白盒测试模式下运行 `go test -race ./...` 通过 (1.007s)；完成 GitHub 远端推送 | 厘清 Go `internal` 包隔离规则；确认单 Module 多子包架构与白盒测试策略 | A1-1：设计 Task 状态机与生命周期 |
| 2026-11-20 | A1-1 | 实现 Task 状态机、TaskState 枚举、声明式流转表与 RWMutex 并发保护；完成非法跃迁防御、终态 FinishedAt 记录与测试覆盖；通过 `go test -v -race` (1.008s) | 状态机未导出封装防绕过；掌握利用 RWMutex 保护生命周期状态；表驱动覆盖合法与非法流转 | A1-2：设计有界 Worker Pool 与优雅退出 |
| 2026-11-23 | A1-2 | 实现 WorkerPool：固定并发 Worker、有界 Channel 缓冲、任务状态机驱动；使用 RWMutex + sync.Once 保护退出，Stop 时解锁后等待 wg.Wait() 保证 Fail-Fast；测试通过 `go test -v -race` (1.088s, 单测 0.08s) | 理解 Go Channel Drain 优雅停机原理；理解锁粒度控制：避免在 Stop 持锁期间阻塞所有 Submitters；掌握协程池生命周期同步 | A1-3：Panic 恢复、Context 超时提交与边界压测 |
| 2026-11-26 | A1-3 | 抽离 `runTask` 隔离 `defer recover()` 防止循环内 defer 堆积与单任务 panic 致 Worker 退出；统一 `SubmitWithContext` 读锁与 `Stop` 关通道的临界区；补充单 Worker panic 验证、队列满超时取消验证及 `BenchmarkWorkerPool`；`go test -v -race` (5.090s) 与 `BenchmarkWorkerPool` (416.4~447.6 ns/op, 208 B/op, 3 allocs/op) 全部通过 | 掌握 `defer` 的函数级作用域（vs 循环块）；理解 `总容纳量 = Worker数 + 缓冲容量` 与阻塞式 `select` 行为；掌握写锁内关闭 channel + 读锁保护 `select` 写入的无 panic 模式 | A2-1：设计任务重试、指数退避、执行超时与幂等策略 |
| 2026-12-04 | A2-1 | 扩展 `TaskStateRetrying` 状态与流转规则；为 `Task` 增加 `Timeout`/`MaxRetries`/`RetryCount`/`BaseDelay`；实现 `runTask` 协程式执行超时、异步 `retrySubmit` 指数退避+抖动及 `stopCtx`/`retryWg` 停机打断重试；新增超时、重试恢复、重试耗尽、停机打断 4 组测试，`go test -v -race ./internal/scheduler/...` 8 个测试全部通过 (5.115s) | 理解 `context.Done()` 基于关闭 channel 实现广播唤醒，及 `WithTimeout` = `WithCancel` + 定时器；掌握 `retryWg.Add(1)` 同步前置与 `p.wg.Wait()` 先于 `p.retryWg.Wait()` 的并发收尾顺序 | A2-2：基础定时调度与重复触发策略 |
| 2026-12-05 | A2-2 | Review ScheduleAfter 初版；go test -v -race -count=1 ./internal/scheduler/... 现有 8 项通过；临时 overlay 竞态测试验证到期执行一次，两项停机用例失败 | 队列满时 Background 无法取消入队等待，释放 Worker 后任务仍执行；Stop 可早于定时 goroutine 清理返回 | 修复两段等待的取消与退出同步，补充回归验证 |
| 2026-12-05 | A2-2 | 复查 ScheduleAfter；现有 8 个竞态测试及临时测试中的到期执行、两项停机回归、Start 前和 Stop 后调用均通过 | 并发 ScheduleAfter/Stop 检出 isWorking 读写竞争以及 scheduleWg.Add/Wait 排序问题 | 让运行状态检查与登记受同一把锁保护，复验并发停机 |
| 2026-12-05 | A2-2 | ScheduleAfter 复验通过；现有 8 个竞态测试及 5 项临时测试通过，并发停机用例以 -race -count=100 复跑通过 | 状态检查与 Add 共用 workLock，保证已接受任务先登记再等待；defer 按逆序执行，先停止定时器再 Done | 补齐仓库回归测试，明确周期触发语义 |
| 2026-12-05 | A2-2 | 仓库加入 ScheduleAfter 到期仅执行一次和并发停机测试；完整竞态测试 10 项通过，两项新增测试以 -race -count=100 复跑通过 | 用 synctest 验证到期边界；并发用例等待两个调用返回后检查取消状态与执行次数 | 明确 ScheduleEvery 的触发语义及完成判定 |
| 2026-12-05 | A2-2 | 选定 ScheduleEvery 采用 Fixed Rate，忙时跳过；本轮为设计讨论 | 触发时点由固定节拍决定，忙时会少执行若干轮 | 明确忙时状态，设计慢任务与停机测试 |
| 2026-12-05 | A2-2 | 决定 Fixed Rate 的新 tick 可替换仍在等待重试的上一轮；本轮为设计讨论 | 取消需要影响旧轮的重试等待及执行入口；池级 stopCtx 不能用于单轮取消 | 明确重试已开始时的策略，设计取消与执行的并发验证 |
| 2026-12-08 | A2-2 | 实现 `ScheduleEvery`（Fixed Rate、每轮工厂新建 Task、取消未开始旧轮、Running 跳过）；`runTask` 以状态转换作为唯一执行许可；`retrySubmit` 改用每轮 `roundCtx` 并检查 Retrying 转换结果；新增 6 项测试。`go test -v -race -count=1 ./internal/scheduler/...` 16 项通过 (5.3s)；`go test -race -run 'ScheduleEvery|SkipsCancelled' -count=100 ./internal/scheduler/...` 通过 (21.4s)；`go vet ./...`、`go test -race -count=1 ./...` 通过 | 执行许可放在状态机而非 Pool 锁；轮次级取消必须同时替换退避等待与提交 ctx；Fixed Rate 忙时跳过；取消是异步生效；重试前转换失败必须放弃，否则留下无法取消的 timer | A3-1：先定恢复语义与持久化格式 |
| 2026-12-08 | Scheduler Review | `go test -race -count=1 ./...` 和 `go vet ./...` 通过。通过临时 overlay 运行 `go test -race -count=1 -overlay <overlay.json> -run '^TestReview' ./internal/scheduler`（重启用例与其余用例分两次确认），复现四个边界问题。 | 池停止后再次 Start 可导致提交 panic；队列满时阻塞中的普通提交只响应调用方取消；读取 Retrying 后的 RetryCount 存在竞态；周期工厂在停机期间返回时任务遗留 Pending。均待处理。 | 优先定义停止边界并固定满队列回归场景，再继续 A3-1。 |
| 2026-12-08 | Scheduler Review 修复 | 修复满队列停机阻塞、停机后再次启动的 panic、重试计数竞态及周期任务被拒后遗留 Pending。新增 3 项回归测试，并让现有重试停机用例检查一致的状态和计数。`go test -race -count=1 ./...`、`go vet ./...`、`go test -race -run 'CannotRestart|UnblocksSubmit|InterruptsRetry|RejectedDuringStop|ScheduleEvery|SkipsCancelled' -count=100 ./internal/scheduler/...` 均通过。 | 停机信号要在等待写锁前发出，等待入队的提交才能释放读锁；状态和重试计数要在同一锁内更新。 | 回到 A3-1 恢复表。 |
| 2026-12-10 | 模块切换 (A → B) | 按开发者决定暂停 A 模块（A2-2 已完成，A3-1 未开始），保存 A3-1 断点并将当前模块切换为 B — Mini Redis（B1-1 未开始）；B 模块尚未创建代码与测试 | 工作区干净，`internal/scheduler` 与未来 `internal/miniredis` 独立隔离互不依赖 | B1-1：先讨论优雅退出对阻塞 `Read` 与在途请求的处理，再建包实现与测试 |
| 2026-12-14 | B1-1 | 实现 `internal/miniredis.Server`（无锁 CSP 单协程管理连接、`stopChan` 停收新连接、`doneChan` 强关清理、`acceptWg`+`connWg` 同步收尾）与 5 项测试；`go test -v -race -count=1 ./internal/miniredis/...`、`go vet ./...`、`go test -race -count=1 ./...` 及 `./internal/miniredis/...` 50 轮竞态复跑 (12.567s) 全部通过 | 理解 `listener.Close()` 打断 `Accept()`；理解 `close(ch)` 广播 vs 发送阻塞；理解 `stopChan`（拒新连仍允许注销）与 `doneChan`（超时强关/退出管理协程）两阶段语义；掌握先等 `acceptWg` 再 `connWg.Wait()` 防止 `Add`/`Wait` 并发冲突；已知限制：`<-ctx.Done()` 发强关信号后即返回，不阻塞等待 `<-done` | B1-2：先设计 RESP2 协议子集编解码与半包/粘包边界 |
| 2026-12-16 | B1-2 | 实现 `Parse` 初版（`*` 数组/`$` Bulk String/inline）并修复 Bulk 末尾 `\r\n`、`<-1` 负长度、`strings.Fields`、前导 `\r/\n`、裸 `\n` 与行内 `io.ErrUnexpectedEOF`；`go test -v -race -count=1 ./internal/miniredis/...` (1.234s) 与 `go vet ./...` 通过 | 明确非合法帧与裸 `\n` 严格报错策略；确认应由通用 `Decode` 支撑 `Parse`；遗留：`strlen` 与 `readLine` 缺上限、纯空格 inline 未拒、5 类 RESP2 帧 `Decode`/`Encode` 待实现 | 补齐长度上限后，设计 `Resp` 结构并实现 `Decode`/`Encode` 与往返测试 |
| 2026-12-16 | B1-2 | 实现 `Resp.Encode`/`Decode`（5 类 RESP2 帧、`Value` 推断、嵌套数组）及 `TestRespEncodeDecode`/`TestRespDecodeStreamingAndErrors`/`TestRespEncodeErrors`；`go test -v -race -count=1 ./internal/miniredis/...` (1.241s) 与 `go vet ./...` 全通过 | Review 发现：`TestRespEncodeDecode` 缺 `check` 解码断言；`maxParseNumber=1GiB` 过大且缺少数组嵌套深度限制；`Encode` 对未知 `Value` 类型与 `Type==0` 易静默降级或错判；`Parse` 尚未复用 `Decode` 且仍会把 `+`/`-`/`:`/`$` 当 inline；`Decode` 数组内元素遇到 `io.EOF` 未转 `ErrUnexpectedEOF` | 按 Review 清单逐项收紧边界并补全 `check` 断言后，完成 B1-2 验收 |
| 2026-12-16 | B1-2 | 完成 B1-2 边界收紧与验收：分层上限（64KB/64MB/1M/深32）、严格整数解析、`Decode` 数组内部 `ErrUnexpectedEOF`、`Encode` 严格类型校验与循环深度防护、`Parse` 复用 `Decode` 并拒绝非命令 RESP 前缀、补全 10 组 `TestRespEncodeDecode` 解码断言与边界单测；`go test -v -race -count=1 ./internal/miniredis/...` (1.244s)、`go vet ./...`、`go test -race -count=1 ./...` 全部通过 | 理解通用 `Resp.Decode` 支撑命令层 `Parse` 的分层复用关系；掌握 `depth == 0` 正常 `io.EOF` 与内部元素 `io.ErrUnexpectedEOF` 的语义边界；理解预分配切片上限与递归深度防护的重要性 | 进入 B2-1：设计并发安全内存 KV 与最小命令集并接入 `Server` |
| 2026-12-21 | B2-1 | 完成 B2-1 修复与验收：`store.go`（提交 `7eaf342` 引入）中修复 `opGet` 改用 `bytes.Clone` 隔离返回切片、`Set` 关闭分支返回 `StoreIsClosed`；`server_test.go` 新增 `startEchoTestServer` 通过 `NewServerWithHandler` 运行两个旧 echo 测试以匹配默认 RESP 服务器行为。`go test -v -race -count=1 ./internal/miniredis/...` (1.291s)、`go vet ./...`、`go test -race -count=1 ./...` (`miniredis` 1.283s, `scheduler` 5.328s) 全部通过 | 理解单协程 Actor 天然保证多键命令（如 `DEL`）原子性；掌握 `bytes.Clone` 兼顾切片隔离与非 nil 空切片语义；已知后续可关注 `Store.Close()` 未 `wg.Wait()` 等待 `loop()` 退出 | B2-2：先设计 TTL 存储模型、时钟注入与过期清理策略 |
| 2026-12-25 | B2-2 | 完成 B2-2 实现、Review 与验收：`store.go` 通过 `newStoreWithTicks` 注入 `sweepTicks`/`stopSweep`，在 `loop()` 内直接 `select` 消费定期全量清理（`sweepExpired`），`Close()` 增加 `wg.Wait()` 收尾；`ttl_test.go` 补齐不足 1 秒向下取整、过期键 `EXPIRE` 返回 0、混合 `DEL`、惰性清理两表验证、多轮 sweep、`Close` 后 `SetEx`/`Expire`/`GetTTL` 返回 `StoreIsClosed` 及 `Server` 协议边界测试。`go test -v -race -count=1 ./internal/miniredis/...` (1.292s)、`go vet ./...`、`go test -race -count=1 ./...` (`miniredis` 1.290s, `scheduler` 5.325s) 全部通过 | 理解注入 `<-chan time.Time` 在单协程 `loop()` 内消费比另起清理协程更少阻塞与竞态；掌握 `Close` 等待 `wg.Wait()` 后白盒检查内部 map 无竞态；已知限制：当前 `sweepExpired` 全量遍历 `dataExpires`，海量 TTL 键时可能阻塞 `loop()`，且调用方不应主动 `close(sweepTicks)` | B3-1：先做快照 vs AOF 选型与 TTL 持久化语义设计 |

> 日期使用本地实际日期；日志只写真实发生的事。随着记录变多，可将旧记录归档到 `docs/learning-log/`，但本节必须保留最近记录和归档链接。

## 6. 决策记录（ADR 简表）

| 编号 | 日期 | 决策 | 理由 / 代价 |
|---|---|---|---|
| D-001 | 2026-11-20 | 一个 Go module，多组件放在独立的 `internal/` 子包 | 便于学习、统一测试与按需集成；以后可按需要拆模块 |
| D-002 | 2026-11-20 | 默认按 A → B → C → D → E → F 顺序推进，允许主动切换 | 降低同时开发的上下文负担；切换前必须记录断点 |
| D-003 | 2026-11-20 | AI 默认只指导、提问、Review，不接管实现 | 保留独立思考与编码训练；明确请求时可改为代写 |
| D-004 | 2026-11-20 | scheduler 采用白盒测试（`package scheduler`） | 便于直接测试内部私有方法、状态机和锁状态；后续如有向外部暴露的顶层接口再辅以黑盒测试 |
| D-005 | 2026-11-20 | Task.state 保持未导出，通过 State() 只读方法与 TransitionTo() 统一管控 | 防止外部直接篡改状态绕过流转校验与锁保护，确保状态机完整性与并发安全性 |
| D-006 | 2026-11-23 | WorkerPool.Stop() 在修改状态后释放锁，在锁外执行 wg.Wait() | 避免外部 Submit 协程在 Pool 优雅排空期间被阻塞在 RLock 上数秒，确保关闭请求能够瞬间 Fail-Fast |
| D-007 | 2026-11-26 | `SubmitWithContext` 持 `RLock` 进入阻塞 `select`，`Stop` 在写锁临界区内关闭 `taskChan` | 彻底消除“先检查状态解锁、再向已关闭 channel 写入”的并发夹缝 Panic；代价是若 `Submit` 传入无超时 Context 且队列满，Stop 需等待其入队完成 |
| D-008 | 2026-12-04 | 重试引入 `TaskStateRetrying` 状态，通过异步定时器 + `stopCtx`/`retryWg` 重新入队，超时采用协程式 `WithTimeout` | 不阻塞 Worker 协程消费其他任务，且保证 `Stop()` 时能立刻中断退避并零泄漏退出；代价是任务业务代码需自觉响应 `ctx.Done()` |
| D-009 | 2026-12-05 | ScheduleEvery 使用 Fixed Rate，上一轮未完成时跳过该 tick | 保持固定触发节拍，避免同一周期任务重叠和积压；繁忙时会减少执行次数 |
| D-010 | 2026-12-05 | 细化 D-009：新 tick 可以取消仍在等待重试的上一轮，再安排新轮 | 优先处理新一轮，代价是旧轮可能放弃剩余重试；需要协调单轮取消与 Worker 开始执行 |
| D-011 | 2026-12-08 | 以 `Task.TransitionTo(Running)` 的成败作为唯一执行许可；`ScheduleEvery` 只取消 Pending/Retrying 的旧轮，Running 时跳过 tick | 消除取消与 Worker 启动的双重授权；Running 无法安全中断，跳过保证不重叠；代价是忙时少执行、取消异步生效 |
| D-012 | 2026-12-08 | `ScheduleEvery(interval, newTask)` 每 tick 由工厂新建 Task 并返回 cancel；重试退避使用轮次级 `roundCtx` | 避免复用终态 Task；轮次取消只影响该轮而不停止整个池；代价是 Task 增加未导出字段，调用方必须保证工厂不复用实例 |
| D-013 | 2026-12-08 | WorkerPool 单次启动，重复 Start 无操作；Stop 先发出取消信号，再关闭并排空队列 | 阻塞提交可以退出，已入队的普通任务仍会被处理；需要新一轮运行时创建新的池。 |
| D-014 | 2026-12-10 | 暂停 A 模块（断点保留在 A2-2 完成 / A3-1 未开始），提前切换到 B — Mini Redis | 开发者希望优先实践类 Redis 服务；A/B 通过 `internal/` 子包隔离互不依赖，待 B 告一段落或按需再恢复 A3-1。 |
| D-015 | 2026-12-14 | Mini Redis `Server` 采用 CSP 单协程 Actor（`registerCh`/`unregisterCh` + `stopChan`/`doneChan`）无锁管理活跃连接 | 避免在多处维护连接表读写锁；代价是需维护双通道退出顺序与 `select` 防阻塞兜底。 |
| D-016 | 2026-12-14 | `Shutdown(ctx)` 超时后触发 `Done()` 即返回 `ctx.Err()`，不阻塞等待 `<-done` 与管理协程退出 | 严格遵守调用方 `ctx` 截止时间语义；代价是超时返回瞬间强关与协程回收为异步完成，需保证上层不依赖返回即零延迟清理。 |
| D-017 | 2026-12-16 | RESP2 解析采用严格模式（拒绝裸 `\n`、前导 `+` 长度与空白 inline），按行/Bulk/Array/递归深度分层设限，并由 `Resp.Decode` 统一支撑 `Parse` | 避免不同帧类型复用逻辑或漏检 CRLF 造成流错位与 OOM/栈溢出；代价是不兼容非标准客户端发送的裸 `\n` 或 `+` 前缀长度，且严格限制单次请求深度为 32。 |
| D-018 | 2026-12-21 | Mini Redis `Store` 采用单协程 Actor（`reqCh`/`closeCh`）串行执行 KV 命令，读写两侧通过复制/`bytes.Clone` 隔离切片 | 与 Redis 单线程执行模型一致，无锁保证多键命令（如 `DEL`）原子性且便于后续接入 TTL/AOF；代价是单核串行吞吐上限、每次读写多一次字节拷贝。 |
| D-019 | 2026-12-21 | B2-2 TTL 设计：独立 `expires map[string]time.Time` + 注入 `now func() time.Time`；后台协程向 `reqCh` 发清理请求；支持 `EXPIRE`、`TTL`、`SET key val EX seconds`；`SET` 覆盖清除旧 TTL；`now.After(deadline)` 判定过期；`EXPIRE`/`EX` 仅接受正整数秒（`<=0` 报错）；`TTL` 缺失/过期返回 `-2`、永久键返回 `-1`、其余向下取整 | 定期清理只需扫描带 TTL 的键且不增加永久键内存，解耦调度与执行便于测试；代价是须在 `DEL`/`SET`/过期清理处同步维护两张表，且与真 Redis（`>=` 过期、`EXPIRE <= 0` 删除、TTL 四舍五入）语义略有不同。 |
| D-020 | 2026-12-25 | 修订 D-019 清理触发方式：`Store` 通过 `newStoreWithTicks(now, sweepTicks, stopSweep)` 在 `loop()` 的 `select` 中直接消费 tick 执行 `sweepExpired`，并在 `Close()` 中 `wg.Wait()` 等待退出 | 相比额外起清理协程往 `reqCh` 发请求，少一个 goroutine、无发送阻塞与退出竞态，且测试可确定性触发清理；代价是 `sweepExpired` 全量遍历 `dataExpires` 在海量 TTL 键时有长耗时卡顿风险（留待 B4-1 评估抽样），且调用方不得关闭 `sweepTicks` 通道。 |

## 7. 待解决问题 / 停车场

- [x] 确定 module path（已设为 `github.com/liuhaotextman/gopher`）。
- [x] 确定 Go 版本（本机为 `go1.26.7`）。
- [x] 是否按当前默认顺序开展，或先切到其他组件？（2026-12-10 决定先切到 B. Mini Redis，A 保留断点在 A3-1）
- [ ] 何时引入外部存储/依赖？遵循每阶段最小必要原则。

## 8. 会话结束检查清单（给 Codex）

- [ ] 本次已核对代码和进度描述，没有凭空勾选。
- [ ] 当前任务状态、验证命令和结果已更新（如果有实际进展）。
- [ ] 已记录关键知识点、失败原因或架构选择（如果有）。
- [ ] 「下次进入时第一步」已更新为**具体可执行的动作**。

> 本清单是每次会话的操作提醒，不属于永久里程碑；无需为了打勾而提交无意义变更。
