# 接入与恢复契约

## 快照和事件日志

单执行者下，`TaskStore` 先刷新临时快照，再原子替换目标。仅在替换遇到 EACCES、EPERM 或 EBUSY 时，依次等待 10、20、30 毫秒重试同一份数据。其它错误立即上抛。写前保存失败时不会调用处理器，写后保存失败时从磁盘上的未决意图恢复。不要重跑处理器来重试保存。

JSON 和 SQLite 都拒绝写入非有限数值，并在保存与恢复快照时检查计数、时间、写入意图及判定字段。多进程共享任务时需另加互斥与版本检查，或使用同一台机器上的 SQLite 存储。

日志末尾因中断缺少换行时，下一个事件另起一行。两种存储的 `read_trace()` 都跳过损坏的事件，用 `last_skipped_trace_lines` 报告本次跳过的条数。SQLite 先按任务和 `limit` 选取记录，再解码。恢复以快照为准。

归档时保留原任务 ID 的防重放记录。删除终态快照后，同一 ID 可能重新触发写入。即使已停止跟踪，也要保留 `accepted_action` 和对账证据。

初始状态、转换目标、`expected_state` 和 `next_state` 统一拒绝空名称、首尾空白以及制表符、换行等控制符。升级前请检查旧快照中的状态名。

字符串 `"false"` 不能充当布尔值。成功必须与目标核验一致，不能与失败、预演、复验失败或写入锁并存。旧快照缺少核验字段时可读取最后一条历史记录。遇到 `corrupt snapshot` 时保留现场并核对下游，切勿删除快照后重发。字段一致只能排除矛盾，实际结果仍需独立核验。

已成功的任务若复验失败，仍可执行只读探测。即使探测报告达标，也只会得到 `verify_required=true`。再次通过 `verify` 才能恢复成功状态。

## 预演

- `create(..., dry_run=True)` 在临时副本上跟随唯一、安全且允许自动推进的只读步骤。响应的 `plan` 列出已探测步骤，`acts` 给出停点候选。不会调用写处理器或写预演，不保存任务或日志。已有 ID 会被拒绝。
- `act(..., {"dry_run": True})` 只调用独立预演或只读处理器。预演记录持久化的 `last_dry_run`，不改变业务状态、事实或尝试次数。冷启动后 `status` 和 `resume` 保留标记。`verify` 拒绝用预演证明执行，返回 `DRY_RUN_NOT_EXECUTED`，后续真实转换会清除标记。预演回调本身必须无副作用。

```bash
python3 -m examples.deploy_guard.task_cli create --scenario clean_deploy --dry-run
```

## 写入对账

写入前先保存意图，向下游传递操作 ID。处理器捕获超时却无法判断结果时，返回 `TransitionResult(..., outcome_unknown=True)`。仅有错误码不会触发锁定。紧凑响应中 `pending` 是动作名，`pin` 是对账所需的意图 ID。适配器须为当前状态声明只读查询，例如 `diag`。引擎不会凭空生成探测，也不会替使用者决定证据的权威性。

| 权威下游的结论 | 如何继续 |
|---|---|
| 未知 | 保留 pending。允许显式只读动作取样，只合并成功返回的 facts，忽略状态转换和自报成功。禁止重放写入 |
| 已受理，目标尚不能验证 | 调用 `resolve_pending(tid, pin, delivered=True, evidence=ref)`，得到 `accepted`、`ed=true` 和 `gv=false`。读探测和独立验证仍可用，写入继续锁定 |
| 中间步骤已生效，需继续或回滚 | 可信适配器调用 `resolve_pending(tid, pin, delivered=True, evidence=ref, next_state="rollback_needed")`。返回 `step_settled`，只列出候选，不触发动作 |
| 明确从未受理 | 用相同接口传 `delivered=False`，等效于 `reconcile_pending(..., not_accepted=True, evidence=ref)`，重新计算候选 |
| 目标已经独立确认 | 直接 `verify(tid)`。验证器可以从 `task.pending_action or task.accepted_action` 取意图，核对主体、目标和收据 |

写入锁定期间，失败的只读诊断返回 `ed=false`，不合并部分事实。`status` 和 `resume` 保留原写入的送达结论。`learn` 按状态、诊断动作和错误码统计重复失败，预演单独计数。

仅由可信适配器执行对账。传入经核实、可公开记录的证据引用，勿把任意模型文本当作下游证明。ID 不符或证据为空均拒绝。查询无记录可能源于索引延迟，不足以证明从未受理。

运行 `python3 -m unittest discover -s tests -p test_store_crash.py -v` 可在临时目录[复现进程中断](../tests/test_store_crash.py)。保存意图和保存结果各测四个中断点，分别是写前、临时文件写到一半、刷盘后替换前、替换后。恢复只认已提交的快照。意图已提交且无回执时，本例仅在父进程确认子进程停在调用处理器之前才解除锁并重试。测试覆盖单执行者的进程退出，不覆盖断电或多机并发。

可在未决时直接指定 `next_state`，也可先确认受理，再凭同一 `pin` 和新证据继续。后继状态必须不同且有合法动作。各阶段的写入需使用不同动作 ID，已确认的写入在重启后仍禁止重放。回滚仍需显式授权，最终成功须经 `verify` 独立确认。见[分阶段恢复测试](../tests/test_resolution.py)。

### 已受理，无法继续核验

例如下游只提供受理回执，没有结果查询接口。若仍可能拿到结果，保留任务，稍后调用 `verify`。决定永久停止跟踪时，可信适配器可在 `status` 或 `resume` 返回 `can_close=true` 后显式收尾。

```python
view = engine.close(tid, reason="下游不提供结果查询", evidence="receipt-42")
assert view["closed"] and view["ed"] and not view["gv"] and not view["ok"]
```

- 理由和证据引用都必须是非空字符串。理由会显示在 `closed_reason` 中，证据引用写入快照历史，完整模式的 `resume` 可见。两者都请使用脱敏内容。
- `close` 不加入 `acts`，自动链不会替用户作决定。结果未知的 `pending` 和仅有处理器自报成功的 `verify_required` 均无法收尾。超时本身不能证明受理。
- 收尾后 `outcome=closed_unverified`，保留原动作和意图 ID。重启后仍可读取记录，`acts=[]`。再次执行、探测、核验、对账或收尾都返回 `TASK_ALREADY_TERMINAL`。此操作仅结束本地跟踪，不会取消下游作业。
- 用 `task.terminal` 判断是否停止调度。响应中成功、失败、未核验收尾分别由 `ok`（完整模式为 `done`）、`fail`（完整模式为 `failed`）、`closed` 表示。只有成功计入目标达成率。

## 判定准确率

- 紧凑响应 `ok` 等同于任务的 `done`。宿主命令执行成功请另用 `exec_ok`。写入前必须在处理器中复查目标身份、最新授权和观测，条件不符应停止并返回错误码。
- `success_rate` 统计流程宣称成功的比例，`verify_rate` 统计独立核实的正例占全部场景的比例。对外同时给出 **verification_accuracy**、误放行和意外写入次数。准确率计入正确拦截的负例。`unexpected_writes` 按发生意外写入的负例数填写，同一负例内多次写入只计一例。
- `verified` 应排除假成功，`false_positives` 按场景计数。正确正例数不超过预期正例数，总正确数不超过场景数减假成功数，避免重复扣除。汇总计数不能还原重叠事件，发布前应逐例配对。
- `approx_tokens` 对中文请传原文。整数入口只按以 ASCII 为主的字节估算。实际模型花费须使用真实用量。

## 自动推进的例外

仅将只读的放弃或转人工动作声明为 `ActionSpec(..., escape=True)`。它仍然可选，永不自动执行，也不计入正常分支数。多个正常候选停在 `await_decision`，只剩退出动作停在 `escape_only`。

自动链中，低成本只读处理器可返回 `TransitionResult(task.state, error_code="INDEX_LAG", retryable=True)`。仅在原状态、原动作、原风险仍匹配时再读一次，消耗总步数预算。两次调用均进入 auto 和轨迹。外部高成本操作、显式调用、未决写入和所有写动作均不隐式重试。幂等声明本身无法证明这一次写入从未被下游接受。

## 参数和作用域

对需要明确目标的动作，使用 `ActionSpec(..., params=ParamSpec(required=("file",), defaults={"target": "demo"}, aliases={"dest": "target"}, scope=("target",)))`。从 `task_aware` 导入两者。未知参数、别名冲突和遗漏必填项在调用处理器之前以 `INVALID_PARAMS` 拒绝。写入和破坏性动作的 scope 必须显式传入非空字符串。响应的 `resolved` 只回显各参数的来源（explicit 或 default）。带参数契约的动作需显式选择。未声明契约时仍支持原有自由参数。业务类型、目标权限和资源版本仍由适配器核验。

## 强制独立核验与证据时效

创建任务时给引擎传入 `evidence_ttl=60`（秒，可选）。该策略随任务保存，重启后继续执行。写入前递增 `task.generation`，包括结果未知的写入。每次采集时绑定真实回读的代次和 Unix 秒时间。验证器返回例如 `{"ok": True, "stamp": {"generation": observed_generation, "at": captured_at}}`。严禁用验证时的当前时间和代次给旧缓存补戳。适配器负责统一时钟、验证目标和证据来源。

启用后，处理器声称成功只会得到 `verify_required`，不能直接结案或重放。必须用 `verify` 检查同一代、写后、未过期的证据。缺失、未来、错代或过期的正例返回 `STATUS_MISSING`，不合并陈旧事实。写处理器返回非终态错误会保守地保留意图，需对账。默认不启用该策略。TTL 限制每次复验采信的证据年龄，`status` 只读取上次结果。

## 视觉读取预算

`cost_class="vision"` 默认不自动推进。仅在可信只读适配器中同时声明 `safe_auto=True, side_effect="read", cost_class="vision", vision_budget=3`，且无显式门控时，允许自动读取。每次处理器调用最多尝试 3 帧，每帧必须通过 `params["capture"](read_one_frame)` 采集。超额调用在采集前返回 `VISION_BUDGET_EXHAUSTED`。响应 `vision` 和轨迹记录每次帧数与限额，`learn` 汇总 `vision_frames`。不要将自取截图、多帧读取或成本不明的代码标成受控读取。该接口不能隔离任意回调，超时仍需适配器落实。

## 独立评分

部署样例的预期由原始故障条件决定，名称只用于配对。可给评分器传入 `expected="deploy"` 或 `expected="rollback"`，不能将未授权的回滚计作上线。回归测试对四项布尔条件的 16 种组合改名、正序和逆序执行。跨域 X08 报告的 `scripted_check_rate` 为脚本检查通过率，不能代表真实模型的样本外准确率。

## 给 Agent 合并返回

在单执行者、紧凑 ID 模式下，把刚刚生成的 `create` 或 `act` 结果传给 `task_aware.agent.agent_response(engine, step)`。它能附上动作说明，在终态调用验证器；验证有分歧时以最新核验为准，旧响应放在 `step`。只接受可信的即时引擎输出，不接受聊天内容、过期视图或任意外部 JSON。说明查询和复验会产生底层调用与费用。合并响应不会代替授权，也不会执行候选动作。

`python3 -m examples.deploy_guard.interactions` 比较相同的 16 次引擎调用。5 个模拟场景下，对外返回 16 → 8 次，输出 3,536 → 2,607 字节。该实验包含 3 次动作详情和 5 次复验，与预设策略已知动作的基准分开计算。

`facts` 和 `obs` 分开投影，同名字段各自保留来源。`fact_projector` 处理持久事实时看到空的 `obs`。默认用同一规则单独处理观测，此时 `task.facts` 和 `task.obs` 都指向本次观测。若结构或脱敏规则不同，传入 `obs_projector` 从 `task.obs` 选取并转换可公开字段。`discovered` 只返回相应视图中本次探测到的键值，磁盘仍保存原始数据。适配器还应限制摘要、动作说明、错误信息和证据引用中的内容。

## 同机多个进程争抢一个任务

默认文件存储适合单执行者。并发命令可共用独立的本地 SQLite 文件。

```python
from task_aware.sqlite_store import SQLiteStore, SnapshotConflict

store = SQLiteStore(".task_state/jobs.sqlite3", timeout=5)
```

将 `store` 传给 `TaskEngine`。首次保存只允许插入新 ID，之后每次保存必须匹配加载时的版本。引擎先提交写入意图再调用处理器。两个进程拿到同一版本时，只有一个能保存该意图。处理器运行期间不持有数据库事务。事件日志独立提交，允许按任务和条数读取，如 `store.read_trace(task_id="export", limit=20)`。

遇到 `SnapshotConflict`、锁超时或 I/O 异常时，丢弃旧对象，先恢复任务再核对下游。冲突也可能出现在写入之后，不能按异常类型推测是否已送达。不要在写进程仍可能执行时手动解除未决锁。版本检查只覆盖同库同一任务，不提供跨机器协调、不同 ID 间的资源互斥或下游恰好一次保证。下游仍需按业务键去重。

使用全新目录或明确迁移已审计的快照，切勿在已有 JSON 未决任务上直接切换空库。可用 `python3 -m task_aware.evaluate --conformance recovery -- python3 -m examples.minimal.export_job --sqlite` 演练恢复。双进程竞争、锁超时和过期版本见 [测试](../tests/test_sqlite_store.py)。
