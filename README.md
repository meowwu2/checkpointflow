# CheckpointFlow

一个使用 Python 标准库与 SQLite 的本地任务编排引擎。
用 JSON 定义有依赖关系的文件任务，失败或进程中断后从持久化检查点继续执行，
保留已经记录成功的步骤，并用事件日志解释每次尝试。

适用于本地报告生成、数据处理和可复现的文件流水线。默认串行执行，也支持显式受限并行，
提供确定性 DAG 规划、事务化状态与事件、跨平台运行锁、恢复和一致运行导出 CLI。

## 离线运行

需要 Python 3.11 或更新版本，以及包含 SQLite 的标准 Python 安装。
从仓库根目录运行，无需安装第三方依赖或启动服务。

```sh
python -m checkpointflow --version
python -m unittest discover -v
python tools/build_zipapp.py
python dist/checkpointflow.pyz --version
```

构建生成 `dist/checkpointflow.pyz`；将该文件复制到有 Python 的机器后即可运行。
`pip install .` 是可选的常规打包方式，需要本机已有构建后端或允许下载；上面的 zipapp 路径可完全离线构建。

## 体验一次失败与恢复

```sh
python -m checkpointflow plan examples/recovery.json
python -m checkpointflow run examples/recovery.json --db .local/demo/journal.sqlite --workdir .local/demo/work --run-id demo
```

示例 `fail_once` 步骤会在第一次尝试主动失败，`run` 退出码为 **1**。
已经成功的 `prepare` 步骤及其文件会保留。再执行：

```sh
python -m checkpointflow resume demo --db .local/demo/journal.sqlite
python -m checkpointflow inspect demo --db .local/demo/journal.sqlite
python -m checkpointflow events demo --db .local/demo/journal.sqlite
```

恢复成功后得到 `.local/demo/work/data/source.json`、`report.json` 和 SQLite 日志。
`prepare` 的尝试数仍为 1，`gate` 的尝试数为 2；`events` 按提交顺序展示状态变化。
恢复使用数据库中保存的工作流快照和工作目录，不依赖原始 JSON 文件仍然存在。
同一数据库中的运行 ID 不可重复创建；再次体验时使用新的 ID 和工作目录。

所有命令也可通过 `python dist/checkpointflow.pyz ...` 执行。

## 受限并行执行

```sh
python -m checkpointflow plan examples/parallel.json --workdir .local/parallel/work --jobs 2
python -m checkpointflow run examples/parallel.json --db .local/parallel/journal.sqlite --workdir .local/parallel/work --run-id parallel-demo --jobs 2
```

plan、run、resume 的 `--jobs` 范围为 1—32，默认 1 保持串行。
大于 1 时，从依赖已经成功的步骤中按 ID 选出一波，最多同时执行 jobs 个操作；
本波已领取操作全部结算后才进入下一波。所选步骤的重试等待在本波领取前完成，不保证始终填满并发槽。
恢复时可以改变 jobs，工作流指纹和已有成功检查点、生命周期尝试预算保持不变。

无依赖顺序的写/写或读/写若共享路径、祖先路径或已识别的文件别名，会在新运行创建前拒绝。
读/读共享与有依赖顺序的覆盖允许。并行模式保守视大小写和 Unicode 规范等价名称为冲突，
另拒绝尾随点/空格及冒号等有别名歧义的路径组件；串行模式保持原有路径政策。
可增加依赖明确顺序，或使用不同输出路径。检查只读元数据，仍不防御外部程序并发改动目录或文件。

观察到不能自动重试或已耗尽的失败后停止新领取，已领取操作保存真实结果再停止；
取消同样等待已领取操作完成，不会杀线程或撤销文件。Ctrl+C 会等在途操作结束并保留已提交结果，
输出结构化中断错误并退出 130；无法返回的操作没有硬终止时限。
主线程嵌入调用若安装了自定义 SIGINT 处理器，当前并行模式会在领取前拒绝；CLI 的默认处理器受支持。
并行仍可能重复未确认的副作用，保持至少执行一次语义，不保证固定完成顺序或性能提升。

## 查找运行身份

```sh
python -m checkpointflow runs --db .local/demo/journal.sqlite --status failed --limit 20
```

目录只返回运行 ID、保存的指纹、状态及取消请求。失败或取消记录、空页都正常退出 0。
得到身份后可继续使用 `diagnose`、`attempts` 或 `lineage`；保存的 running 不表示进程仍然存活。
按 ID 的 SQLite BINARY 顺序排列，不按创建时间排序。`--status` 可选，支持 running、succeeded、failed、cancelled。
`--limit` 默认 100、范围 1—1000；有后页时把 `page.next_after` 传给 `--after`，保持同一状态筛选。

每页是独立只读快照。翻页期间新插入且 ID 小于等于游标的记录会被跳过，较大 ID 可进入后页；
状态变化也可能让记录进入或离开筛选，不保证固定全库目录。更换筛选应从头开始。
查询不读取工作流定义、任务、事件、结果或产物，不取运行锁或升级旧库。
返回行数有界，不保证元数据字节数或全部 SQL 扫描量；稀疏状态筛选可能扫描较多身份。
设计见[运行目录分页](docs/design/0019-run-catalog-pages.md)。

## 跨运行定位当前失败步骤

```sh
python -m checkpointflow failures --db .local/demo/journal.sqlite --limit 20 --error-limit 200
```

返回当前 failed 检查点的运行 ID、任务 ID、运行状态、取消请求、累计次数和错误摘要。
可选 `--run-status running|succeeded|failed|cancelled` 筛选运行状态；累计次数含继承预算，本地真实开始仍看 attempts，来源看 lineage。
恢复开始或成功后，该步骤会离开当前失败列表；历史失败仍保留在 attempts/events 中。找到失败或空页都退出 0，参数或日志错误退出 2。

按运行 ID、任务 ID 的 BINARY 顺序排列。`page.has_more` 为 true 时，将 `next_after` 的两个值分别传给 `--after-run`、`--after-task`，保持同一筛选。
`--limit` 默认 100、范围 1—1000；`--error-limit` 默认 500、范围 1—4096 个字符。SQL 直接截取错误，`error_truncated` 标明省略后缀；嵌入 NUL 也会使前缀提前结束并标记。
每页独立快照，失败恢复、状态变化和新 ID 可影响后页，不保证固定集合。查询不读定义、结果、事件或产物，不取执行锁或升级日志。
行数与错误字符有界，身份字节和全部 SQL 工作量不保证有界。详情见[当前失败定位](docs/design/0020-current-failure-pages.md)。

## 分页查看历史

长运行可以按原始事件序号读取一小段：

```sh
python -m checkpointflow events demo --db .local/demo/journal.sqlite --limit 100
```

输出增加 `page`，包含 `after`、`through`、`next_after` 和 `has_more`。
首次默认从 0 开始，`through` 固定为该运行当时最后一条事件的序号。
`has_more` 为 true 时，下一页同时传入返回的 `next_after` 和同一个 `through`：

```sh
python -m checkpointflow events demo --db .local/demo/journal.sqlite --limit 100 --after 189 --through 246
```

示例数字需替换为实际返回值。重复至 `has_more: false`、`next_after: null`，
即可读完固定前缀；翻页期间新增的事件不混入该窗口。序号在不同运行间共享，允许间隙。
要读取新增历史，以旧 `through` 为 `--after`，省略 `--through` 捕获新上界。
`--limit` 为 1—1000；游标为非负 64 位 SQLite 整数，`after <= through`，
显式上界不得超过该运行当前最后序号。游标选项必须与 `--limit` 一起使用。

每页用独立只读快照，不取得执行锁、不恢复任务；最多返回并解码 limit 条事件。
限制行数而非单条载荷字节数。游标只适用于同一日志及运行，固定前缀依赖正常追加，不防御人工改写或数据库替换，
也不提供跨页一致的当前检查点；完整一致记录使用 `export`。
不带分页选项时保留原来的全部事件输出，格式不变。

## 解释未完成步骤

```sh
python -m checkpointflow diagnose demo --db .local/demo/journal.sqlite
```

`diagnose` 在一个只读快照中比较保存的定义与检查点，列出未成功的直接依赖、
累计尝试和剩余预算、持久化最早时间及等待秒数，并汇总原状态与原因数量。
失败示例中，`gate` 可显示 `failed_attempt`，下游显示 `dependencies` 和具体阻塞步骤。
原因还区分 `completed`、`retry_exhausted`、`retry_wait`、异常未来时间 `retry_clock_anomaly`、
`cancel_requested`、`run_cancelled`、`recorded_running` 和 `ready`。

`ready` 仅表示日志中的依赖、预算和时间条件满足，不保证有活动执行器或立即开始。
`recorded_running` 也可能是进程退出遗留，查询不会恢复它；`failed_attempt` 不从错误文字推断自动重试决定。
无 retry 策略时上限和剩余次数为 null，保持原有人工恢复政策。
`evaluated_at` 是比较截止时间使用的 Unix 时间，等待数字随墙钟变化。

命令不读取产物、运行锁、任务结果或全部事件，不要求原定义文件和工作目录仍然存在，
也不升级旧日志或改变尝试预算。文件证据可用 `check` 或 `preflight` 查看，逐次事件可用 `events` 查看。
诊断失败/取消运行正常退出 0；日志、定义或检查点不合法时退出 2。

## 查看某个步骤的历次尝试

```sh
python -m checkpointflow attempts demo --task gate --db .local/demo/journal.sqlite --limit 100
```

`attempts` 将历史开始与成功、失败或中断事件对应起来，保留每次的原错误、时间和全局序号。
恢复示例的 gate 可看到第一次 failed、第二次 succeeded；查询不读取成功结果或改变当前检查点。
`elapsed_seconds` 是带时区事件时间的墙钟差，不是纯执行耗时。时间非法或反转时返回 null 并给出 time_issue，
尚无结束事件时也不使用当前时间补造耗时。`recorded_running` 只表示指定历史前缀内没有结束，不证明进程仍活着。

page 中有后页时，将 next_after 作为 `--after`，并同时携带首次返回的 `--through`。
该游标是开始事件的原始 seq，limit 默认 100、范围 1—1000，允许跨任务的序号间隙。
固定上界会排除后来追加的完成和新尝试；省略上界则重新捕获当前末尾。
游标仅用于同一日志及任务，限制返回尝试数，不限制载荷字节数或全部 SQL 扫描量。
命令只读、无需执行锁，不要求原始定义或工作目录存在；完整原始决策仍通过 `events` 查询。

## 派生谱系与预算

```sh
python -m checkpointflow lineage child --db .local/demo/journal.sqlite --task gate --limit 20
```

从指定身份向源回溯，显示直接子身份和每个运行的预算摘要。`--task` 可选，给出该步骤的细节。
`attempts` 是检查点累计次数，`inherited_attempts` 来自创建时的来源记录，`local_starts` 只统计当前身份的真实开始事件。
逐任务核对累计次数等于继承加本地次数；不一致时报告 `ok: false` 并退出 1，不补造执行历史。

`--limit` 默认 20、范围 1—100。`ancestry.complete: false` 表示未走到根，
可从 `next_source_run_id` 发起另一次查询；每次使用独立快照。截断本身不导致退出 1。
读取同一只读快照中的元数据、计数与派生事件，默认不加载普通事件载荷。不加载定义、任务结果或文件，不取得运行锁或升级旧库。
限制返回节点数，不限制任务数量、载荷字节或全部 SQL 扫描量；定位子身份仍扫描全日志的派生事件。
结构损坏、重复关系、可见循环和非法参数退出 2。详情见[谱系与预算设计](docs/design/0018-lineage-budget-audit.md)。

需要核对生命周期编号时，显式追加 `--verify-starts`：

```sh
python -m checkpointflow lineage child --db .local/demo/journal.sqlite --task gate --verify-starts
```

它扫描返回节点的全部本地开始载荷，按继承次数加 1、加 2 等逐项核对，定位条数相同仍可能存在的重复、跳号或重排。
`start_audit` 返回 checked/invalid 和最早 first_issue，选定任务也有独立摘要；--task 不缩小核验范围。
非法载荷、编号差异、复用成功任务出现本地开始，或开始早于派生时报告 ok:false、退出 1，原记录不改写。
`budget.inconsistent_tasks` 仍是原计数对照，显式模式的 run/task consistent 与顶层 ok 同时包含编号要求。
不返回完整载荷或全部错误列表，不核验未返回的祖先，也不认证全部历史或完成事件。
Python API 为 `lineage_run(..., verify_starts=True)`，严格接受 bool；缺省查询的 JSON 保持。
详情见[开始编号核验](docs/design/0024-lineage-start-verification.md)。

## 有界自动重试

任务可以增加 `"retry": {"max_attempts": 3, "delay_seconds": 0.1}`，
在暂时错误后自动等待并重试。例如：

```sh
python -m checkpointflow run examples/retry.json --db .local/retry/journal.sqlite --workdir .local/retry/work --run-id retry-demo
python -m checkpointflow events retry-demo --db .local/retry/journal.sqlite
```

该示例在一次 `run` 中完成，`gate` 尝试两次，成功的 `prepare` 只执行一次。
`max_attempts` 是整个运行中该任务已开始的总次数（1—100），包含首次、中断及恢复尝试；
不会因为再次 `resume` 而刷新。`delay_seconds` 是基础等待秒数（0—60，默认 0），缺省策略采用固定等待。
达到上限时运行失败，重复恢复不再执行该任务；成功任务仍然保留。

可选的 `"backoff": {"factor": 2, "max_delay_seconds": 10}` 放在 `retry` 内，将等待变为有上限的指数退避。
因子为 2—10，上限为 0—60 秒且至少等于基础等待。基础等待 2 秒时，尝试 1—4 失败后分别等待 2、4、8、10 秒。
次数使用生命周期尝试编号，包含中断后的进展；已提交的截止时间在恢复时继续生效，等待事件记录本次实际延时。
`examples/backoff.json` 提供可离线运行的定义，其 `fail_once` 示例在第一次等待后成功。

只有显式暂时错误和 OS 的 `EAGAIN` / `EBUSY` / `EINTR` / `ETIMEDOUT` 自动重试。
缺失文件、权限、磁盘满、路径校验、内容冲突及一般程序异常立即失败。
未耗尽时可在解决问题后手动恢复；未配置 `retry` 时保持原有的失败后手动恢复行为。
等待期间先提交失败和重试决策，再释放 SQL 事务，但保留运行锁。
已提交的重试等待保存最早执行时间；等待中退出后恢复只等待剩余时间，不刷新次数预算。
采用 Unix UTC 时间，大幅时钟回拨或非法截止时间会报错，不提前执行或无限等待。
重试仍可能重复副作用，不代表 exactly-once。

## 取消运行

```sh
python -m checkpointflow cancel demo --db .local/demo/journal.sqlite
python -m checkpointflow inspect demo --db .local/demo/journal.sqlite
```

`cancel` 持久化请求，不必等待执行器的运行锁。没有正在执行的步骤时立即确认；
已有步骤领取时，`cancel_requested: true` 表示等待该步骤完成，执行器记录其真实结果后停止领取后续步骤。
重试等待会分片检查请求。程序不会杀掉操作、撤销文件或重置成功检查点与尝试数。

确认后运行状态为 `cancelled`，请求标志为 false，未开始步骤和失败原因保留，尚存等待清除。
重复取消无新事件；成功运行的取消是无变化操作。取消后的 `resume` 返回终态，不再执行；需要重做时显式新建运行。
`cancel` 接受请求或无变化退出 0；`run` / `resume` 遇到取消退出 130；查询已取消运行仍正常退出 0。

## 从取消检查点创建新身份

```sh
python -m checkpointflow fork demo --run-id demo-next --db .local/demo/journal.sqlite
python -m checkpointflow resume demo-next --db .local/demo/journal.sqlite --preflight
```

`fork` 要求源已确认取消，并强制核对已记录的成功输入、产物及显式声明的输入基线。省略 --workdir 时新身份沿用同一日志、固定定义和工作目录，
复用成功检查点，继承所有累计尝试次数，其余步骤转为 pending。耗尽预算仍然有效，随后显式恢复目标即可继续。
每个源在同一日志内只允许一个子运行，子运行取消后可继续派生，形成预算连续的链。

返回值中的 `fork` 标明来源和继承政策，目标事件 `run_forked` 保存复用任务及继承计数。
目标的检查点计数与诊断计数包含继承预算，`attempts` 只列出本地实际开始的尝试，来源历史仍在源运行中。
创建成功退出 0，文件证据拒绝时标准错误含完整 `preflight` 报告并退出 1，身份或日志错误退出 2。

源导出及其原终态保留。文件证据在创建时核对，之后文件仍可能变化，恢复目标时可以再选择 `--preflight`。
其他独立运行与备份副本仍需避免同时写入相同工作目录。

## 检查已发布的文件

```sh
python -m checkpointflow check demo --db .local/demo/journal.sqlite
```

`check` 对照已保存的大小与 SHA-256 检查成功的 `write_json` / `collect` 产物，
报告匹配、缺失、内容变化、非法元数据、不可读或非常规文件。它不执行任务、不修复文件，
也不重置成功检查点；原始工作流 JSON 已删除时仍可使用。
JSON 中包含逐项期望/观测值、跳过原因、计数和总体 `ok`。
`hash_file` 的结果属于输入读取，未成功的输出任务也不会作为已确认产物检查。

检查发现差异时退出 1，全部匹配退出 0，数据库或定义错误退出 2。
`ok` 仅表示检查范围内的文件匹配，仍需查看运行 `status` 和跳过项：
失败运行的部分输出可能完好，零个可检查产物也可能返回 `ok: true`。
这是当次只读诊断，不是持续监控；并发外部修改仍可能影响观察结果。

## 恢复前查看文件证据

```sh
python -m checkpointflow preflight demo --db .local/demo/journal.sqlite
```

`preflight` 在同一个检查点快照中选取成功的产物和 `hash_file` 读取记录，检查对应文件的大小和 SHA-256。
输入条目带有声明路径、当前解析路径和直接依赖该步骤的任务状态。成功读取的声明路径改指另一个位置时，会报告 `retargeted`。
未成功的哈希步骤单列在 `unobserved_inputs`，保留其未观测状态。

退出码 0 表示所有已检查条目匹配。若 `summary.checked` 为零，报告只说明当前没有可比对的文件证据。
差异或单项无法验证时退出 1，数据库或检查点错误退出 2。文件系统观察发生在读取数据库快照之后。
报告用于在单独调用 `resume` 前查看历史证据，恢复仍遵循既有检查点和重试规则。

也可以在继续运行时显式启用文件准入：

```sh
python -m checkpointflow resume demo --db .local/demo/journal.sqlite --preflight
```

运行锁内的预检通过后，程序才可写打开日志并恢复步骤。已观测或显式声明的差异、不可验证条目会拒绝本次恢复，
标准错误 JSON 中的 `preflight` 保存完整报告，退出码为 1。拒绝时保留旧日志版本、检查点和尝试预算。
未声明预期指纹的未观测输入仍是信息项，零条可检查证据也允许继续。策略比较历史指纹及显式声明，后续合法覆盖也可能导致拒绝。
已成功或取消的运行沿用原流程，探测期间到达的取消请求优先处理。文件在检查后仍可能变化。

## 声明外部输入的预期指纹

`hash_file` 可选 `params.expected`，严格包含非负整数 `bytes` 和 64 位小写 `sha256`。
它随工作流指纹固定，读取不匹配时该尝试失败且不会记录成功或自动重试；修正文件后可正常恢复。
示例先准备内容为 hello 加换行的外部文件：

```sh
python -c "from pathlib import Path; p=Path('.local/declared/work'); p.mkdir(parents=True,exist_ok=True); (p/'input.txt').write_bytes(b'hello\n')"
python -m checkpointflow run examples/declared-input.json --db .local/declared/journal.sqlite --workdir .local/declared/work --run-id declared
python -m checkpointflow preflight declared --db .local/declared/journal.sqlite
python -m checkpointflow resume declared --db .local/declared/journal.sqlite --preflight
```

第一次 gate 故意失败，run 退出 1。尚未执行的 digest 仍能通过声明检查；改动输入后，预检和显式恢复准入会拒绝。
`declared_inputs` 的 `source: definition` 区分声明检查与成功读取，它仍保留在 `unobserved_inputs`。
成功后以历史路径和指纹检查，在 `inputs` 中附 `declared_expected`，不重复读文件；没有声明时旧预检格式保持。

声明表示已知内容要求，不是自动采集或来源认证。未成功阶段没有历史解析路径，同样字节的改指不能由内容声明识别；
成功后的历史改指检查保持。没有显式覆盖关系时，合法后续覆盖仍按保守策略报告差异。
默认恢复不扩大探测范围，已成功步骤不会隐式重跑；但新执行的声明读取会检查自身内容。
详见[声明输入设计](docs/design/0021-declared-input-fingerprints.md)。

## 从指定输入采集基线

准备文件后，可以生成带 expected 的独立工作流：

```sh
python -c "from pathlib import Path; p=Path('.local/baseline/work'); p.mkdir(parents=True,exist_ok=True); (p/'input.txt').write_bytes(b'hello\n')"
python -m checkpointflow baseline examples/capture-input.json --workdir .local/baseline/work --task digest > .local/baseline/pinned.json
python -m checkpointflow run .local/baseline/pinned.json --db .local/baseline/journal.sqlite --workdir .local/baseline/work --run-id captured
python -m checkpointflow resume captured --db .local/baseline/journal.sqlite --preflight
```

PowerShell 保存 JSON 时，把重定向换成 `| Out-File -Encoding utf8 .local/baseline/pinned.json`。
保存到另一个新文件，并检查 baseline 的退出码；shell 在失败时也可能已创建空输出文件。
示例 run 中 gate 首次故意失败，随后恢复。生成的新定义可单独加载，原模板和输入字节不变。

每个输入用一个 `--task ID` 显式选择，只接受 hash_file。全部选择校验并采集成功才输出完整 JSON，
已有 expected 匹配时保持相同规范定义；差异会拒绝，显式 `--replace-expected` 才在新输出中替换。
命令不创建运行、事件、次数或工作目录，不把采集当作任务成功。
文件分别观察，结果不是跨文件快照，执行和预检仍会复核声明。
Python API 为 `baseline.capture_inputs(workflow, workdir, ("digest",))`，返回新的 Workflow。
详情见[显式基线采集](docs/design/0022-explicit-baseline-capture.md)。

## 已声明的有序输入覆盖

当输入被后续步骤有意覆盖时，在 hash_file.params 中显式指定 `"superseded_by": "writer"`。
writer 必须使用 write_json 或 collect，经 needs 传递依赖读取步骤，且两个路径解析到同一位置。

```sh
python -c "from pathlib import Path; p=Path('.local/supersession/work'); p.mkdir(parents=True,exist_ok=True); (p/'input.bin').write_bytes(b'before')"
python -m checkpointflow run examples/supersession.json --db .local/supersession/journal.sqlite --workdir .local/supersession/work --run-id replaced --jobs 2
python -m checkpointflow preflight replaced --db .local/supersession/journal.sqlite
python -m checkpointflow resume replaced --db .local/supersession/journal.sqlite --preflight --jobs 2
```

示例 run 在覆盖后由 gate 故意失败，退出 1。预检核对成功读取和生产者的历史路径、生产者当前声明路径、
成功结果与当前内容；证据全部成立时，输入为 `superseded`，`supersession.status` 为 `verified`，
summary 单列计数并允许显式恢复。原输入指纹及读取结果保留，两个成功步骤均不重跑。

未完成或失败的生产者不能证明覆盖；若覆盖尚未发生，原输入仍匹配即可准入。
改指、当前内容漂移、非法结果或未成功读取不能由关系补成成功证据。
没有关系的旧定义仍按原保守规则报告；check 仍核对全部成功产物，不推断多生产者替代链。
文件观察不是跨文件原子快照。详情见[显式覆盖证据](docs/design/0023-explicit-input-supersession.md)。

## 日志一致性备份

先准备一个已有的私有备份目录（例如 `.local/backups`），再执行：

```sh
python -m checkpointflow backup --db .local/demo/journal.sqlite --output .local/backups/demo-copy.sqlite
python -m checkpointflow check demo --db .local/backups/demo-copy.sqlite
```

`backup` 复制整个日志，包含所有运行、状态和事件，以及活动 WAL 中已提交的数据。
成功生成一个独立 SQLite 文件，返回绝对路径、字节数和 SHA-256；源运行状态不变。
目标必须不存在，父目录必须已存在。源日志、伴随文件及任一运行的工作目录都不能作为备份目标。
最终发布也拒绝覆盖抢先出现的文件。成功退出 0，错误退出 2。

备份不复制产物，也不改写保存的绝对工作目录。需要续跑时，先停止原执行器，
检查原工作目录与备份，再显式使用 `resume ... --db BACKUP`；不要让源日志与备份同时在同一目录执行。
程序不会自动覆盖源日志、修复文件或重新执行成功步骤。

当前日志 schema 为 v3，保存重试最早时间与原生取消状态。`run` / `resume` / `cancel` 可写打开旧 v1/v2 时会事务升级，
保留定义、检查点、尝试和事件，旧记录没有最早时间，不补造历史等待。
`inspect`、`diagnose`、`attempts`、`events`、`check`、`preflight`、`export` 和 `backup` 可直接读取 v1/v2，备份保持源版本。
需要保留旧版程序可用的副本时，可先用 `backup` 备份，再执行恢复。
迁移事务失败会回滚结构、数据和版本；迁移提交后的连接配置错误应单独排查。
为避免重建时丢失扩展，旧库的视图、触发器、runs 非自动索引及非标准表内约束会明确拒绝升级。
升级前应停止仍在运行的旧版执行器，旧程序不会识别取消协议。

## 审阅日志里的文件清单

```sh
python -m checkpointflow manifest demo --db .local/backups/demo-copy.sqlite
```

清单从同一只读快照整理成功 hash_file/write_json/collect 的历史相对路径、大小、SHA-256 和来源任务。
files 中同一路径的不同历史指纹保留为多个 versions；它们不按时间排序，也不会替用户选择最新内容。
未成功读取列入 unobserved_inputs（声明 expected 与读取证据分开），尚未成功输出列入 unobserved_outputs。
显式 superseded_by 仅列为未核对关系，当前目标仍要用 preflight 核验。references.attempts 是累计次数，可包含派生继承。

可重复 --task ID 只选择指定文件任务，或使用 Python manifest.build_manifest 的 task_ids 参数传入任务 ID 元组。
默认选择全部已知文件任务，最多 1000 个；超量须缩小选择，不静默截断。结果元数据每条最多 16 KiB UTF-8，
SQL 另设存储编码守卫；固定定义、身份/声明和全部任务元数据不受这个结果载荷上限限制。

命令不读取工作目录内容、事件或错误正文，旧目录不可用时也能生成；scope.files_checked 始终为 false。
有效清单即退出 0，多个版本、零文件或 complete_file_tasks 都不代表完整备份或当前文件匹配，配置/日志错误退出 2。
历史路径是 POSIX 相对标签，须经当前宿主校验才能用于复制；清单不会复制文件、覆盖目的地、升级旧库或创建运行。
详情见[历史文件证据清单](docs/design/0028-recorded-file-manifests.md)。

## 按成功任务显式核对文件版本

在上面的覆盖示例中，writer 和 reader 指向同一路径的不同历史版本，可分别核对：

```sh
python -m checkpointflow verify-files replaced --db .local/supersession/journal.sqlite --workdir .local/supersession/work --task writer
python -m checkpointflow verify-files replaced --db .local/supersession/journal.sqlite --workdir .local/supersession/work --task reader
```

生产版本仍在时，第一个命令退出 0，第二个因旧输入字节不匹配而退出 1。可把 --workdir 换成自行复制的候选目录。
--task 和 --workdir 均必填，任务必须有成功文件记录；可重复选择不同路径或同一版本的多个来源。
同一路径要求不同指纹的组合退出 2，不按 manifest 的版本排序挑选最新，也不把未成功任务的 expected 当成读取证据。
Python API 是 filecheck.verify_files(database, run_id, workdir, task_ids=("writer",))。

报告保留历史指纹与来源，显示当前解析位置和观察，区分缺失、漂移、非常规、不可读、非法和改指。
同字节改指到另一路径也会拒绝且不读取内容；宿主不兼容的历史名称是配置错误，旧保存根不会被读取。
它按历史已解析路径核对候选文件，不重新解析原声明别名；scope.declared_paths_checked/execution_admission 均为 false。
即使旧版本匹配或全部所选文件匹配，完整 preflight 仍可拒绝，superseded_by 仍须独立核对。

这是只读复制参考，不复制文件、取运行锁、应用映射或更改预算。日志证据与逐文件观察有时点边界，后续文件仍可能变化。
详情见[显式检查点文件版本核对](docs/design/0029-selected-checkpoint-file-versions.md)。

## 复制所选版本到全新目录

```sh
python -m checkpointflow copy-files replaced --db .local/supersession/journal.sqlite --workdir .local/supersession/work --output .local/supersession/copied --task writer
python -m checkpointflow verify-files replaced --db .local/supersession/journal.sqlite --workdir .local/supersession/copied --task writer
```

copy-files 只复制明确选择的成功版本，示例只包含 writer；需要其他成功文件时应明确加入对应 --task。
NEW 输出目录必须不存在且父目录已存在，已有文件、空目录或失败目录都拒绝，不覆盖。输出须与当前源目录和日志分离。
Python API 为 copying.copy_files(database, run_id, workdir, output, task_ids=("writer",))。

每个文件先核对源，复制时重新验证实际字节和身份，暂存 flush/fsync 后独立核对，再以不覆盖方式发布并复核最终文件。
复制内容不保留权限/mtime/链接拓扑，不改变原日志、运行或累计次数，也不自动复制未选择文件。
它是分文件发布：后续失败会保留已核对前缀、未完成暂存和目录，不会递归删除或回滚整个输出。
成功 0（清理失败可能带 warnings）；来源或复制失败 1，stderr.copy 带 output_created/phase 和逐文件 published/verified；
配置/占用错误 2，中断 130。published=null 表示接受情况不确定，不能据此删除目标；失败后请保管输出，另选新目录重试。

复制成功不是完整备份或恢复准入，旧版本复制也可能无法通过完整 preflight。完整日志另用 backup，恢复仍遵守取消源与显式映射政策。
调用方应停止原执行器并避免并发改写源/输出目录；当前没有目录级原子发布或跨文件快照保证。
详情见[所选文件复制与分文件发布](docs/design/0030-selected-file-copy-publication.md)。

## 只读复核已保存的复制报告

将 copy-files 成功 stdout 或失败/中断时的完整 stderr 保存为 UTF-8 JSON 后，可检查明确指定的现有目录：

```sh
python -m checkpointflow check-copy saved-copy.json --workdir .local/supersession/copied --max-entries 1000
```

支持原 selected-file-copy v1 报告及含 copy 的 FileCopyError/FileCopyInterrupted 错误包装。
PowerShell 保存时使用 `Out-File -Encoding utf8`；带 UTF-8 BOM 的报告可读。API 为
`copycheck.check_copy(report_dict, workdir, max_entries=1000)`，文件加载另用 `copycheck.load_copy_report(path)`。
报告根只作标签，实际读取 --workdir，原日志和源目录可离线。指纹和进度作为声明参考，不认证来源、历史或文件归属。

新报告分别列出 target/staging 的当前匹配、缺失、漂移、非常规、链接、不可读或非法状态，保留原 published/verified/phase。
同字节的目标即使匹配，原 published=null/false 仍不变。selected_bytes_match 仅表示所选目标字节匹配；
ok 还要求已报告暂存为匹配或缺失、目录枚举完整且根检查无异常。它不授予恢复、覆盖或删除许可。
枚举只读元数据，不读取未列出文件的内容；目录内链接/重解析点不跟随，unlisted 不推断是谁创建。

文件输入最多 8 MiB，严格拒绝重复 JSON 键和非有限数字；引用部分须为 v1 的一致进度及合法指纹。
最多 1000 个文件，单标签最多 4096 UTF-8 字节，目标/相对暂存标签合计最多 2 MiB，保守拒绝别名与祖先冲突。
--max-entries 为 1..10000，默认 1000，计入已知文件和目录；截断明确 complete=false，不提供跨次固定枚举。
条目数不限制全部指纹字节或耗时。退出 0 表示上述核对范围通过，差异/无法核对/枚举截断返回 JSON 并退出 1，
参数/报告/根错误退出 2，中断 130。没有报告的硬退出不自动重建证据；原失败目录仍不能继续复制，不作任何清理。
调用方须停止写入；报告不是跨文件原子快照。详见[保存复制报告的只读复核](docs/design/0032-saved-copy-reconciliation.md)。

## 在新目录预演备份文件证据

停止原执行器、取得上节日志备份，并自行复制文件到新的目标目录后，可以只读核对：

```sh
python -c "import shutil; shutil.copytree('.local/demo/work','.local/mapped-work')"
python -m checkpointflow preflight demo --db .local/backups/demo-copy.sqlite --workdir .local/mapped-work
```

目标须已存在且与日志分离。命令使用备份里的固定定义、历史相对路径及指纹，检查目标中的成功产物、输入声明和历史读取，
复用已有改指/覆盖证据政策；原目录可以不可用。mapping.mode 为 preview，分别显示保存根标签和实际检查的目标位置。
保存根可为 POSIX/Windows 绝对标签，文件名仍按当前宿主规则核验；这不提供跨平台执行保证。

预演匹配退出 0，差异退出 1，配置错误退出 2；零证据仍须结合 summary.checked 和 unobserved_inputs 判断覆盖范围。
它不复制文件或修改日志，不创建运行、升级旧库或改变 resume 的工作目录。
随后的 resume 仍使用各自固定快照目录；若要应用映射，使用下方的显式新身份创建。
Python API 为 `integrity.preflight_mapped_run(database, run_id, target)`，未指定 --workdir 的原预检 JSON 保持。
详情见[异地目录只读预演](docs/design/0026-mapped-preflight-preview.md)。

## 显式创建在新目录继续的身份

停止原执行器并备份/复制文件后，在备份日志中显式准备取消源，再创建新身份：

```sh
python -m checkpointflow cancel demo --db .local/backups/demo-copy.sqlite
python -m checkpointflow fork demo --run-id mapped-demo --db .local/backups/demo-copy.sqlite --workdir .local/mapped-work
python -m checkpointflow resume mapped-demo --db .local/backups/demo-copy.sqlite --preflight --jobs 2
```

`fork --workdir` 要求源已确认取消、目标身份不存在、目标目录已存在。它在有序双运行锁内检查目标的历史文件/声明/覆盖证据，
再原子创建新快照和来源；核验后源定义或检查点值变化会拒绝。旧根可不可用，也可为另一平台的绝对标签，文件操作仍遵循当前宿主规则。
命令不复制文件或执行任务；源快照、检查点和事件保留。成功结果复用，其余任务 pending，所有尝试次数继承，耗尽预算不会重置。

`forking.fork_mapped_run` 是对应 Python API。返回 fork.mapping 标明源/目标根，run_forked 的来源版本为 2，lineage 映射节点也显示 mapping。
省略 --workdir 仍产生版本 1，旧 JSON 保持；同日志两种派生共享单子约束。schema 仍为 3、导出仍为 1，新程序可读旧来源，
仅支持版本 1 来源的旧程序不能完整审计/派生含版本 2 的日志。真实 v1/v2 库须先显式 cancel，直接映射拒绝且不升级。

未观测输入和零证据保持原有信息边界。文件核验后仍可能变化，运行锁不覆盖其他日志副本或独立工作流；调用方负责避免并发写入相同目录。
详情见[显式映射派生与兼容](docs/design/0027-explicit-mapped-forks.md)。

## 导出单个运行记录

```sh
python -m checkpointflow export demo --db .local/demo/journal.sqlite
```

`export` 在同一个只读 SQLite 快照中输出固定工作流、运行状态、全部步骤检查点和已提交事件，
适合审查失败原因、重试预算和备份记录；活动执行器可以继续提交，不需要取得运行锁。
输出格式标识为 `checkpointflow.run-export`，`format_version` 为 1，事件保持原始全局序号及其间隙。
未变化的日志重复导出内容稳定，不增加导出时间、环境、主机、数据库路径或其他运行。

失败、重试耗尽或正在执行的运行也可成功导出，命令退出 0；日志或固定身份不合法时退出 2。
原始定义文件、工作目录和产物可以已不存在，程序不读取它们、不重建目录、不恢复任务。
导出保留日志原有的参数、结果、错误和绝对工作目录，不是自动脱敏的发布材料。
这是标准输出命令，保存文件可由调用方选择重定向；当前不支持导入、迁移或从 JSON 恢复。

## 定义工作流

```json
{
  "version": 1,
  "name": "build-report",
  "tasks": [
    {"id": "source", "op": "write_json", "params": {"path": "source.json", "data": {"value": 42}}},
    {"id": "digest", "op": "hash_file", "needs": ["source"], "params": {"path": "source.json"}},
    {"id": "report", "op": "collect", "needs": ["digest"], "params": {"path": "report.json"}}
  ]
}
```

| 操作 | 参数 | 结果 |
| --- | --- | --- |
| `write_json` | `path`, `data`；可选 `on_conflict` | 相同字节不重写，否则按策略发布；返回路径、字节数、SHA-256 |
| `hash_file` | `path`，可选 `expected`、`superseded_by` | 流式读取；声明时核对内容，成功返回路径、字节数、SHA-256 |
| `collect` | `path`；可选 `on_conflict` | 把直接依赖的结果写入 JSON，使用相同的发布策略 |
| `fail_once` | 无 | 故障注入示例：第一次失败，之后成功 |

文件发布的 `on_conflict` 默认为 `replace`。目标文件字节相同时直接复用，保留文件时间戳；
不同内容会原子替换。需要保护已有不同内容时，可以设置 `"on_conflict": "error"`，
此时步骤失败并保留原文件，解决冲突后再恢复。同内容在这两种策略下都能成功续跑。
比较以实际规范化 JSON 字节为准，格式不同也算冲突；目录和非常规文件目标会被拒绝。
该策略仅作用于实际执行的写入；恢复中跳过的成功步骤仍不会自动校验文件。

未知字段、未知操作、重复身份、非法路径、缺失依赖和依赖环均会被拒绝。
`plan` 只校验和规划，不创建数据库或产物；可用 `--workdir` 指定路径校验的基准。
多个步骤同时就绪时按步骤 ID 字典序选择；默认串行，显式并行时完成顺序取决于调度。任务声明顺序不影响工作流指纹。

## 持久化与恢复边界

- SQLite 的每次状态转换与对应事件在同一事务内提交，启用 WAL 与 `synchronous=FULL`。
- 操作系统锁保护同一运行的执行区间；进程退出后自动释放。残留 `.lock` 文件不代表仍持锁。
- 缺省失败即停止；显式配置 `retry` 可按分类和总次数上限自动重试。恢复保留成功步骤，重试预算允许的失败或中断步骤；成功步骤的外部文件目前不会自动重新校验。
- 文件写入与 SQLite 提交之间存在中断窗口，因此采用 **至少执行一次** 的尝试语义。未记录成功的操作可能再次执行。
- 操作路径限制在工作目录内，日志必须放在工作目录之外；每个独立运行使用独立工作目录，避免其他运行或程序覆盖产物。

当前信任本地工作流及日志文件，不提供运行恶意代码的安全沙箱。
网络文件系统、分布式调度、取消撤销及任意版本迁移仍在后续范围。

## 命令与退出码

成功输出为 JSON；配置、读取或锁错误输出 JSON 到标准错误流。

| 退出码 | 含义 |
| --- | --- |
| `0` | 命令成功；`inspect` 成功读取失败运行时也返回 0 |
| `1` | `run` / `resume` 步骤失败、恢复或派生预检拒绝，或 `check` / `preflight` 发现文件差异或无法验证，或 `lineage` 预算/编号证据不一致。详情见 JSON 结果 |
| `2` | 配置、参数、日志读取或互斥锁错误 |
| `130` | `run` / `resume` 的运行已取消，或命令收到中断；已提交成功检查点保留 |

## 可复现规模验收

仓库附带标准库开发工具，分别测量纯 DAG 规划、真实文件执行和只读诊断，保留全部重复样本：

```sh
python tools/benchmark.py --output .local/scale-run --branches 10 100 --jobs 1 4 --repeats 3 --plan-sizes 100 1000 10000
```

先创建 `.local`；输出目录必须尚不存在，工具不会清理或复用旧实验。
每个执行样本有独立数据库与工作目录，分支数 B 对应 `2*B+1` 个写入、哈希及汇总步骤。
报告保存在新目录的 `report.json`，包含固定输入摘要、环境、全部原始阶段耗时和汇总，
同时验证产物、分页、诊断、逐次尝试、备份及恢复保留检查点的契约。
纯规划单独覆盖链、宽图及扇入图；它没有文件准入或 SQLite 提交，节点数不能等同于文件执行规模。
新目录不表示冷缓存，不以耗时阈值判通过，也不承诺并行提速；方法见
[规模验收设计](docs/design/0013-reproducible-scale-acceptance.md)。
已运行矩阵的环境、所有样本及摘要见[完整脱敏结果](docs/benchmarks/2026-11-03.json)；数据库和工作产物保留在本地忽略目录。

谱系来源查询另有独立基准：

```sh
python tools/benchmark_lineage.py --output .local/lineage-scale --unrelated 0 100 1000 --depth 4 --tasks 3 --attempts 2 --limits 1 100 --repeats 3
```

每个实验生成固定的合法失败/取消/派生链及无关双运行家族，停止后比较默认与显式编号核验，以及截断和完整回溯。
普通查询耗时与另一遍带计数器的 SQL progress/载荷解码统计分开，保存全部样本、环境、源码摘要、查询计划和结果等价检查。
节点少不代表只扫描或解码少量来源；回调数和解码 UTF-8 字节也不代表物理 IO。
它是事务和缺失输入操作的开发实验，没有成功产物，不代表真实用户负载或文件执行吞吐。
新目录拒绝覆盖，失败/中断保留部分证据。方法见[谱系成本评估](docs/design/0025-lineage-query-measurement.md)。
已运行的 36 个样本及完整计数见[脱敏谱系结果](docs/benchmarks/2026-11-15-lineage.json)。

可加 `--compare-indexes`，在同一停止日志的三个全新 SQLite 备份上比较原索引、`events(kind, seq)` 和仅派生事件的部分索引：

```sh
python tools/benchmark_lineage.py --output .local/lineage-indexes --compare-indexes --unrelated 0 100 1000 --depth 4 --tasks 3 --attempts 2 --limits 1 100 --repeats 3 --seed 20261115
```

对照报告为版本 2，记录建索引耗时、整库页数、查询计划和逐字段报告等价检查；原默认报告仍为版本 1。
索引只建在实验副本上，原库数据及版本不变；轮换每次重复的三臂顺序，普通耗时仍与计数器分测。
已运行的 [108 个完整对照样本](docs/benchmarks/2026-11-21-lineage-indexes.json) 暴露通用种类索引在部分查询上的明显退化，
部分索引虽减少 SQL 工作，耗时收益并不稳定；本轮没有修改生产索引或迁移。方法与取舍见 [ADR 0031](docs/design/0031-lineage-index-comparison.md)。

## 开发记录

- [设计与取舍](docs/design/0001-durable-runner.md)
- [重复发布与冲突策略](docs/design/0002-convergent-publication.md)
- [只读产物完整性诊断](docs/design/0003-read-only-integrity.md)
- [一致日志备份与安全发布](docs/design/0004-consistent-journal-backup.md)
- [有界任务重试与恢复预算](docs/design/0005-bounded-task-retries.md)
- [一致运行记录导出](docs/design/0006-consistent-run-export.md)
- [持久化重试等待与日志升级](docs/design/0007-durable-retry-deadlines.md)
- [持久化取消与安全边界](docs/design/0008-durable-cancellation.md)
- [有界事件分页与固定历史前缀](docs/design/0009-bounded-event-pages.md)
- [运行阻塞与重试预算诊断](docs/design/0010-persisted-run-diagnosis.md)
- [固定历史前缀中的逐次尝试报告](docs/design/0011-task-attempt-history.md)
- [受限并行波次与日志所有权](docs/design/0012-bounded-parallel-waves.md)
- [可复现规模与端到端验收](docs/design/0013-reproducible-scale-acceptance.md)
- [恢复前的文件证据报告](docs/design/0014-read-only-recovery-preflight.md)
- [可选的恢复文件准入](docs/design/0015-optional-resume-admission.md)
- [有界指数退避与持久化等待](docs/design/0016-bounded-exponential-backoff.md)
- [取消后的显式派生与预算继承](docs/design/0017-cancelled-run-forks.md)
- [只读谱系与累计预算审计](docs/design/0018-lineage-budget-audit.md)
- [运行身份目录与独立快照分页](docs/design/0019-run-catalog-pages.md)
- [跨运行当前失败检查点定位](docs/design/0020-current-failure-pages.md)
- [声明输入指纹与首次读取断言](docs/design/0021-declared-input-fingerprints.md)
- [显式输入基线采集](docs/design/0022-explicit-baseline-capture.md)
- [显式有序覆盖的替代证据](docs/design/0023-explicit-input-supersession.md)
- [可选的谱系开始编号核验](docs/design/0024-lineage-start-verification.md)
- [谱系查询成本评估](docs/design/0025-lineage-query-measurement.md)
- [异地目录只读证据预演](docs/design/0026-mapped-preflight-preview.md)
- [显式映射派生与兼容](docs/design/0027-explicit-mapped-forks.md)
- [只读历史文件证据清单](docs/design/0028-recorded-file-manifests.md)
- [显式检查点文件版本核对](docs/design/0029-selected-checkpoint-file-versions.md)
- [所选文件复制与保守发布](docs/design/0030-selected-file-copy-publication.md)
- [谱系候选索引对照与实测取舍](docs/design/0031-lineage-index-comparison.md)
- [保存复制报告的只读复核](docs/design/0032-saved-copy-reconciliation.md)
- [最终提交有效性核查](docs/COMMIT_AUDIT.md)
- [开发、测试与过程记录](docs/DEVELOPMENT.md)
- [连续开发里程碑](docs/MILESTONES.md)
- [开发路线与最终验收](docs/ROADMAP.md)
- [五个后续方向](docs/TODO.md)
- [来源要求对应关系](docs/SOURCE_REQUIREMENTS.md)

核心、测试和文档均使用 AI 辅助编写，结果以真实执行证据与 Git 历史为准。
该仓库按用户要求保持私有，提交会随着实际完成的功能持续增加。
