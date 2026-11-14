# ADR 0024：可选的谱系开始编号核验

日期为 2026-11-14（Asia/Shanghai）。M8 谱系审计对照检查点、继承次数和本地开始事件条数，但相同条数可能含重复、跳号或错误的生命周期编号。本切片补充显式核验，不改变默认轻量查询。

## 接口与范围

`lineage RUN_ID --verify-starts` 及 `lineage_run(..., verify_starts=True)` 在原有节点上限和同一个只读快照内，逐个返回节点扫描其全部 task_started 载荷。Python 参数严格为 bool；缺省 False 保持原 JSON、不读普通开始载荷，仍按条数比较。--task 只选择详细输出，核验依然覆盖返回节点的全部任务。

每个任务按照事件全局 seq 顺序，从继承次数加 1 开始，要求第 k 条本地开始的 attempt 恰好等于 inherited_attempts+k。根继承为零。子运行开始必须晚于自己的 run_forked，复用成功任务不得出现新的本地开始。任务间可以任意交错，不要求相邻任务事件的全局 seq 连续。继承数字来自严格解码的现有派生记录，相邻已返回节点仍按旧规则校验来源状态、指纹及全部预算。

## 返回与错误

显式模式在顶层加 verify_starts:true，每个运行加 start_audit，包含 checked（已读本地开始行数）、invalid（不合要求的行数）、inconsistent_tasks（涉及的任务数）及按全局 seq 最早的 first_issue。选定任务也附 checked/invalid/first_issue。首条证据含 seq、task_id、reason、expected_attempt、observed_attempt；没有可解释的正整数时 observed_attempt 为 null，不返回任意原始载荷。每条开始最多计一次 invalid，原因优先为 before_fork、reused_task_started，再是 invalid_payload、invalid_attempt 或 attempt_mismatch。

开始载荷必须为可解析的 JSON 对象，attempt 为正整数，布尔、浮点和字符串均不接受。此模式拒绝重复对象键（包括扩展嵌套对象中的重复键）和非有限 JSON 数字，避免将歧义载荷作为证明；其他唯一的扩展字段可以保留。载荷非法、编号差异或禁止的开始返回 ok:false、stdout JSON、退出 1。原有 budget.inconsistent_tasks 继续只表示计数/复用状态对照；run.consistent、顶层 ok 和选定 task.consistent 同时要求原计数一致及新编号核验通过。有效空开始集合可以核验通过，但仍须满足原检查点计数。

未知开始任务、来源结构损坏、重复或循环关系、参数和 SQL 错误沿原结构化退出 2；控制中断保留传播。不会补造缺失编号、事件或结果，也不会按新证据重写检查点、来源或预算。

## 快照、成本与兼容

Journal 在已有 BEGIN 事务内，使用现有 (run_id,seq) 索引按序迭代开始行，并在同一次迭代累加条数和每任务摘要，不收集完整事件列表。只保存每个任务的计数和首条错误。无新 schema 或索引，默认 COUNT 路径保持；不读取固定定义、任务结果或其他普通事件载荷，不取得执行锁、读取产物、恢复或迁移。新建/可写仍 schema 3，只读真实 1/2/3，检查点和导出 v1 保持。

节点上限不限制任务数、开始行数、单条载荷字节或全部 SQL 工作。寻找直接子身份仍扫描全日志派生事件，尚无测量支持新增来源索引。未返回祖先的开始载荷不核验；ancestry.complete/next_source_run_id 沿用旧契约，续查是独立快照。旧日志缺少编号时报告缺证据，不推断成合法基线。

这是一份已保存计数与编号之间的对照，不是工作流、文件、数据库身份或完整历史认证，也不核验所有完成事件及墙钟顺序。一致改写多处证据仍可能得到自洽报告。一般副作用继续至少执行一次，已记录成功步骤不重跑。

## 验收

20 项新增 API/真实 CLI 回归覆盖真实继承链、条数相同的重复/跳号/重排、删行及降低计数、非法/缺失/重复键载荷、复用任务非法开始、开始早于派生、选择与截断边界、摘要不泄漏载荷、WAL 并发写入、SQL authorizer 拒绝定义/结果读取、事务中断/调用方事务及真实旧 v1/v2 字节和版本保留。独立归档使用真实取消/派生/恢复链，损坏仅注入停止备份，原导出与产物对照保持。实际完整测试、构建及归档结果见 DEVELOPMENT，当前 SHA 和随后 CI 先保存本地 receipt。单代理自行复核，没有额外人工或独立代理评审。
