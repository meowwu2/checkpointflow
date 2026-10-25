# 开发与过程记录

## 本地开发

需要 Python 3.11 或以上。核心运行、测试和 zipapp 构建仅使用标准库，直接在仓库根目录执行：

```sh
python -m checkpointflow --version
python -m unittest discover -v
python tools/build_zipapp.py
python dist/checkpointflow.pyz --version
```

`dist/checkpointflow.pyz` 是构建产物。`pyproject.toml` 支持常规 Python 包工具；离线验收路径使用上面的直接运行与 zipapp 命令，不依赖下载构建后端。CI 准备 runner 与 Python 可能需要网络，这不属于项目安装第三方依赖；本地验收命令可在已有 Python 的机器上离线执行。

恢复示例使用仓库提供的故障注入工作流。第一次 `run` 预期因 `fail_once` 返回退出码 1，然后单独运行 `resume`：

```sh
python -m checkpointflow plan examples/recovery.json
python -m checkpointflow run examples/recovery.json --db .local/demo/journal.sqlite --workdir .local/demo/work --run-id demo
python -m checkpointflow resume demo --db .local/demo/journal.sqlite
python -m checkpointflow inspect demo --db .local/demo/journal.sqlite
python -m checkpointflow events demo --db .local/demo/journal.sqlite
```

同一个数据库中已有 `demo` 运行时，不应把再次 `run` 当成新运行；使用 `resume`，或为独立演示选择新的运行身份与目录。命令输出为 JSON，示例产物及执行日志留在 `.local/`。

`.github/workflows/ci.yml` 定义 Ubuntu/Windows 与 Python 3.11/3.13 矩阵。远端工作流文件已创建不等于矩阵已经运行，通过结论必须来自实际 CI 结果。CI 使用的 action 主版本在编写时对照 [checkout](https://github.com/actions/checkout) 与 [setup-python](https://github.com/actions/setup-python) 官方示例核实。

## 每次开发会话

1. 检查 `git status`、当前分支、远端和最近提交，识别用户已有改动。阅读 ADR、TODO 和上次未解决问题。
2. 选一个具体问题，说明预期行为和可观察的验收方式。涉及恢复、日志或并发契约时先更新设计取舍。
3. 实现最小完整改动。测试应证明行为或故障边界，不为文档、样式或机械实现细节增加重复测试。
4. 运行与改动相关的验证；会话交付前运行完整标准库测试与离线归档检查。记录失败及限制，不只记录成功。
5. 检查 diff，按明确路径暂存自己的改动。创建有目的、真实日期的提交；用完整 SHA 更新本记录及对应 milestone 区间。按真实时间划分，后一区间开始等于前一区间结束，避免区间空隙。
6. 已确认私有远端且认证可用时正常推送，检查命令结果。只报告实际成功的推送；失败则保留本地提交并说明阻塞。

## 记录模板

后续会话追加事实，不覆盖过去的判断。每条记录包含：本轮问题、实现与取舍、执行的验证及结果、真实提交、仍存在的风险，以及 AI 参与范围。待验证内容明确写为“待验证”，计划与结果分开。milestone 单独记录在 [MILESTONES.md](MILESTONES.md)，至少五个是后续目标，不把计划数量当成完成数量。

```text
日期与时区：
背景、问题与目标：
所属子系统与依赖的前序接口/数据/配置：
实现及取舍：
外部可观察行为变化：
验证命令与结果：
起始/结束完整 SHA：
区间划分理由与前一区间共享边界：
无关改动披露：
直接对应的过程材料与脱敏说明：
推送结果：
限制与下一步：
AI 辅助范围：
```

## 2026-10-23：基线与设计启动

- 问题与目标：从空目录建立能离线运行的基础，再沿“中断后恢复”推进实质工程实现。
- 已有基线：`0cbbb15` 包含 Python 包入口、标准库测试入口与离线 zipapp 构建脚本。
- 设计取舍：标准库保证离线门槛；SQLite 保存事务化状态；操作系统锁管理活动运行；明确文件副作用与日志提交之间仍有重试窗口。
- 本轮文档：ADR、十天排期、5 个后续 TODO、来源要求对应关系与会话规则。上述功能目标不代表实现已经通过验收。
- 验证证据：撰写初始记录时，整合后的测试与构建仍待执行；实际结果在下方本日追加记录。
- 推送状态：撰写初始记录时，私有远端仍待创建；实际结果在下方本日追加记录。
- AI 辅助范围：需求提取、方案讨论、代码与测试编写以及文档整理。没有实际发生的开发天数、评审或用户反馈不写入记录。

## 2026-10-23：首批实现验证与私有推送

- 背景与目标：把离线基线推进到可规划、可记日志、可在故障后恢复的串行执行路径。
- 实际提交：
  - `0cbbb15ce0346c06b0445556a77d0f9fc9bf1ab1`：离线入口、zipapp 与基线检查。
  - `6430dac09eb230d7f573101530d17761680df5a6`：工作流校验和确定性依赖计划。
  - `3dfb7c44fcac201dda8e2f9c68733f5fa3cef35f`：事务检查点和有序执行事件。
  - `088453c7be6e8721a58df76b10fc700a0d2eb3e2`：失败及进程退出后的恢复执行。
- 验证环境：Windows、Python 3.13.5。运行 50 个 unittest，49 个通过；1 个符号链接用例因当前进程权限不足而跳过。没有把跳过记录为通过，也不据此宣称其他平台矩阵已通过。
- 离线产物：`python tools/build_zipapp.py` 成功；`python -I -S dist/checkpointflow.pyz --version` 成功，归档入口不依赖第三方包或当前工作目录的包导入。
- 推送结果：私有远端 `https://github.com/meowwu2/checkpointflow` 已确认；上述 4 个提交已推送到 `main`，本次确认终点为 `088453c7be6e8721a58df76b10fc700a0d2eb3e2`。
- 后续会话：保留忽略的 `.local/tools/gh/bin/gh.exe` 与 `.local/gh-config`，凭据使用系统密钥环；不将本地授权目录提交仓库。每日 21:00（Asia/Shanghai）唤醒已配置，标识 `checkpointflow`，需要 Codex 应用运行。
- 来源补读：发现排除临时 AI 造仓及虚构材料的要求。已向用户说明本次新建项目不能保证符合采集准入；继续真实开发，未向平台提交，未补造历史。
- AI 辅助范围：本轮需求分析、方案、实现、测试和文档均有 AI 辅助，不能将其表述为此前已有的个人开发历史。

## 2026-10-23：远端矩阵验收

- 文档与 CI 配置提交：`bf4e81e9b6b695a878301e8bc0de80b526930443`，已推送并核对远端 `main` 哈希相同。
- [GitHub CI 39894451325](https://github.com/meowwu2/checkpointflow/actions/runs/39894451325) 已完成，结论为 `success`。
- 四个实际作业均成功：Ubuntu/Python 3.11、Ubuntu/Python 3.13、Windows/Python 3.11、Windows/Python 3.13；每组均执行标准库测试、离线归档构建和归档入口检查。
- 本节只记录该提交的远端结果；前面的本机符号链接测试跳过事实仍保留，不将 CI 作业成功解释为本机跳过场景已经执行。
- 本次后续证据整理只修改文档，不改变上述已验证的代码及 CI 配置。工作区最终状态与推送是否成功仍以实际 Git 检查为准。
- 下一轮：验证文件副作用已发布但成功日志未提交的中断窗口，确定现有文件冲突策略；沿 M2 继续，而非重复开发已经通过的常规失败恢复。

## 2026-10-23 晚间：发布后的中断恢复与冲突保护

- 本轮起始工作区干净，分支为 `main`，私有远端和本机署名已复核；远端初始哈希为
  `dbb27666381797f2fec2ec9fe57a143b68103dd9`。这是首日晚上续开发，没有另造开发日期。
- 背景与目标：处理文件发布已发生、成功检查点尚未提交的中断窗口，并给用户保护不同内容的明确策略。
- 依赖前序：M1 的事务日志、尝试计数、操作结果及运行级锁，继续使用现有串行恢复协调。
- 实现与取舍：同字节输出复用而不替换，保留结果结构及时间戳；可选 `on_conflict=error` 保留不同内容并失败，缺省替换保持兼容。
  先检查常规文件与大小，再有界比较。没有引入 schema 变更或 exactly-once 承诺；详见 ADR 0002。
- 外部行为：发布后中断可保留相同文件继续；冲突失败可被检查并在用户解决后恢复，成功前序不重跑。
- 验证：Windows / Python 3.13.5，完整 unittest 67 项，65 通过、2 跳过（符号链接权限与 POSIX FIFO）；
  包含两个在真实子进程中发布后立即退出的场景。离线 zipapp 构建、`python -I -S dist/checkpointflow.pyz --version`、差异空白检查均通过。
- 功能提交：`bb7893570c75410124a0c7e9cf4be58a2fed3248`，已正常推送 `origin main` 并核对远端 SHA 相同。
- 远端验证：[CI 39957808160](https://github.com/meowwu2/checkpointflow/actions/runs/39957808160)
  已完成，Windows/Ubuntu × Python 3.11/3.13 四个作业均成功；对应的确切功能提交为上面的完整 SHA。
- M2 区间：从 M1 终点 `088453c7be6e8721a58df76b10fc700a0d2eb3e2` 到上述功能提交；
  中间包含首日设计与 CI 证据整理，已在 MILESTONES 明确披露，不另计功能区间。
- 过程材料：ADR 0002、README 策略说明、操作故障测试及真实中断恢复测试；AI 辅助实现与独立只读审查，未编造人工历史或用户反馈。
- 限制与下一步：外部并发写入仍不受此策略互斥；已成功步骤的产物没有持续校验；骤停在临时文件写入期间的孤立文件清理仍待设计。
  下一轮优先实现只读产物完整性报告，不静默重置已有成功步骤。

## 2026-10-24：只读产物完整性检查

- 起始状态：`main` 工作区干净；私有远端与署名已复核，起始远端哈希为
  `a9fd8bbd5c986d52e38ceaf8f814aec949150be7`。
- 背景与目标：成功日志不代表产物永远完好；在保留成功步骤的恢复契约之外，提供独立、只读的差异报告。
- 前序依赖：M1 的固定定义、状态与日志，M2 的 `path` / `bytes` / `sha256` 发布结果和文件收敛契约。
- 实现与取舍：新增 `Journal(read_only=True)` 与单事务读取快照，正确观察活动 WAL；不使用会忽略 WAL 的 immutable 模式。
  提取共用快照解析器，保证恢复与诊断的指纹和目录规则一致。只检查成功 writer 的记录，明确跳过输入读取与未完成步骤。
- 外部行为：`check RUN_ID --db PATH` 输出匹配、缺失、修改、非法元数据、不可读或非常规文件；
  退出 0/1/2 区分范围内匹配、差异和命令错误。没有修复、执行锁、隐式重跑或状态转换。
- 验证：Windows / Python 3.13.5，完整 unittest 93 项，89 通过、4 跳过（两项符号链接权限、两项 POSIX FIFO）。
  覆盖真实 CLI、独立 zipapp、活动 WAL 与读取中并发提交；离线构建、隔离解释器归档入口和 `git diff --check` 均通过。
- 评审修正：发现 POSIX 合法反斜杠文件名被错误拒绝，已修复并加入跨平台回归；缺失数据库统一现有 CLI 的结构化错误类型。
- 功能提交：`dec6e4fd025c39791603c73ce0936fbaa3f878b1`，已正常推送 `origin main`，远端完整 SHA 核对相同。
- 远端验收：[CI 40097289644](https://github.com/meowwu2/checkpointflow/actions/runs/40097289644)
  对应上述功能提交，Windows/Ubuntu × Python 3.11/3.13 四个实际作业均成功。
- M3 区间：从 M2 终点 `bb7893570c75410124a0c7e9cf4be58a2fed3248` 到该功能提交，
  中间的 M2 过程资料提交已在 MILESTONES 披露，不另算功能改动。
- 直接过程材料：ADR 0003、README 的命令与语义、只读日志测试、完整性单元及 CLI 测试；均为实际 AI 辅助开发与独立只读审查。
- 限制：业务状态只读不代表 SQLite 辅助文件或读取访问时间完全不变；文件观察也不是跨 SQL/文件系统的事务。
  总体 `ok` 不是完整运行成功，输入溯源、强制恢复预检和自动修复均未实现。
- 下一轮：在新的诊断接口之上选择日志一致性备份或可重试错误分类的完整切片，避免同时引入多个未确定协议。

## 2026-10-25：M4 一致日志备份切片

- 起始状态：工作区干净，`main` 与私有远端均为 `d9311ed43bf42d08a952ba36e87dbdbb12b44b33`；
  远端可见性、署名和现有认证已复核并复用，没有创建新登录或改写已有历史。
- 背景与目标：对活动 WAL 日志建立可靠副本，而非分别复制主文件与伴随文件；保持原运行状态和恢复语义。
- 依赖前序：M3 的只读日志、固定定义和产物检查；M1/M2 的运行状态、事件和文件发布边界。
- 实现取舍：SQLite Online Backup、目标独立 DELETE 模式、支持结构/quick_check/外键验证，
  在同目录私有临时文件完成后通过 Windows 不覆盖 rename 或 POSIX 不覆盖 link 发布。
  复制前后都核对运行工作目录；源数据库/伴随文件/锁保留名和已占用目录项均拒绝。
- 外部行为：新增 `backup --db SOURCE --output DEST`，整库复制并返回路径、大小及 SHA-256，
  成功退出 0、错误退出 2；不复制产物、不修改绝对工作目录、不自动覆盖源日志或恢复运行。
- 评审修正：原本仅核对版本与 SQLite quick_check 不足以拒绝伪 v1 的残缺结构，已增加表/列/键/约束/索引验证；
  保留原始父路径的符号链接语义，并在清理失败时区分未发布失败与已发布成功附警告。
- 本地验证：Windows / Python 3.13.5，完整 unittest 126 项，117 通过、9 跳过；
  跳过为 3 项 POSIX FIFO 和 6 项本机链接权限场景。离线 zipapp 构建、`python -I -S` 归档入口及空白检查通过。
  独立归档测试同样执行备份并检查副本；实际 CLI 覆盖整库、活动 WAL 与备份续跑。
- 功能提交：`8986a9f8bc6bd32a36565613ebd626b004a5db5c`，已正常推送 `origin main` 并核对远端完整 SHA。
- 远端验收：[CI 40197203176](https://github.com/meowwu2/checkpointflow/actions/runs/40197203176)
  对应该功能提交，Windows/Ubuntu × Python 3.11/3.13 四组实际作业均成功。
- M4 连续起点仍为 M3 终点 `dec6e4fd025c39791603c73ce0936fbaa3f878b1`，其中 M3 证据整理已披露。
  备份是已验收切片，M4 尚未封口，当前不增加已完成 milestone 数。
- 直接过程材料：ADR 0004、README、SQLite 备份与结构测试、竞争/故障单元测试、CLI 和归档测试；
  为真实 AI 辅助实现与独立只读审查，不将未执行的检查或用户经历写为证据。
- 限制与下一步：副本保存原工作目录，必须停止原执行器后再对同一目录续跑；不含产物拷贝、异地路径映射、自动孤立文件清理或迁移。
  下一轮先确定日志升级或有界重试协议中的一个验收目标，再实现相应功能。
