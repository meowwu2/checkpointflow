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
