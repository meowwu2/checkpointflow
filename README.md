# CheckpointFlow

CheckpointFlow 是一个本地任务编排引擎。目标是在进程中断、任务失败后，
通过 SQLite 执行日志恢复工作流，并明确显示哪些步骤已完成、哪些需要重试。

## 离线运行

需要 Python 3.11 或更新版本；核心运行与测试只使用标准库，无需 pip 安装。

```sh
python -m checkpointflow --version
python -m unittest discover -v
python tools/build_zipapp.py
python dist/checkpointflow.pyz --version
```

初始版本提供可离线运行的包入口。工作流校验、持久化执行日志与恢复执行正在分阶段实现。
所有功能以真实提交记录推进；未实现的能力不会作为已完成能力展示。
