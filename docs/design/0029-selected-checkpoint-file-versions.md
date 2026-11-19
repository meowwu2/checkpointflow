# ADR 0029：显式选择成功检查点版本并核对候选文件

日期为 2026-11-19（Asia/Shanghai）。manifest 会在同一路径保留多个历史指纹；按排序位置选择“最新”没有时间依据，也无法核对复制的目标是否对应用户要保留的那个版本。本切片以成功任务 ID 表达选择，提供独立复制参考。

## 选择与报告

`verify-files RUN_ID --db PATH --workdir ROOT --task ID ...` 对应 `filecheck.verify_files(database, run_id, workdir, *, task_ids)`。目录和非空显式任务元组均必填，重复 ID、未知或非文件任务拒绝，继承 manifest 的 1000 项上限和结果载荷预算。任务选择的是当前保存的成功检查点版本，不从事件读取更早的失败结果，也不按累计次数认证本地执行。

只调用一次 build_manifest，在同一已提交日志快照中得到定义身份、状态及所选成功文件元数据。所选任务必须全有成功记录；pending/failed/running 的输入即使有 expected，也不能变成成功历史。多个所选任务同路径同指纹合并且只观察一次；同一路径要求不同指纹时，在候选目录解析或内容读取前以配置错误拒绝。可以分两次调用分别核对两个版本，不自动扩展生产者或选择排序末项。

新报告格式为 checkpointflow.selected-file-check 版本 1。保留捕获的 run、selection、supersessions 和每条成功来源引用，files 含历史 path、expected、references、resolved_path、observed 及 status，summary 汇总条目。原 manifest JSON、check/preflight、schema 3、只读真实 1/2/3、原导出 v1 和执行契约保持。

## 根和路径

ROOT 必须已存在且为当前宿主目录，解析成真实绝对位置，与日志分离；不创建目录。snapshot.resolve_mapped_workdir 从原显式根加载中提取并共用，原映射预检/派生的验证顺序与规则不变。原保存根仍只是绝对 POSIX/Windows 标签，不在当前宿主解析或读取，旧目录可以离线。

所有历史标签先通过当前宿主的词法准入，拒绝锚定/驱动路径、宿主重新解释后与原 POSIX 标签不同的值。Windows 另外保守拒绝尾随点/空格、ADS 冒号、设备名或其他普通命名空间不支持的组件，包括显式 extended 根也不放宽；这可能拒绝另一宿主上的合法名字，不是跨平台执行保证。原 manifest 仍可单纯显示这些历史标签。

每条候选由现有 safe_path 解析并约束在根内。当前解析后的相对位置必须与所选历史路径完全相同，改指为另一位置时标记 retargeted，即使字节相同也不打开内容。越界或非法路径标记 invalid，路径解析 IO 错误标记 unreadable。已准入常规文件复用现有有界块读取与可观察身份检查，区分 ok/missing/modified/not_file/unreadable；1 MiB 单次读取不是总时间或总字节上限。

读取的是所选历史已解析位置，原 declared_path 仅保留为来源标签，不重新解析声明别名。声明原来经链接读取实际文件的情况下，这可以核对复制后的实际文件，却不能证明执行时声明仍能解析到它。scope.declared_paths_checked 始终 false。

## 独立复制参考与执行准入

scope.mode 为 selected_checkpoint_versions，execution_admission/self_contained_backup 始终 false。即使选择了全部已知文件且全部匹配，也不代表全运行可恢复、未观测输入完整、来源认证或全局文件身份成立。superseded_by 保持 declared_unverified，不用生产者替用户替换选择的旧指纹，也不把核对一个文件当成完整 preflight。

全部所选路径匹配时退出 0，任一条目差异或无法验证退出 1，配置/日志/选择错误退出 2（缺少必选参数沿用 argparse 用法提示），中断沿用 130。配置错误不返回部分文件报告。新接口不复制文件、覆盖目标、取运行锁、执行、升级、领取或改变预算/成功状态；source running 也只表示保存状态。

数据库事务在文件观察前结束，报告是一次捕获的日志证据配上随后逐文件的独立观察；不是跨存储或跨文件原子快照。当前文件可以在之后变化，运行锁也不保护其他独立运行/日志副本，调用方负责停止原执行器和避免副本竞争。实际恢复仍使用原 preflight/fork 准入，成功步骤不隐式重跑，一般副作用仍为至少执行一次。

## 验收

新增 API/真实 CLI 用例覆盖非最新排序的显式选择、同版本合并、冲突/未成功任务拒绝先于候选读取、旧字节匹配但整体准入拒绝、离线/外来根和持执行锁、只读真实 v1/v2、错误与中断、当前改指/越界、宿主不兼容标签、未选择文件/结果不依赖，以及日志提交后仍使用原捕获证据。原生符号链接回归按真实权限运行或明确跳过，不把可移植路径注入说成本机原生链接成功。实际归档从备份和显式测试复制走到映射恢复，记录完整结果于 DEVELOPMENT；新完整 SHA/随后 CI 先存 receipt，下次真实实现补记。
