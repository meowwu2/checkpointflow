# ADR 0032：保存复制报告的只读事后核对

日期：2026-11-22。状态：已实现，本地完整测试与离线验收通过；本轮完整 SHA/远端 CI 按自引用规则记录。

## 用例和接口

M14 的复制失败保留目录及逐文件进度，但调用方事后仍需判断目标和暂存当下状态。
选择最小的独立诊断接口：`check-copy REPORT --workdir DIRECTORY [--max-entries N]`，
对应 `copycheck.check_copy(report, workdir, max_entries=1000)`；`load_copy_report(path)` 单独加载文件。
不依赖 Journal、原定义或原源目录，不启动/恢复任务，也不向检查目录写入或清理内容。

报告是未认证的声明参考。只解释 output、ok/data_complete/output_created/phase、files 中的 path/expected/phase/published/verified/staging_path。
其他元数据如 run/selection/source_check/references/summary/warnings 不当作已认证证据，不读取其中的根或路径。
接受原 selected-file-copy v1 JSON，或恰含 error/type/copy 且 type 为 FileCopyError/FileCopyInterrupted 的 CLI 包装。
JSON 文件须为稳定的常规文件、最多 8 MiB、UTF-8（可带 BOM）；拒绝重复键、非有限数字及可观察的读取变化。
Python API 对传入对象只验证实际使用投影，不修改源对象；文件加载的字节上限不声称约束调用方已经持有的对象内存。

全部引用形状、有限进度状态、严格 bool/null、合法 bytes/SHA256 及 data_complete 一致性在选择根前校验。
最多 1000 文件，单标签最多 4096 UTF-8 字节，目标与相对暂存标签总计最多 2 MiB。
目标必须为规范的宿主可用 POSIX 相对标签；NFC/casefold 的同名及祖先重叠也保守拒绝。
报告根为 POSIX/Windows/UNC 绝对标签，仅作词法计算，不要求仍可访问。
暂存必须在该标签根下，词法上与其目标同父目录，名称具有 .checkpoint-copy-*.tmp 形状。
这不是暂存归属或历史身份认证；可接受的名称和相同内容都不能证明本进程曾创建它。

## 当前观察与枚举

--workdir 明确指定现有目录，可独立选择移到别处的候选树；根先解析为调用方选定的位置，目录内各路径组件的链接/Windows重解析点拒绝跟随。
正常路径复用既有常规文件观察：每块最多 1 MiB，校验可观察身份/大小和实际摘要；非常规目标不打开内容。
根身份在读取、枚举及结束时复查，改指或根变化不能当作匹配。它仍依赖可信本地目录和调用方停止并发改写的假设，不是恶意目录沙箱。

每文件分别返回 target 和可选 staging；状态区分 ok/missing/modified/not_file/link/unreadable/invalid。
原报告的 published/verified/phase 保存在 reported，不根据当前字节补成成功。
目标相同字节可能由外部创建、发布也可能曾被拒绝；published=null 的接受未知不因现在匹配而解除。
暂存缺失可以是已发布时移走/清理，也可能另有原因；只报告缺失，不作删除归属推断。

目录有限深度遍历元数据，max_entries 为严格整数 1..10000，默认1000，已知文件和目录也计入。
最多处理该数量条目，另一次迭代可判断仍有条目；目录流均关闭。已知目标/暂存的结构父目录不列为 unlisted。
未列出的文件、目录、链接或其他类型只报告路径和类型，不读取内容；不跟随链接或重解析目录。
截断或任何目录读取错误令 inventory.complete=false，保留已返回条目与 errors，不推断其余部分。
顺序依文件系统，不排序为固定快照、不提供续读游标；行数不限制名称总字节、所有元数据调用或指纹总耗时。

## 结果和退出码

输出 checkpointflow.copy-check v1。selected_bytes_match 只核对全部所选目标；
ok 还要求暂存均为 ok/missing、枚举完整、根最终检查无异常。
因此报告可能 ok=true，但原 published=false/null、verified=false、data_complete=false；
它表达当前指纹核对成功，不能读作先前复制成功、所有权成立或允许继续/删除。
未列出的常规文件不令已列指纹失败，其归属始终未知。

诊断通过退出0；当前差异、单项无法验证、截断/枚举错误退出1，仍有完整诊断 JSON。
报告/参数/根等操作错误结构化stderr并退出2，KeyboardInterrupt 沿既有130。
没有报告的硬退出无法使用本接口补造证据，保持未知；不自动扫描暂存名来推断哪次复制，不继续失败目录、不覆盖或删除。
跨文件/枚举没有原子快照，校验后内容仍可能改变；操作系统可能更新访问时间，命令不更改内容或修改时间。

## 验收及后续

20 新项（API15、真实CLI5），本机19通过、1原生符号链接权限跳过；可移植链接/重解析属性守卫已运行。
完整标准库754项，742通过、12平台/权限跳过。首轮测试夹具错误依赖DirEntry.stat inode，改为直接注入重解析属性；
另移除导入TestCase导致旧用例被重复收集，未改变产品逻辑掩盖失败。最终还补严格进度一致性和改指分类后跑完整套件。
相关既有复制边界及新的错误包装、旧根标签、限制、JSON/读取变化、原数据不变均覆盖。
离线构建、隔离入口和真实归档25命令通过，28运行模块与源码相同。
披露的验收注入包括部分写入、发布接受后KeyboardInterrupt、os._exit(98)硬退出，不是用户事故或人工开发经历。

后续如需硬退出后可靠凭据或继续策略，需独立定义持久格式、提交/接受边界和身份失效规则；当前接口不承担这些职责。
既有复制、schema3、只读真实1/2/3、导出v1、成功检查点、预算和至少执行一次契约保持。
