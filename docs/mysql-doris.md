# MySQL → Doris 交接：源阶段、checkpoint 与落库提交

> 状态：设计草案。本文是[总体设计](design.md)在 Flink CDC MySQL → Doris 场景下的专项说明，不表示相关适配器或控制器已经实现。
>
> 讨论以 Flink CDC 的 MySQL source、pipeline-connector-doris 和 Doris Unique Key 表为背景。本文的 sink 结论覆盖两个已核对的组合：Flink CDC 3.7.x 所依赖的 Doris connector 25.1.0，以及 Flink CDC master（3.8-SNAPSHOT，提交 `0facd80cf3ba4d5c95d0808148e277e54c9b5882`）所依赖的 26.3.0。具体 connector、Doris 版本和配置是否具备某项能力，必须由固定版本的契约测试认证，不能用文档中的一个选项代替探测。

## 结论

- **控制器不要求 2PC，但不能把原版 batch-mode 直接当作无 2PC 档位；26.3.0 没有改变这一点。** 不绑定 2PC 的方向成立，前提是 sink 能做到“checkpoint 不会越过尚未持久、且无法恢复重试的 load”。3.7 所依赖的 25.1.0 和 master 当前依赖的 26.3.0 都在 checkpoint 时只把批次放入异步队列并返回，`snapshotState` 为空；checkpoint 可以先成功，而 load 尚未持久，进程被杀后这批记录不会重放。26.3.0 虽把实现拆成适配层和共享核心，这条路径仍然存在。因而两个版本的原版 `sink.enable.batch-mode=true` 都不满足不丢数保证。无 2PC 档位必须使用改造后的 checkpoint-aware sink/适配器；原版最终能走的受支持交接路径仍只能是实际生效的 2PC。
- **Doris uniq key 单独不保证正确。** 唯一键只保证一个键最终有一行，不保证哪一行最后留下。必须让 Doris 按源序版本做条件合并，并通过源适配器注入严格递增、可重放复现的版本；删除也受同一个版本约束。否则至少一次重试和跨任务重叠写会让旧行覆盖新行。
- **无论是否使用 2PC，Flink checkpoint 和 Doris 提交都是两种事实。** checkpoint 证明源进度、作业恢复边界和阶段状态；Doris 的成功 load/提交记录才证明目标端已落库。2PC 可以在支持它的配置下把二者关联起来，batch 档位则完全不能据此推断目标已提交。
- **阶段判断可以和元数据释放共用 checkpoint 完成条件，但释放本身不是证据。** 3.7 与本次核对的 master 都在 binlog split 已分配、reader 已组装其元数据后，等覆盖它的 checkpoint 成功，才在 `notifyCheckpointComplete` 中清除快照元数据。适配器可以在同一安全性条件下发布阶段证明；即使关闭 `scan.incremental.snapshot.metadata.release.enabled`，阶段判断也必须成立。

## 三个必须分开的事实

| 事实 | 产生者和可见条件 | 用途 | 不能用来证明 |
| --- | --- | --- | --- |
| 源已进入 binlog 阶段，并给出安全重放起点 `p` | MySQL 源适配器；只有包含 binlog 阶段状态的 checkpoint 完成后才对外可见 | 规划候选 `specific-offset` 运行、选择重放起点 | Doris 已写入、快照基线完整、可以退休第一类运行 |
| 某个 checkpoint 已确认的源处理水位 `w_C` | 带 checkpoint 状态的进度算子；checkpoint 完成后才可读取 | 证明候选连续处理到哪、观测和核对重放范围 | Doris 已提交；不直接当“下一个启动位点” |
| Doris 目标代完整解决了哪些源版本 | 成功的 Doris load/事务提交和可验证的 load 记录；与顺序列合并后的版本范围对应 | 推进目标代已提交前沿、允许所有权交接和 tombstone 回收 | 源已经进入 binlog 或读取了哪些日志 |

2PC 只在某些配置下把前两类事实中的“checkpoint 已经完成”和 Doris 提交绑定在一起，不改变这张表。在改造后的至少一次批写档位下，第三类事实完全由 Doris 侧的成功 load 和覆盖记录产生。

## Flink CDC 源码中的实际时序（3.7 与当前 master 检查一致）

以 Flink CDC 3.7 和本次核对的 master MySQL source 实现为准；两者的元数据释放状态门槛没有变化：

1. 所有快照 split 完成后，`MySqlSnapshotSplitAssigner` 在 `snapshotState` 中记录等待完成的 checkpoint。只有该 checkpoint 的 `notifyCheckpointComplete` 执行后，分配器才进入 snapshot 完成状态。这个门槛保证快照分块的状态和已产出数据已被一个成功 checkpoint 覆盖；目标端是否已经提交仍由 sink 的交付契约决定。
2. 随后 `MySqlHybridSplitAssigner.createBinlogSplit` 创建 binlog split。它的起始位点 `p` 是已完成快照 split 的高水位最小值；不是最大值，也不是 reader 后来越读越新的当前位置。这个起点可能指向一段已经被快照合并过的日志，所以从 `p` 重放会看到重复变更；这是允许的，由 Doris 的版本合并吸收。
3. binlog split 分配并被 reader 组装出完整元数据后，`MySqlHybridSplitAssigner.snapshotState` 才会为一个后续 checkpoint 标记元数据释放资格。真正的 `releaseSnapshotMetadata()` 在覆盖该状态的 `notifyCheckpointComplete` 中调用，条件是该 checkpoint 已经完成。这使释放时 binlog 分配已被 checkpoint 覆盖，恢复时不会把 split 退回一个已被清空的分配器。
4. 因而，在成功 checkpoint 中包含“binlog 阶段已开始、`p` 已固定”的状态，比单独看到“快照读完”或“分配器状态已改变”更晚。阶段证明应当只由这样的成功 checkpoint 产生。

`MySqlSourceReader.snapshotState` 也会打印“Binlog offset … on checkpoint {id}”，但这个输出发生在 `snapshotState` 中，即 checkpoint 真正完成之前。它不是完成通知。Flink CDC 的日志、快照指标、FKO 的 RUNNING/STABLE、以及是否观察到元数据释放，都只能做诊断，不能作为 `PhaseSeal` 或启动候选的依据。

## 进入增量阶段的证明

第一类 Flink 作业不需要自己决定“现在可以合并了”；它只需要让阶段事实可以被外部验证。决定由控制器做。

推荐的数据路径如下：

1. **源适配器发出阶段控制标记。** MySQL 源适配器在收到 binlog split、真正开始变更阶段时，向同一源输出流放入一条内部控制记录。它携带 `p`、源日志血缘、逻辑表 revision 和目标代；它不写入 Doris，而是路由到进度算子。普通变更记录带有同一个可重放复现的版本和源坐标。
2. **进度算子把标记纳入 checkpoint。** 它只在自己已处理该标记和相关记录，并把它们写入 checkpoint 状态后，才发现候选阶段证据。它不读取 connector 的私有字段来“猜”，而是消费适配器公开的控制记录和坐标。
3. **只在完成后发布 `PhaseSeal`。** 包含阶段标记的 checkpoint `C` 完成后，算子通过 `CheckpointListener.notifyCheckpointComplete(C)` 把 `PhaseSeal` 写入持久控制存储。`C` 必须包含 binlog 阶段状态；它不必等于实际释放元数据的 checkpoint。进度算子看到控制标记与协调器组装 binlog 元数据、安排释放之间没有固定先后关系，因此两者可能在同一或不同的 checkpoint 发生。证明独立依赖包含 binlog 阶段状态的成功 checkpoint，不等待释放。没有成功 checkpoint，就没有证明。
4. **控制器只把 `PhaseSeal` 当候选规划输入。** 它核对运行 generation、job identity、逻辑表 revision、目标代和源血缘，确认 `p` 仍在日志保留、schema 窗口和对应版本域的回收下界之内，然后才创建从适配器认证的 `specific-offset` 起点启动的候选运行。它不会在这一步转移所有权或退休第一类运行。

`PhaseSeal` 的逻辑内容至少包括：源/运行 generation、job identity、已完成的 checkpoint id、`p`、源日志血缘、逻辑表 revision、目标代、产生它的适配器/格式版本。`w_C` 是可选附加字段。写入以运行 generation 和 checkpoint 身份幂等；完成后至少写一次，不能提前写一次。源协调器在释放元数据前已经持有 `p`；如果选择在释放路径旁发布证明，必须先冻结这些值，不能清除后还原。

**与元数据释放的关系。** 两者可以共用“binlog 分配及其状态已被 checkpoint 覆盖”的完成条件，甚至在同一 `notifyCheckpointComplete` 回调附近执行，这能避免维护两套阶段门槛。但它们不是同一个 API：`scan.incremental.snapshot.metadata.release.enabled` 是可选优化；关闭它时快照元数据会保留，但 binlog 阶段和 `p` 仍存在。适配器需要发布的是一份独立的、带版本号的阶段契约，而不是让控制器观察受选项影响的状态清理。不要依赖等待释放；在释放被关闭或被未来版本改写时，交接仍要成立。

## `p`、`w_C` 和 reader 游标

这三个值不能互换。

- **`p`：认证起飞点。** 它来自 binlog split 的起始状态，是已完成快照分块高水位的最小值，进入增量后不再随读取而变化。它适合启动新的第二类运行，因为从 `p` 重放不会漏掉快照之后的变化；重放快照已经合并过的部分只会产生旧版本写入。适配器应把它封装为 `ResumeFrom(p)` 或等价的带语义令牌，而不是让控制器比较原始 binlog 数字。对于分片源，`p` 属于确定的源/日志血缘；无法证明版本仍可比较的主从切换要使用新目标代和重新基线。
- **`w_C`：checkpoint 确认的源处理水位。** 进度算子的状态记录了它在 checkpoint `C` 之前连续看到的源版本范围。`C` 完成后可以对外证明“这一部分输入已被 checkpoint 覆盖”。它由各分区/版本域组成，不能只取并发 writer 的最大值；空批和无操作也需要进度。它只证明源侧处理，最多能辅助证明候选连续覆盖；除非适配器另外给出语义明确的 `ResumeAfter(w_C)`，不要把它直接填到 `specific-offset`。
- **reader 内部游标：** 例如 binlog reader 在 `snapshotState` 时持有的当前 split offset。它在 checkpoint 中存在，并受 connector 实现和状态版本约束；第一版既不解析 savepoint，也不把这个内部字段暴露给控制器。要暴露精确的当前游标需要修改源算子的快照/完成路径，而交接本身不需要它。

候选运行的起点应是 `p`，或者目标代已提交前沿与对应回收下界之间由适配器认证的更新位置。已在前沿内的位置可以重放，因为目标端已有完整状态，旧版本会被顺序列忽略。从第一类任务拿一个不断变化的“最新位点”去启动，会带来闭开区间和 checkpoint 时差的证明负担，却不会带来必要的正确性。

## 两种交付档位

| 档位 | checkpoint 的作用 | Doris 提交与去重 | 允许的重复与回溯 | 交接需要的目标证据 |
| --- | --- | --- | --- | --- |
| **实际生效的 2PC** | 把数据提交绑定到 checkpoint 的生命周期 | 选中的 sink 必须实际走预留提交再完成事务的路径；仍需顺序列防止跨运行重放回退 | 提交失败后可能整体重试；重试仍是至少一次到达，最终由顺序列吸收 | 已提交事务、目标代、版本区间和完整分片集合组成的覆盖封存 |
| **checkpoint-aware 的至少一次批写** | checkpoint 记录尚未完成的批次/外发记录，或者等所有相关 load 持久成功后才允许完成；只证明源进度，不把 load 和 checkpoint 原子化 | 一次 checkpoint 周期内可以有多次独立 Stream Load，提交可能先后成功或失败；版本列保证旧写不覆盖新写 | 允许重复 load、跨 checkpoint 重放和先提交后重发；不能承诺零重复 | Doris 成功 load 的持久记录，按完整分片和连续版本区间组成覆盖；不能用 Flink checkpoint 代替 |
| **原版 batch sink（25.1.0 / 26.3.0）** | 不保证 checkpoint 不越过未完成 load | 只把批次放入异步队列，不提供可恢复的未提交状态 | 进程被杀后可能同时不在 Doris 也不在重试集合中 | 不满足本设计的无丢数前提，不能作为受支持的交接档位 |

受支持的档位选择属于用户和运行规格，写入清单并在整次运行固定。请求 2PC 而 sink 不具备该能力时必须阻塞，不能悄悄降级成至少一次；反过来，选择至少一次档位时控制器也不能拿 2PC 的完成信号代替 Doris 的提交记录。

### 2PC 选项必须按“实际生效的 sink”判断

Flink CDC 的 Doris pipeline connector 分别把 `sink.enable-2pc` 和 `sink.enable.batch-mode` 传给执行选项，但 3.7 和当前 master 的 `DorisDataSink` 都只要看到 batch mode 就选择 `DorisBatchSink`；batch writer 不产生可提交事务，也不会拒绝同时开启的 2PC 选项。两版的 pipeline 默认值都仍是 batch mode 为 true、2PC 为 false，所以用户仅设置 `sink.enable-2pc=true` 可能得到一个实际没有 2PC 的运行。

能力检查必须确认最终创建的 sink 和 writer 真正走事务提交路径，不能只看 2PC 开关。对这两个组合，实际使用原版 2PC 档位至少要同时选择非 batch 的 sink 并验证 checkpoint/提交结果；只改 `sink.enable-2pc` 不足以满足本设计。具体配置组合必须由实现版本的测试认证，不能由控制器猜测开关是否相互覆盖。

### 26.3.0 复核

master 的 pipeline-connector-doris 已把依赖升到 `flink-doris-connector-1.20:26.3.0`，并且代码拆为 Flink 版本适配层和共享核心 `flink-doris-connector-base:26.3.0`。这次升级不改变前面关于原版 batch sink 的结论：

- 适配层 `DorisBatchWriterAdapter` 的 `flush`、`prepareCommit`、`snapshotState` 直接委托给共享核心的 `DorisBatchWriter`。共享核心的 `flush` 仍只调用 `checkpointFlush` 后返回；`snapshotState` 仍返回空列表，`prepareCommit` 仍返回空集合。
- `checkpointFlush` 会走到带等待标志的 flush 路径，但 `waitAsyncLoadFinish` 的实现只是向队列放入若干 EOF 哨兵；`checkpointFlush` 不在放入后等待 load 线程完成并确认 Doris 提交。放入可能因队列满而阻塞，但这不是等待 Doris 提交。
- 适配层从 Flink 读取恢复 checkpoint id 并传给核心构造函数；核心当前只是把这个 id 写进日志，没有据此恢复任何未完成批次。它不能把“进程死前未完成 load”变成可重放状态。
- 26.3.0 的共享核心提供更多写入方式，但 Flink CDC 的 `DorisDataSink` 仍只按 batch mode 在 `DorisBatchSink` 和 `DorisSink` 之间选择，pipeline 配置也没有把这些新写入方式接到可供交接使用的无 2PC 路径。不能因为依赖升级就推断 pipeline sink 获得了 checkpoint-aware 批写能力。

因此 26.3.0 的结论与 25.1.0 相同：原版 batch sink 不是可证明不丢数的至少一次档位；2PC 仍必须确认实际生效的 sink。要把无 2PC 档位变成受支持能力，仍需改造 sink：checkpoint 等相关 load 持久完成，或把未完成批次及重试所需状态保存到 checkpoint/持久外发表。

### 没有 2PC 时仍要保证不丢数据

“至少一次”不意味着可以丢一批记录。对任意已经进入可恢复 checkpoint 的源进度，它前面的记录必须满足至少一个条件：已经由 Doris 持久提交；仍保存在 checkpoint 覆盖的 Flink 状态、外发表或 sink 的可恢复批次中，恢复后必定重发。如果 checkpoint 已经越过一批只在进程内存里、失败即丢的数据，Doris 的唯一键无法补回缺失行。是否满足这一点取决于具体 connector 版本和配置，不能由“Unique Key 表”这一事实推出。

25.1.0 和 26.3.0 自带 writer 的问题正是上面的反例：`DorisBatchWriter.flush()` 在 checkpoint 时调用异步 `checkpointFlush()` 后返回，`snapshotState` 返回空，`prepareCommit` 返回空；它既不等待所有 load 落库，也不把待完成批次放进可恢复状态。`sink.use-cache` 一类缓存或 Doris 的标签去重不能代替“记录仍在 Flink 状态或持久外发表中可重放”。这类记录一旦被 checkpoint 越过，顺序列只能处理到达后的新旧顺序，无法生成从未到达的行。

因此，至少一次档位要实现的是**可恢复地重试**，不是依靠 Doris 去重来修补丢数。控制器只能接受 sink 适配器认证的实现，不能把开启 batch-mode 当作能力声明。改造实现至少要满足一种：checkpoint 完成前等待相关 load 的真实持久结果；或把未完成批次、标签和重试所需的输入记录纳入 checkpoint 状态/持久外发记录，恢复后重发。实现者必须用断点、load 失败和进程被杀测试证明：checkpoint 已成功而 load 尚未完成时，恢复后记录仍会到达 Doris；成功的 load 在客户端丢失确认时可以被重新确认或重试。

“尽可能少回溯”不等于每次从最早的 `p` 重放。已经形成目标代已提交前沿后，候选运行可以从前沿与回收下界之间的最近认证位置开始；前沿之前的恢复由幂等重放补足。没有 2PC 时总会有“load 已提交但作业还不知道”的不确定窗口，因此重复是允许的；顺序列使它不改变结果。

## Doris 侧必须有的顺序，而不仅是唯一键

Doris Unique Key 模型按键保留一行，但默认的覆盖依据是写入到达的先后。batch 写入、至少一次重试以及新旧运行重叠都可能让更旧的版本后到。只依赖 uniq key，会让“后到”而不是“源上更新”获胜。

要按现有总体设计的版本收敛档位使用 Doris，表需要满足：

- 使用 Unique Key 表，并按能力测试选择 Merge-on-Write 或等价的可验证实现。唯一键必须包含足够的源/分片身份，使一个目标键只属于一个可比较的源版本域。
- 表中有一个源适配器生成的顺序列，Doris 通过 `function_column.sequence_col` 一类表属性在写入时比较它。该列应是 Doris 支持比较的整数或日期时间类型；版本如何编码由适配器定义，不能依赖不可比较的任意字符串。
- 适配器为每个键产生的版本严格递增并可重放复现。MySQL binlog 文件/位置、事务内序号和同一事件内多个行变更的次序要一起决定版本；不能只用秒级 `op_ts` 或可能相同的行事件起点。快照合并行必须带一个严格高于其已经吸收的所有快照分块内变更、且低于后续日志变更的版本，闭开边界由适配器确定。同一版本只允许字节等价的重复。
- 删除也带版本并通过 Doris 删除标记生效；一个旧的插入不能在删除后把行复活。Doris 对相等序列可能退回到 load 顺序，具体行为要按固定版本测试，因此不能让两条不同内容共用同一个版本。
- **删除标记必须在旧写入仍可能出现时继续参与比较。** 仅写入带版本的删除行还不够：Doris 的 base/full compaction 如果提前物理清理 `__DORIS_DELETE_SIGN__=1` 的行，之后再来的更低 sequence 插入会被当作新行接受，已删键就复活。这是 Doris 存储层行为，控制器不主动删 tombstone 也阻止不了。当前已报告的上游问题 [apache/doris#69409](https://github.com/apache/doris/issues/69409) 描述了带 sequence 列的 Unique Key 表在 compaction 后出现该路径。因此使用版本收敛档位必须有经过验证的引擎能力：固定到包含修复的版本，或者在受控部署中确保 delete-sign 行会保留到不再存在任何合法旧写入/旧读取；验证不了就不能承诺删除不复活，也不能只靠“控制器不回收”来兜底。该要求与是否使用 2PC 无关。
- 目标代仍是独立表/别名的单位。顺序列和删除语义是表属性；schema、列策略或分片拓扑变化要创建新目标代，不能通过修改原表的顺序列或其他属性来“升级”。源主从切换后版本不可比较时同理。

这些要求不能由普通 MySQL CDC 记录自动满足。3.7 和本次核对的 master 中，pipeline-connector-doris 都将源表的列和行类型序列化成 Doris load，删除标记按行类型处理；它没有把 binlog 位置变成每个事件都携带、可重放复现的顺序列。Flink Doris Connector 的 batch 模式也不会替用户定义版本。开启 `sink.enable.batch-mode` 只改变了刷写和提交方式，不等于已经具备按源序合并的能力。

因此，MySQL 源适配器需要增加或保留一个版本列，Doris 表要在创建目标代时设置顺序列，并且在 schema 演化时保护它不被误删或改成不同语义。若使用现成 pipeline connector，必须验证该版本列如何穿过 event schema、表创建和 Stream Load 列映射；仅靠事后在 Doris 表上加一个自有自增列或更新时间列不满足要求。没有稳定键、版本或顺序列能力的组合，应被阻止或走单独的严格切点档位，而不是算作至少一次就自动正确。

## Doris 成功 load 如何成为覆盖证据

没有 2PC 时，不能把“Flink checkpoint 已完成”写成“Doris 已经提交”。目标代的前沿需要由 Doris 的实际提交构造。

每次 load 应有一个与目标代和运行 generation 绑定的稳定标签（及可查询的提交结果）。成功 load 之后，sink 适配器要留下可查询、可重放的提交记录，至少包含：目标代、表 revision、完整的目标键范围或分区集合、该批覆盖的输入版本区间、Doris 标签和提交结果。仅有“load 请求已发送”或“客户端收到成功响应但尚未持久”都不够；客户端确认丢失时应按标签查询真实提交结果。

一个覆盖封存不是把若干成功 load 的最大版本取最大。只有当某个源窗口内的所有效果都已经分配给 load，这些 load 全部被 Doris 确认为已提交，并且它们覆盖了完整的表分片/键范围和连续版本区间，才能关闭这个目标提交边界。不同 load 可以先后提交，但边界只能在全部相关 load 有结论后关闭。Doris 返回成功却过滤了行、拒绝了一些行或只接受部分列，不能把这个 load 当作全部输入已覆盖；适配器要检查过滤/拒绝计数和错误结果，并让覆盖停在可证明的范围内。

被 Doris 接收并提交、但因目标端已有更大顺序值而保持原值的旧版本，仍是一个已被目标端解决的效果，可以计入覆盖；它不同于被 Stream Load 过滤、拒绝或没有接收的行。否则候选从头重放旧版本时，覆盖水位永远无法越过这些幂等写入。

`p` 或 `w_C` 可以帮助确定“候选从哪读到哪”，但不能证明某个 Doris 标签已经提交。反过来，Doris 的提交记录也不能证明源已经进入 binlog。控制器用前者规划候选，用后者决定能否推进已提交前沿和退休第一类运行。

保留删除标记仍受总体设计的回收下界约束，而且还要覆盖 Doris 自己的 compaction 策略。Doris 的 base/full compaction 或读时合并如果移除了删除状态，而旧运行或旧重放仍可能写入，旧行就会复活；[apache/doris#69409](https://github.com/apache/doris/issues/69409) 正是这种不经过控制器的提前清理。顺序列只解决“墓碑还在时谁获胜”，不能替代引擎对墓碑保留期的保证。上线前必须核对所固定 Doris 版本的修复/保留机制，证明在对应的 `gc_floor` 之前不会由引擎清除需要的删除状态；证明不了时，这个版本收敛档位不成立，只能换用不依赖旧起点重放的路径或阻止该部署。

## 故障与边界

| 情况 | 判断和处理 |
| --- | --- |
| 快照完成 checkpoint 前失败 | 没有成功 checkpoint；分配器不完成，不产生 `PhaseSeal`。重启后重新走快照收尾判断。 |
| 包含 binlog 状态的 checkpoint 失败 | 快照元数据不释放，阶段证明也不能发布；不能拿失败 checkpoint 日志中的 offset。 |
| 元数据释放选项关闭，或释放尚未发生 | `PhaseSeal` 仍应由 binlog 阶段状态和成功 checkpoint 产生；释放不是前置 API。 |
| checkpoint 成功、证据写入前进程崩溃 | 不存在的证据不能使用。恢复后由进度算子保存的状态重发；写入以 generation/checkpoint 幂等且只在完成后发生。 |
| `PhaseSeal` 已写但基线/Doris 还没提交 | 可以规划候选，但不能转移所有权。候选可以从 `p` 启动并先写，交接等待 Doris 基线证书和候选覆盖。 |
| checkpoint 已完成，Doris batch load 仍 pending 或失败 | 源阶段可以前进；Doris 前沿不前进，不能形成覆盖。25.1.0 和 26.3.0 的原版 batch writer 此时都没有可恢复记录，属于丢数，不能声明为受支持。只有改造后的 sink 把这些记录保存在 checkpoint/持久外发表中，或 checkpoint 等它们持久完成后，恢复后才会重发。 |
| load 已提交，客户端未收到确认或证据丢失 | 按标签向 Doris 查询提交结果并持久化记录；不能用重放次数推测。查询不可用时不能把该批计为已覆盖。 |
| 旧的 load 在新 load 之后才提交 | 应由顺序列识别并丢弃旧版本；控制器不能靠批次完成的先后假设顺序。相同版本不同内容应报错。 |
| Doris 成功但过滤/拒绝了部分行 | 该批不是完整覆盖；记录具体拒绝范围并阻塞前沿，不能把 Stream Load 的总体成功当成每一行成功。 |
| `sink.enable.batch-mode=true` 同时设置 `sink.enable-2pc=true` | 3.7 和当前 master 仍选择 batch sink，不会走 2PC；必须检查实际创建的 sink/writer。请求 2PC 而实际为 batch 时阻塞，不能视为 2PC 档位。 |
| 主从切换或分片拓扑变化 | 若适配器不能证明版本仍可比，整个逻辑表用新目标代和完整基线；不能把新时间线的版本和旧代比较。 |
| 回收 tombstone、Doris compaction 提前清理，或旧读者仍在读 | 即使控制器不清理，Doris 也可能在 base/full compaction 中移除 delete-sign 行并让低 sequence 写入复活已删键。必须验证固定版本的保留机制或修复，并按分区/版本域取写者、恢复点和读者 pin 的下界；不具备该能力就阻止版本收敛档位。 |
| 只开启 batch-mode 但表没有顺序列 | 这是普通 last-write-wins，不满足版本收敛；阻止或明确标为不提供该保证。 |

## 实施边界

- **MySQL 源适配器**负责阶段控制记录、`p`、逐行顺序版本、源血缘和可重放的 `specific-offset`/恢复令牌；阶段证明只在 checkpoint 完成后发出。若把证明放在元数据释放回调旁，也不能让证明依赖该释放选项。
- **进度算子**只处理源坐标和 checkpoint 生命周期；它可以在 checkpoint 完成后发布 `PhaseSeal`/水位，但不能据此写入 Doris 已提交前沿。它使用的状态要在恢复后保留可重复发布的依据。
- **Doris sink 适配器**负责顺序列、删除语义、可追踪的 load 标签和成功提交记录；至少一次批写档位必须新增 checkpoint-aware 的待处理批次/外发重试或完成等待，25.1.0 和 26.3.0 的原版 batch sink 都不能直接承担。2PC 是可选的更强提交方式，不是控制器其他部分的先决条件；选择 2PC 时要校验实际 sink/writer，而不是只看开关。
- **控制器**只根据用户选择的交付档位、适配器实际认证的能力和 Doris 目标提交证据推进交接；它不通过 Flink checkpoint、日志或 FKO 状态推断 Doris 已提交，也不把“已经收到 offset”当“已经接管数据”。

## 验证判据

- **阶段与释放。** 在 `scan.incremental.snapshot.metadata.release.enabled` 开启和关闭两种情况下分别注入 checkpoint 失败、checkpoint 完成后崩溃和重复通知；`PhaseSeal` 不得在包含 binlog 状态的成功 checkpoint 前出现，且不能只在释放发生时出现。
- **起点。** 验证 `p` 等于已完成快照高水位的最小值；用 `p` 启动候选时会出现重复但最终收敛。检查实现没有把快速变化的 reader 游标或指标值当启动位点。
- **至少一次不丢（针对改造后的 sink）。** 分别在 3.7/25.1.0 和 master/26.3.0 上复现原版 batch writer 的缺口：checkpoint 成功时 load 尚未落库，然后杀进程，证明原版不能作为受支持档位。对改造后的 sink，在同一个 checkpoint 周期内多次 flush、load 成功后进程被杀、load 已提交但确认丢失、checkpoint 已过而 load 失败时，最终 Doris 收到所有应处理的行。该测试不能只断言“不重复”；必须对照源提交序检查没有缺口，且允许重复 load。
- **实际提交模式。** 在两个版本中配置 `batch-mode=true` 与 `enable-2pc=true` 时验证控制器没有把请求的 2PC 当成已经生效；只有实际 sink/writer 进入事务提交流程并通过提交测试才允许该档位。
- **顺序正确。** 让旧 load 在新 load 后提交、重复提交同版本、删除后重放旧插入、快照行晚于增量行提交；最终键值和删除状态只能前进，不能回退。关闭顺序列时必须明确拒绝或标记为无此保证。
- **证据完整。** 单个 load 成功不能自动推进前沿；缺分区、版本区间不连续、存在 pending load 或存在被过滤行时都要保留缺口。2PC 关闭时，不能把源 checkpoint 当成 Doris 提交凭证。
- **回收与删除复活。** 存在延迟恢复的运行、批次、允许的旧起点或读快照 pin 时，删除标记必须继续参与比较；还要验证 Doris 自己的 base/full compaction 不会在所需窗口内移除 delete-sign 行。用一个已删除键加更小 sequence 的迟到写入复现保留机制是否生效，不能只检查控制器没有调用清理。没有能力证明时只能使用新目标代或阻止该档位。

## 参考

- [FLINK-40697：释放已完成的增量快照分片元数据](https://issues.apache.org/jira/browse/FLINK-40697)
- [本次核对的 Flink CDC master 提交（3.8-SNAPSHOT，2026-12-26）](https://github.com/apache/flink-cdc/commit/0facd80cf3ba4d5c95d0808148e277e54c9b5882)
- [同一提交中 Doris pipeline connector 的 26.3.0 依赖声明](https://github.com/apache/flink-cdc/blob/0facd80cf3ba4d5c95d0808148e277e54c9b5882/flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-doris/pom.xml)
- [Flink CDC 3.7：MySQL source 的元数据释放选项](https://nightlies.apache.org/flink/flink-cdc-docs-release-3.7/docs/connectors/flink-sources/mysql-cdc/)
- [Flink CDC 3.7：Doris pipeline connector 及其 batch/2PC 配置](https://nightlies.apache.org/flink/flink-cdc-docs-release-3.7/docs/connectors/pipeline-connectors/doris/)
- [Flink CDC 3.7：MySQL `MySqlHybridSplitAssigner` 的 binlog split 分配和元数据释放时序](https://github.com/apache/flink-cdc/blob/release-3.7/flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlHybridSplitAssigner.java)
- [Flink CDC 3.7：Doris pipeline sink 的列和行类型序列化](https://github.com/apache/flink-cdc/blob/release-3.7/flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-doris/src/main/java/org/apache/flink/cdc/connectors/doris/sink/DorisEventSerializer.java)
- [Flink CDC 3.7 Doris connector 所依赖的 25.1.0 batch writer](https://github.com/apache/doris-flink-connector/blob/25.1.0/flink-doris-connector/src/main/java/org/apache/doris/flink/sink/batch/DorisBatchWriter.java)
- [Doris connector 26.3.0 `flink-doris-connector-base` 源码包](https://repo1.maven.org/maven2/org/apache/doris/flink-doris-connector-base/26.3.0/flink-doris-connector-base-26.3.0-sources.jar)
- [Doris connector 26.3.0 Flink 1.20 适配层源码包](https://repo1.maven.org/maven2/org/apache/doris/flink-doris-connector-1.20/26.3.0/flink-doris-connector-1.20-26.3.0-sources.jar)
- [Doris Unique Key 模型与 sequence 列](https://doris.apache.org/docs/4.x/key-features/unique-key/)
- [Apache Doris #69409：compaction 清除 delete-sign 后低 sequence 写入使已删键复活](https://github.com/apache/doris/issues/69409)
