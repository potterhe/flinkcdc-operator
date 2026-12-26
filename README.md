Flink CDC Operator
====

### 问题

- 大规模表同步场景，持续动态加表(含历史数据)不够连贯。`scan.newly-added-table.enabled` 选项实现了动态加表，代价是巨大的状态；Flink CDC 3.7.0 [FLINK-40697](https://issues.apache.org/jira/browse/FLINK-40697) 为 source connector 增加了 `scan.incremental.snapshot.metadata.release.enabled` 选项，对此做了优化，代价是元数据释放后，不能动态加表。
- source端分库分表时，表的规模非常大。
- 敏感列
- `source.tables` 的维护性


### 概要设计

- 两类任务
  - 第一类，专用于处理新增表，进入binlog阶段后，合并进“第二类任务”。具体来说 `scan.startup.mode` 赋值 `initial`；合并进第二类任务时，binlog位点必须保证checkpoint有效的。
  - 第二类，只做增量，可随时销毁任务并从任意 binlog 位置重建任务。`scan.startup.mode` 赋值 `specific-offset`。
- 基于 [Flink Kubernetes Operator](https://nightlies.apache.org/flink/flink-kubernetes-operator-docs-stable/) 提供的能力，在其之上构建一个控制器，实现“第一类”到“第二类”任务的状态迁移。

> 以上是初始构想。详细设计对其中的表述作了收紧：“合并”指控制面转移逻辑表的所有权，不合并两个 Flink 作业的状态；“任意 binlog 位置”指经适配器认证、仍在日志保留和 schema 窗口内且不低于回收下界的位置；checkpoint 有效本身不能证明跨任务的数据交接安全。交接依据是目标端的持久提交证据。

### 详细设计

- [设计：可重建的增量任务与安全的表交接](docs/design.md)
- [MySQL → Doris：源阶段、checkpoint 与落库提交](docs/mysql-doris.md)

详细设计说明了为什么不能在两个 Flink 作业之间直接合并状态或依赖 savepoint 中的位点，并给出替代方案：不可变运行、目标代内的带版本写入、完整覆盖证明和所有权转移。它也明确了版本去重不能弥补运行内未持久提交的数据，以及 schema/列策略变化、分片拓扑变化和无继任者停止如何走独立路径。文中还覆盖了表集合生成、敏感列、故障恢复、规模边界和分阶段实现顺序。这是设计草案，不代表相关能力已经实现。

MySQL → Doris 专项设计说明了如何从 MySQL source 的成功 checkpoint 确认进入 binlog 阶段及其安全起点，如何与该 checkpoint 上的元数据释放共用完成条件但不依赖释放选项，以及取消 2PC 需要的数据面无损重试和 Doris 提交证据。它覆盖 Flink CDC 3.7/25.1.0 与当前 master/26.3.0：两版的原版 batch writer 仍不满足该前提，仅依赖 batch-mode、2PC 开关或唯一键时都缺少所声明的保证。
