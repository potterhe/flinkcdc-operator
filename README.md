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