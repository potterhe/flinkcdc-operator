Flink CDC Operator
====

### 问题

- 使用 Flink CDC 大规模表同步场景，持续动态加表(含历史数据)有痛点。`scan.newly-added-table.enabled` 选项实现了动态加表，代价是巨大的状态；[FLINK-40697](https://issues.apache.org/jira/browse/FLINK-40697) 为 source connector 增加了 `scan.incremental.snapshot.metadata.release.enabled` 选项，对此做了优化，代价是元数据释放后，不能动态加表。

### 概要设计

- 以 `MySQL to Doris` Pipeline 为样例来描述。
- 两类任务
  - 第一类(A)，专用于处理新增表的，进入增量阶段后，合并进“第二类任务”。具体来说 `scan.startup.mode` 赋值 `initial`；合并进第二类任务时，应在保证不丢失源变更的前提下，尽量缩短切换时的回溯范围。
  - 第二类(B)，只做增量，可随时销毁任务并从任意回溯位置(binlog)重建任务。`scan.startup.mode` 赋值 `specific-offset`。
- 基于 [Flink Kubernetes Operator](https://nightlies.apache.org/flink/flink-kubernetes-operator-docs-stable/) 提供的能力，在其之上构建一个控制器，实现“第一类”到“第二类”任务的状态迁移。
- 加表时，显式指定分组，在分组上指定是否需要做全量，或只做增量。一般的分组逻辑是：分库分表场景，一个逻辑表是一组；单表场景，一张表是一组；这种分组不是强制的，分组里具体包含哪些表是由 `source.tables` 来决定的。
- “第一类”任务创建的粒度是“表分组”，要设定一个最大并发数量，以避免一次新增过多的全量表时，导致source、sink端过载。

#### 实现的一些技术细节
- `source.server-id` 的分配不能重叠。
- Doris 端有多种写入模式，不强制绑定checkpoint+2pc，将选择权留给用户。pipeline-connector-doris 提供了 `sink.enable.batch-mode` 选项，它允许在一次checkpoint周期内做多次streamload提交，不是“精确一次”语义。


### operator-sdk init

operator-sdk version v1.42.3

```
operator-sdk init --domain apache.org --repo github.com/potterhe/flinkcdc-operator
operator-sdk create api --group flink --version v1alpha1 --kind FlinkCDC --resource --controller
```