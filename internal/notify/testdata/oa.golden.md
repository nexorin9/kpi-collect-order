# 绩效月结到数试验会签材料

- 试验编号：`trial-demo`
- 目标调度器：`airflow`
- 操作：`patch_dag_node`
- 计划哈希：`aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa`
- 门禁状态：**approved**

## keep/discard 日志摘要

- 候选总数：`2`
- 保留：`1`
- 淘汰：`1`
- 违规数：`1`
- 首个分叉：`event-2`

## 候选对比

|候选|值|评分|决定|理由|首个分叉|
|---|---|---:|---|---|---|
|candidate-a|120|0.800000|keep|基线通过||
|candidate-b|60|0.200000|discard|unready_read|event-2|

## 硬约束淘汰印章

- **unready_read**：源表未齐；首个分叉 `event-2`；违规数 `1`

## 影响节点

- `汇总节点`
- `<需要复核>`

## 双签状态

|角色|签署人|状态|时间|
|---|---|---|---|
|statistician|统计员甲|已签|—|
|ops||待签|—|
