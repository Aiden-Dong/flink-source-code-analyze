### Flink-Table-Calcite-Bridge


极薄的一层，向 `planner` 插件暴露 Calcite 的 API（`RelNode`、`RelOptCluster`、`RelBuilder`），同时带着 `calcite-core` 依赖

主要内容 : 

- `CalciteContext`
- `PlannerExternalQueryOperation`
