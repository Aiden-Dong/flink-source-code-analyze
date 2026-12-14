#### Flink-Table-Api-Java

**Table API** 本体。你写的 `table.filter().select()` 就在这里，内部生成 `QueryOperation` 树。
delegation 下的接口是它和 planner 之间的缝

主要内容 : 

- `api`（Table、TableEnvironment、TableConfig、窗口 Tumble/Slide/Session、Expressions）
- `operations`（各种 QueryOperation、DDL/Show/Describe 等 Operation）
- `catalog`（CatalogManager）
- `expressions`（表达式与解析器）
- `delegation`（Planner、Parser、Executor 接口）
