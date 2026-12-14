### Flink-Table-Planner


整个 Table 的“大脑”，也是最大的模块。
负责**校验**、**SqlToRel**、**规则优化**、**物理计划**、**ExecNode 翻译**、**代码生成**。

plan/nodes/exec 下是 ExecNode 体系，plan/optimize 下是优化阶段编排


主要内容 : 

Java：

- operations（SqlNode → Operation 转换）
- delegation（PlannerContext、ParserImpl、DefaultExecutor）
- calcite
- codegen
- connectors
- functions
- hint
- lineage
- catalog

Scala：

- optimize
- rules
- nodes
- cost
- trait
- metadata
- reuse
- calcite
- codegen
- delegation
