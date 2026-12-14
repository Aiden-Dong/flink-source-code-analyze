### Flink-Sql-Parser

**SQL 语法扩展**。

基于 Calcite 的 Parser，加入 Flink 自己的语法和对应的 SqlNode 类。构建时由 `FMPP` + `JavaCC` 生成 `FlinkSqlParserImpl`

主要内容 :


- `ddl`（SqlCreateTable、SqlWatermark 等）
- `dml`（RichSqlInsert、SqlExecute）
- `dql`（SqlShowJobs、SqlRichExplain）
- `type`、
- `validate` 
- 另有 src/main/codegen 下的 Grammar 模板
