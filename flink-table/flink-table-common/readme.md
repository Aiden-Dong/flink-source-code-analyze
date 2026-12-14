### Flink-Table-Common

所有 Table 模块共享的“字典”。定义类型系统、元数据模型和 Connector 契约。连接器开发者主要依赖它

主要内容 : 

- `types`（DataType、LogicalType）
- `catalog`（Catalog、ObjectIdentifier、ResolvedSchema）
- `connector`（DynamicTableSource/Sink 与各类 Supports* 下推接口、ChangelogMode）
- `functions`（UDF 基类）
- `factories`（连接器发现机制）
- `watermark`
- `module`
- `ml`
