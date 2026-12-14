### Flink-Table-Runtime


真正在 `StreamTask` 里运行的 `Table` 算子。planner 生成的 `Transformation` 里包的就是这里的算子，或由这里的基类派生的生成代码

主要内容 : 


- `operators`（calc、join、aggregate、window、rank、deduplicate、over、sort、match、wmassigners、runtimefilter 等）
- `generated`（生成代码的基类）
- `functions`
- `typeutils`（RowData 序列化）
- `hashtable`
- `dataview`（状态视图）
- `keyselector`
- `partitioner`
- `formats/raw`
