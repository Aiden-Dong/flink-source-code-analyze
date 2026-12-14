### Flink-Table-Code-Splitter

JVM 对单个方法有字节码大小上限，SQL 很复杂时生成的方法会超限，这个模块把它拆成多个小方法。测试文件远多于源码，说明拆分规则覆盖的边界情况很多

主要内容 : 

- `JavaCodeSplitter`
- `FunctionSplitter`
- `BlockStatementSplitter` 等	生成代码的“拆分器”。
