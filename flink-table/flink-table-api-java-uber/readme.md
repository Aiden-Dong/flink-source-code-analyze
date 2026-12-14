### Flink-Table-Api-Java-Uber

打包用的“胖 jar”。

主要内容 : 

- 用 `shade` 把 `common`、`api-java`、`bridge-base`、`java-bridge`、`sql-gateway-api` 合成一个 jar，并带上 `icu4j`
