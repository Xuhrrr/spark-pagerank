# PageRank: Spark vs MapReduce

在同一数据集与相同 PageRank 算法下，对比 **Apache Spark**（Scala RDD）与 **Hadoop MapReduce**（Java）的编程模型、执行机制与性能表现。

默认数据集：[Stanford SNAP Wiki-Vote](https://snap.stanford.edu/data/wiki-Vote.html)（7115 节点，103689 边）。

## 特性

| 框架 | 语言 | 核心抽象 | 迭代方式 |
|------|------|----------|----------|
| Apache Spark | Scala | RDD | 单 Application 内存循环 |
| Hadoop MapReduce | Java | Map + Reduce | 每轮迭代启动新 Job |

- 两套实现使用**相同公式**（阻尼系数 d = 0.85），结果可交叉验证
- 提供一键对比脚本与 benchmark 工具
- 本地模式运行，无需集群或远程 HDFS

## 环境要求

| 组件 | 版本 | 说明 |
|------|------|------|
| Java | 8+ | 运行 Spark / Hadoop |
| Maven | 3.6+ | 编译项目 |
| Apache Spark | 3.4.4 | 需自行下载（见下方） |
| Apache Hadoop | 3.2+ / 3.3+ | MapReduce 运行依赖，需自行安装 |
| wget | 可选 | 缺失数据时自动下载 |

### 安装 Spark 与 Hadoop

项目**不包含**第三方二进制包（体积过大，不适合 Git）。克隆后请手动下载：

```bash
# Spark（解压到项目根目录）
wget https://archive.apache.org/dist/spark/spark-3.4.4/spark-3.4.4-bin-hadoop3.tgz
tar -xzf spark-3.4.4-bin-hadoop3.tgz

# Hadoop（可选：解压到项目根目录，或通过 HADOOP_HOME 指向已有安装）
wget https://archive.apache.org/dist/hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz
tar -xzf hadoop-3.3.6.tar.gz
```

环境变量（也可写入 `~/.bashrc`）：

```bash
export SPARK_HOME=/path/to/spark-3.4.4-bin-hadoop3
export HADOOP_HOME=/path/to/hadoop-3.3.6   # 或项目内 ./hadoop-3.3.6
export JAVA_HOME=/path/to/jdk
```

## 快速开始

```bash
git clone <your-repo-url>
cd spark-pagerank

# 1. 确认数据集（缺失则自动下载）
head -5 data/Wiki-Vote.txt
# bash scripts/download_data.sh

# 2. 编译
cd mr-pagerank && mvn package -DskipTests && cd ..
cd spark-pagerank && mvn package -DskipTests && cd ..

# 3. 一键对比运行（Spark + MapReduce）
bash scripts/run_all.sh data/Wiki-Vote.txt 10

# 4. 测速（可选）
bash scripts/benchmark.sh data/Wiki-Vote.txt 10 --runs 1 --tag my-machine
bash scripts/benchmark_report.sh
```

分别运行：

```bash
bash scripts/run_spark.sh data/Wiki-Vote.txt 10
bash scripts/run_mr.sh data/Wiki-Vote.txt 10
```

成功标志：控制台打印 Top-20 排名，节点数均为 **7115**；输出目录为 `results/spark_output/` 与 `results/mr_output/final/`。

## 项目结构

```
spark-pagerank/
├── README.md
├── data/
│   └── Wiki-Vote.txt              # SNAP 数据集（可用 download_data.sh 重新下载）
├── spark-pagerank/                # Spark 实现（Scala）
│   ├── pom.xml
│   └── src/main/scala/.../PageRank.scala
├── mr-pagerank/                   # MapReduce 实现（Java）
│   ├── pom.xml
│   └── src/main/java/.../
│       ├── PageRankDriver.java
│       ├── PageRankMapper.java
│       └── PageRankReducer.java
├── hadoop-local/etc/hadoop/       # 本地模式配置（fs.defaultFS=file:///）
├── scripts/
│   ├── env.sh                     # 环境变量
│   ├── run_spark.sh / run_mr.sh / run_all.sh
│   ├── benchmark.sh / benchmark_report.sh
│   └── download_data.sh
└── results/                       # 运行输出（大部分由 .gitignore 排除）
    ├── RUN_SUMMARY.md             # 示例结果摘要
    └── comparison_report.txt      # Spark/MR 一致性报告
```

## PageRank 算法

迭代公式（两套实现共用）：

```
PR(v) = (1 - d) / N + d × Σ_{u→v} [ PR(u) / L(u) ]
```

| 符号 | 含义 |
|------|------|
| `d` | 阻尼系数，默认 **0.85** |
| `N` | 节点总数 |
| `L(u)` | 节点 u 的出链数 |

**MapReduce**：Driver 预处理图结构 + 每轮一个 MR Job（Mapper 分发贡献，Reducer 聚合更新）。  
**Spark**：`links.cache()` 缓存邻接表，`for` 循环内 `join → flatMap → reduceByKey → leftOuterJoin` 完成迭代。

## 实验结果

在 Wiki-Vote 数据集、10 次迭代、`local[*]` 模式下的参考结果：

| 指标 | Spark | MapReduce |
|------|-------|-----------|
| 节点数 | 7115 | 7115 |
| 脚本总耗时 | 7.73 s | 15.03 s |
| Spark vs MR 速度比 | — | 1.94× |
| 最大绝对误差 | — | 1.70×10⁻⁷（**PASS**） |

Top-3 节点（Spark）：4037 (0.001943)、15 (0.001557)、6634 (0.001552)。

完整对比见 [`results/RUN_SUMMARY.md`](results/RUN_SUMMARY.md) 与 [`results/comparison_report.txt`](results/comparison_report.txt)。换机器后请重新运行实验更新结果。

## Spark vs MapReduce

```
MapReduce（每轮迭代）:  磁盘 → Map → Shuffle → Reduce → 磁盘 → 下一轮重新读
Spark（全部迭代）:      磁盘 → 内存 cache(links) → 迭代 1..N → 可选落盘
```

| 维度 | MapReduce | Spark |
|------|-----------|-------|
| 中间结果 | 每步落盘 | 默认内存，可 cache |
| 迭代支持 | Driver 外部循环启动 Job | Application 内原生循环 |
| 代码量 | ~200 行，3 个 Java 类 | ~100 行 Scala 单文件 |
| 适用场景 | 一次性超大规模批处理 | 迭代算法、交互查询、ML |

> MapReduce 是"算完存盘、下次重读"的批处理流水线；Spark 是"数据放内存反复算"的通用计算引擎。PageRank 这类多轮迭代算法天然更适合 Spark，但 MapReduce 实现更清晰地展示了 Map → Shuffle → Reduce 的基本原理。

## 常见问题

**Q: Spark 报 `Connection refused localhost:9000`**

系统 Hadoop 配置指向了远程 HDFS。请通过 `scripts/run_*.sh` 运行（会自动加载 `hadoop-local/etc/hadoop`，强制 `file:///`）。

**Q: MapReduce 报 `Cannot initialize Cluster`**

请用 `hadoop jar` 方式运行（`scripts/run_mr.sh` 已封装），并确保 `HADOOP_HOME` 正确设置。

**Q: 如何修改迭代次数？**

```bash
bash scripts/run_spark.sh data/Wiki-Vote.txt 20
```

阻尼系数在源码中修改：`PageRank.scala` 的 `DefaultDamping` 与 Java 侧 `DAMPING`（默认均为 0.85）。

**Q: Spark Web UI**

运行 Spark 作业时访问 `http://localhost:4040` 查看 DAG 与 Stage。

## 参考资料

- [PageRank 原始论文](http://ilpubs.stanford.edu:8090/422/1/1999-66.pdf)
- [Spark 论文 (NSDI 2012)](https://www.usenix.org/system/files/conference/nsdi12/nsdi12-final138.pdf)
- [MapReduce 论文 (OSDI 2004)](https://research.google/pubs/pub62/)
- [Stanford SNAP Wiki-Vote](https://snap.stanford.edu/data/wiki-Vote.html)
- [Apache Spark 文档](https://spark.apache.org/docs/3.4.4/)
- [Hadoop MapReduce 教程](https://hadoop.apache.org/docs/r3.3.6/hadoop-mapreduce-client/hadoop-mapreduce-client-core/MapReduceTutorial.html)
