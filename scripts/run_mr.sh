#!/bin/bash
set -e
source "$(dirname "$0")/env.sh"

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
INPUT="${1:-${PAGERANK_INPUT:-$PROJECT_DIR/data/Wiki-Vote.txt}}"
ITERS="${2:-10}"
OUTPUT="$PROJECT_DIR/results/mr_output"

# 编译（如尚未编译）
JAR="$PROJECT_DIR/mr-pagerank/target/mr-pagerank-1.0.jar"
if [ ! -f "$JAR" ]; then
    echo "编译 MapReduce 项目..."
    cd "$PROJECT_DIR/mr-pagerank"
    mvn -q package -DskipTests
    cd "$PROJECT_DIR"
fi

if [ -z "$HADOOP_HOME" ] || [ ! -x "$HADOOP_HOME/bin/hadoop" ]; then
    echo "错误: 未找到 Hadoop。请设置 HADOOP_HOME，或将 Hadoop 解压到项目根目录 hadoop-3.3.6/" >&2
    echo "  示例: export HADOOP_HOME=/opt/hadoop-3.3.6" >&2
    exit 1
fi

export HADOOP_CONF_DIR="$PROJECT_DIR/hadoop-local/etc/hadoop"

rm -rf "$OUTPUT"

echo "运行 MapReduce PageRank..."
echo "输入: $INPUT, 迭代: $ITERS"

START=$(date +%s.%N)
"$HADOOP_HOME/bin/hadoop" jar "$JAR" "$INPUT" "$OUTPUT" "$ITERS"
END=$(date +%s.%N)
ELAPSED=$(echo "$END - $START" | bc)

if [ -n "$BENCHMARK_ELAPSED_FILE" ]; then
    echo "$ELAPSED" > "$BENCHMARK_ELAPSED_FILE"
fi

echo "MapReduce 总耗时: ${ELAPSED}s"
echo "结果保存在: $OUTPUT/final"
