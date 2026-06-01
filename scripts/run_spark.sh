#!/bin/bash
set -e
source "$(dirname "$0")/env.sh"

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
INPUT="${1:-${PAGERANK_INPUT:-$PROJECT_DIR/data/Wiki-Vote.txt}}"
ITERS="${2:-10}"
OUTPUT="$PROJECT_DIR/results/spark_output"

JAR="$PROJECT_DIR/spark-pagerank/target/spark-pagerank-1.0.jar"
if [ ! -f "$JAR" ]; then
    echo "编译 Spark 项目..."
    cd "$PROJECT_DIR/spark-pagerank"
    mvn -q package -DskipTests
    cd "$PROJECT_DIR"
fi

# 转为绝对路径（Linux: readlink -f；macOS 回退 realpath）
if command -v realpath >/dev/null 2>&1; then
    INPUT="$(realpath "$INPUT")"
elif readlink -f "$INPUT" >/dev/null 2>&1; then
    INPUT="$(readlink -f "$INPUT")"
else
    INPUT="$(cd "$(dirname "$INPUT")" && pwd)/$(basename "$INPUT")"
fi

rm -rf "$OUTPUT"

echo "运行 Spark PageRank (Scala)..."
echo "输入: $INPUT, 迭代: $ITERS"

START=$(date +%s.%N)
"$SPARK_HOME/bin/spark-submit" \
    --master "local[*]" \
    --driver-memory 1g \
    --class com.example.pagerank.PageRank \
    --conf "spark.hadoop.fs.defaultFS=file:///" \
    --conf "spark.driver.host=127.0.0.1" \
    "$JAR" \
    "$INPUT" "$ITERS" "$OUTPUT"
END=$(date +%s.%N)
ELAPSED=$(echo "$END - $START" | bc)

if [ -n "$BENCHMARK_ELAPSED_FILE" ]; then
    echo "$ELAPSED" > "$BENCHMARK_ELAPSED_FILE"
fi

echo "Spark 总耗时: ${ELAPSED}s"
echo "结果保存在: $OUTPUT"
