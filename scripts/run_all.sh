#!/bin/bash
# 一键运行对比实验
set -e
source "$(dirname "$0")/env.sh"
PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

INPUT="${1:-${PAGERANK_INPUT:-$PROJECT_DIR/data/Wiki-Vote.txt}}"
ITERS="${2:-10}"

echo "============================================"
echo " PageRank 对比实验"
echo " 输入: $INPUT"
echo " 迭代次数: $ITERS"
echo "============================================"

echo ""
echo ">>> [1/2] 运行 Spark PageRank..."
bash "$PROJECT_DIR/scripts/run_spark.sh" "$INPUT" "$ITERS"

echo ""
echo ">>> [2/2] 运行 MapReduce PageRank..."
bash "$PROJECT_DIR/scripts/run_mr.sh" "$INPUT" "$ITERS"

echo ""
echo "============================================"
echo " 实验完成！结果目录:"
echo "   Spark:      $PROJECT_DIR/results/spark_output"
echo "   MapReduce:  $PROJECT_DIR/results/mr_output/final"
echo "============================================"
