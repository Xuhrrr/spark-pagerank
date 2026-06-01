#!/bin/bash
# PageRank 测速：分别运行 Spark / MapReduce，将耗时追加写入 results/benchmark/
#
# 用法:
#   bash scripts/benchmark.sh [input] [iters]
#   bash scripts/benchmark.sh data/Wiki-Vote.txt 10 --runs 3 --tag lab-v1
#   bash scripts/benchmark.sh --spark-only data/Wiki-Vote.txt 10
#   bash scripts/benchmark.sh --mr-only
#   bash scripts/benchmark_report.sh          # 查看历史记录对比表
#
# 输出:
#   results/benchmark/log.jsonl    每条运行一行 JSON（可多次追加，便于跨机器对比）
#   results/benchmark/summary.csv  由 log 生成的表格，可用 Excel 打开
#   results/benchmark/latest.json  最近一次 benchmark 批次摘要

set -e
source "$(dirname "$0")/env.sh"
source "$(dirname "$0")/benchmark_utils.sh"

PROJECT_DIR="$(_benchmark_project_dir)"
BENCH_DIR="$PROJECT_DIR/results/benchmark"
LOG_FILE="$BENCH_DIR/log.jsonl"
CSV_FILE="$BENCH_DIR/summary.csv"
LATEST_FILE="$BENCH_DIR/latest.json"

INPUT="${PAGERANK_INPUT:-$PROJECT_DIR/data/Wiki-Vote.txt}"
ITERS=10
RUNS=1
TAG=""
NOTE=""
RUN_SPARK=1
RUN_MR=1

usage() {
    cat <<EOF
用法: bash scripts/benchmark.sh [选项] [input] [iters]

选项:
  --runs N         每个框架重复运行 N 次（取最后一次写入 log，并打印 min/avg/max）
  --tag NAME       实验标签，写入记录便于筛选（如 lab-server-1）
  --note TEXT      备注（如「集群 4 核」「含编译时间」）
  --spark-only     只测 Spark
  --mr-only        只测 MapReduce
  -h, --help       显示帮助

示例:
  bash scripts/benchmark.sh data/Wiki-Vote.txt 10
  bash scripts/benchmark.sh data/Wiki-Vote.txt 10 --runs 3 --tag wiki-vote-10iter
  bash scripts/benchmark_report.sh
EOF
}

while [ $# -gt 0 ]; do
    case "$1" in
        -h|--help) usage; exit 0 ;;
        --runs) RUNS="$2"; shift 2 ;;
        --tag) TAG="$2"; shift 2 ;;
        --note) NOTE="$2"; shift 2 ;;
        --spark-only) RUN_MR=0; shift ;;
        --mr-only) RUN_SPARK=0; shift ;;
        *)
            if [ -f "$1" ] || [[ "$1" == */* ]] || [[ "$1" == *.txt ]]; then
                INPUT="$1"
            elif [[ "$1" =~ ^[0-9]+$ ]]; then
                ITERS="$1"
            fi
            shift
            ;;
    esac
done

INPUT="$(_benchmark_abs_path "$INPUT")"
EDGE_COUNT="$(_benchmark_count_edges "$INPUT")"
INPUT_NAME="$(basename "$INPUT")"
BATCH_ID="$(date +%Y%m%d-%H%M%S)-$$"

_benchmark_ensure_dir "$BENCH_DIR"

echo "============================================"
echo " PageRank 测速 (Benchmark)"
echo " 批次 ID:   $BATCH_ID"
echo " 输入:      $INPUT"
echo " 边数(约):  ${EDGE_COUNT:-未知}"
echo " 迭代:      $ITERS"
echo " 重复次数:  $RUNS"
echo " 标签:      ${TAG:-（无）}"
echo " 记录目录:  $BENCH_DIR"
echo "============================================"

_run_framework() {
    local framework="$1"
    local script="$2"
    local run_idx="$3"
    local elapsed_file elapsed status record log_id

    elapsed_file="$(mktemp)"

    echo "" >&2
    echo ">>> [$framework] 第 $run_idx/$RUNS 次运行..." >&2

    export BENCHMARK_ELAPSED_FILE="$elapsed_file"
    status="success"
    if ! bash "$script" "$INPUT" "$ITERS" >&2; then
        status="failed"
        echo "0" > "$elapsed_file"
    fi
    unset BENCHMARK_ELAPSED_FILE

    elapsed="$(cat "$elapsed_file" 2>/dev/null || echo "0")"
    rm -f "$elapsed_file"

    log_id="${BATCH_ID}-${framework}-run${run_idx}"
    record="$(_benchmark_make_record "$log_id" "$framework" "$INPUT" "$INPUT_NAME" \
        "$ITERS" "$elapsed" "$EDGE_COUNT" "$TAG" "$NOTE" "$status")"
    _benchmark_append_json "$record" "$LOG_FILE"

    LAST_ELAPSED="$elapsed"
}

declare -a SPARK_TIMES MR_TIMES

LAST_ELAPSED="0"
if [ "$RUN_SPARK" -eq 1 ]; then
    for i in $(seq 1 "$RUNS"); do
        _run_framework spark "$PROJECT_DIR/scripts/run_spark.sh" "$i"
        SPARK_TIMES+=("$LAST_ELAPSED")
    done
fi

if [ "$RUN_MR" -eq 1 ]; then
    for i in $(seq 1 "$RUNS"); do
        _run_framework mapreduce "$PROJECT_DIR/scripts/run_mr.sh" "$i"
        MR_TIMES+=("$LAST_ELAPSED")
    done
fi

_benchmark_rebuild_csv_fallback "$LOG_FILE" "$CSV_FILE"

# 写入本批次摘要 latest.json
if command -v python3 >/dev/null 2>&1; then
    SPARK_TIMES_JSON="$(printf '%s\n' "${SPARK_TIMES[@]}")"
    MR_TIMES_JSON="$(printf '%s\n' "${MR_TIMES[@]}")"
    python3 - "$LATEST_FILE" <<PY
import json
from datetime import datetime, timezone

spark = [float(x) for x in """$SPARK_TIMES_JSON""".split() if x.strip()]
mr = [float(x) for x in """$MR_TIMES_JSON""".split() if x.strip()]

def summary(arr):
    if not arr:
        return None
    return {"runs": len(arr), "min": min(arr), "max": max(arr), "avg": sum(arr)/len(arr), "samples": arr}

obj = {
    "batch_id": "$BATCH_ID",
    "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "input": "$INPUT",
    "input_name": "$INPUT_NAME",
    "edge_count": ${EDGE_COUNT:-null},
    "iterations": $ITERS,
    "runs_per_framework": $RUNS,
    "tag": "$TAG",
    "note": "$NOTE",
    "spark": summary(spark),
    "mapreduce": summary(mr),
}
with open("$LATEST_FILE", "w", encoding="utf-8") as f:
    json.dump(obj, f, ensure_ascii=False, indent=2)
PY
fi

echo ""
echo "============================================"
echo " 测速完成"
echo " 日志: $LOG_FILE"
echo " 表格: $CSV_FILE"
echo "============================================"

_stats() {
    local name="$1"
    shift
    local arr=("$@") min max sum t avg
    if [ ${#arr[@]} -eq 0 ]; then
        return
    fi
    echo ""
    echo "--- $name (${#arr[@]} 次) ---"
    min="${arr[0]}"
    max="${arr[0]}"
    sum=0
    for t in "${arr[@]}"; do
        sum=$(echo "$sum + $t" | bc)
        if (( $(echo "$t < $min" | bc -l) )); then min=$t; fi
        if (( $(echo "$t > $max" | bc -l) )); then max=$t; fi
    done
    avg=$(echo "scale=3; $sum / ${#arr[@]}" | bc)
    echo "  各次(秒): ${arr[*]}"
    echo "  最小: ${min}s  最大: ${max}s  平均: ${avg}s"
}

if [ ${#SPARK_TIMES[@]} -gt 0 ]; then
    _stats "Spark" "${SPARK_TIMES[@]}"
fi
if [ ${#MR_TIMES[@]} -gt 0 ]; then
    _stats "MapReduce" "${MR_TIMES[@]}"
fi

if [ ${#SPARK_TIMES[@]} -gt 0 ] && [ ${#MR_TIMES[@]} -gt 0 ]; then
    spark_last="${SPARK_TIMES[$((${#SPARK_TIMES[@]}-1))]}"
    mr_last="${MR_TIMES[$((${#MR_TIMES[@]}-1))]}"
    if command -v bc >/dev/null 2>&1; then
        ratio=$(echo "scale=2; $mr_last / $spark_last" | bc 2>/dev/null || echo "n/a")
        echo ""
        echo "--- 最近一次对比 ---"
        echo "  Spark:      ${spark_last}s"
        echo "  MapReduce:  ${mr_last}s"
        echo "  MR/Spark:   ${ratio}x"
    fi
fi

echo ""
echo "查看全部历史: bash scripts/benchmark_report.sh"
