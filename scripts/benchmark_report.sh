#!/bin/bash
# 从 results/benchmark/log.jsonl 打印对比表

set -e
source "$(dirname "$0")/benchmark_utils.sh"

PROJECT_DIR="$(_benchmark_project_dir)"
LOG_FILE="$PROJECT_DIR/results/benchmark/log.jsonl"
CSV_FILE="$PROJECT_DIR/results/benchmark/summary.csv"

if [ ! -f "$LOG_FILE" ]; then
    echo "尚无测速记录。请先运行: bash scripts/benchmark.sh"
    exit 0
fi

_benchmark_rebuild_csv_fallback "$LOG_FILE" "$CSV_FILE"

echo "============================================"
echo " PageRank 测速历史记录"
echo " 日志: $LOG_FILE"
echo " CSV:  $CSV_FILE"
echo "============================================"
echo ""

if command -v python3 >/dev/null 2>&1; then
    python3 - "$LOG_FILE" <<'PY'
import json, sys
from pathlib import Path

path = Path(sys.argv[1])
rows = []
for line in path.read_text(encoding="utf-8").splitlines():
    line = line.strip()
    if not line:
        continue
    try:
        rows.append(json.loads(line))
    except json.JSONDecodeError:
        pass

if not rows:
    print("（空）")
    sys.exit(0)

hdr = ("时间", "框架", "数据", "迭代", "耗时(s)", "边数", "主机", "标签", "状态")
fmt = "{:<20} {:<12} {:<18} {:>4} {:>10} {:>8} {:<16} {:<12} {:<8}"
print(fmt.format(*hdr))
print("-" * 110)

for r in rows:
    ts = (r.get("timestamp") or "")[:19].replace("T", " ")
    print(fmt.format(
        ts,
        r.get("framework", ""),
        (r.get("input_name") or "")[:18],
        r.get("iterations", ""),
        "{:.3f}".format(float(r.get("elapsed_seconds") or 0)),
        r.get("edge_count") if r.get("edge_count") is not None else "",
        (r.get("hostname") or "")[:16],
        (r.get("tag") or "")[:12],
        r.get("status", ""),
    ))

print()
print(f"共 {len(rows)} 条记录。")

# 按 (input_name, iterations, tag) 分组对比 spark vs mapreduce
from collections import defaultdict
groups = defaultdict(lambda: {"spark": [], "mapreduce": []})
for r in rows:
    if r.get("status") != "success":
        continue
    key = (r.get("input_name"), r.get("iterations"), r.get("tag") or "")
    fw = r.get("framework", "")
    if fw in groups[key]:
        groups[key][fw].append(float(r.get("elapsed_seconds") or 0))

comparisons = [(k, v) for k, v in groups.items() if v["spark"] and v["mapreduce"]]
if comparisons:
    print("--- 同配置 Spark vs MapReduce（各取成功记录平均）---")
    print(f"{'数据':<20} {'迭代':>4} {'标签':<12} {'Spark(s)':>10} {'MR(s)':>10} {'MR/Spark':>10}")
    print("-" * 72)
    for (iname, iters, tag), v in sorted(comparisons):
        s_avg = sum(v["spark"]) / len(v["spark"])
        m_avg = sum(v["mapreduce"]) / len(v["mapreduce"])
        ratio = m_avg / s_avg if s_avg else 0
        print(f"{iname:<20} {iters:>4} {(tag or '-'):<12} {s_avg:>10.3f} {m_avg:>10.3f} {ratio:>10.2f}x")
PY
else
    echo "（安装 python3 可显示格式化表格，或直接打开 $CSV_FILE）"
    tail -20 "$LOG_FILE"
fi
