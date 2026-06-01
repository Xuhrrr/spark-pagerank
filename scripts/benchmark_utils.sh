# benchmark 工具函数（由 benchmark.sh source，勿直接执行）

_benchmark_project_dir() {
    cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd
}

_benchmark_abs_path() {
    local p="$1"
    if command -v realpath >/dev/null 2>&1; then
        realpath "$p"
    elif readlink -f "$p" >/dev/null 2>&1; then
        readlink -f "$p"
    else
        echo "$(cd "$(dirname "$p")" && pwd)/$(basename "$p")"
    fi
}

_benchmark_now_iso() {
    date -u +"%Y-%m-%dT%H:%M:%SZ" 2>/dev/null || date +"%Y-%m-%dT%H:%M:%S%z"
}

_benchmark_count_edges() {
    local input="$1"
    if [ ! -f "$input" ]; then
        echo ""
        return
    fi
    grep -v '^#' "$input" | grep -v '^[[:space:]]*$' | wc -l | tr -d ' '
}

_benchmark_ensure_dir() {
    local dir="$1"
    mkdir -p "$dir"
}

# 追加一条 JSON 记录到 log.jsonl
_benchmark_append_json() {
    local record="$1"
    local log_file="$2"
    _benchmark_ensure_dir "$(dirname "$log_file")"
    printf '%s\n' "$record" >> "$log_file"
}

# 从 log.jsonl 重建 summary.csv（表头 + 全部记录）
_benchmark_rebuild_csv() {
    local log_file="$1"
    local csv_file="$2"
    _benchmark_ensure_dir "$(dirname "$csv_file")"

    echo "timestamp,framework,input_name,iterations,elapsed_seconds,edge_count,hostname,tag,note,status,log_id" > "$csv_file"
    if [ ! -f "$log_file" ]; then
        return 0
    fi

    python3 - "$log_file" "$csv_file" <<'PY' || true
import csv, json, sys
path, out = sys.argv[1], sys.argv[2]
fields = ["timestamp","framework","input_name","iterations","elapsed_seconds",
          "edge_count","hostname","tag","note","status","id"]
rows = []
with open(path, encoding="utf-8") as f:
    for line in f:
        line = line.strip()
        if not line:
            continue
        try:
            rows.append(json.loads(line))
        except json.JSONDecodeError:
            pass
with open(out, "w", encoding="utf-8", newline="") as f:
    w = csv.writer(f)
    w.writerow(fields)
    for o in rows:
        w.writerow([o.get(k, "") for k in fields])
PY
}

# 无 python3 时用 jq 或跳过 CSV 重建
_benchmark_rebuild_csv_fallback() {
    local log_file="$1"
    local csv_file="$2"
    if command -v python3 >/dev/null 2>&1; then
        _benchmark_rebuild_csv "$log_file" "$csv_file"
        return
    fi
    if command -v jq >/dev/null 2>&1 && [ -f "$log_file" ]; then
        _benchmark_ensure_dir "$(dirname "$csv_file")"
        echo "timestamp,framework,input_name,iterations,elapsed_seconds,edge_count,hostname,tag,note,status,log_id" > "$csv_file"
        jq -r '[.timestamp,.framework,.input_name,.iterations,.elapsed_seconds,.edge_count,.hostname,.tag,.note,.status,.id] | @csv' \
            "$log_file" >> "$csv_file" 2>/dev/null || true
    fi
}

_benchmark_make_record() {
    local id="$1" framework="$2" input="$3" input_name="$4" iters="$5"
    local elapsed="$6" edges="$7" tag="$8" note="$9" status="${10}"
    local ts host
    ts="$(_benchmark_now_iso)"
    host="$(hostname 2>/dev/null || echo unknown)"

    python3 -c '
import json, sys
print(json.dumps({
    "id": sys.argv[1],
    "timestamp": sys.argv[2],
    "framework": sys.argv[3],
    "input": sys.argv[4],
    "input_name": sys.argv[5],
    "iterations": int(sys.argv[6]),
    "elapsed_seconds": float(sys.argv[7]),
    "edge_count": int(sys.argv[8]) if sys.argv[8] else None,
    "hostname": sys.argv[9],
    "tag": sys.argv[10],
    "note": sys.argv[11],
    "status": sys.argv[12],
}, ensure_ascii=False))
' "$id" "$ts" "$framework" "$input" "$input_name" "$iters" "$elapsed" "$edges" \
      "$host" "$tag" "$note" "$status" 2>/dev/null || \
    printf '{"id":"%s","timestamp":"%s","framework":"%s","input":"%s","input_name":"%s","iterations":%s,"elapsed_seconds":%s,"edge_count":%s,"hostname":"%s","tag":"%s","note":"%s","status":"%s"}\n' \
        "$id" "$ts" "$framework" "$input" "$input_name" "$iters" "$elapsed" \
        "${edges:-null}" "$host" "$tag" "$note" "$status"
}
