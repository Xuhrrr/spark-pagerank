#!/bin/bash
# 下载 Stanford SNAP Wiki-Vote 数据集（与 data/Wiki-Vote.txt 格式一致）
set -e

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DATA_DIR="$PROJECT_DIR/data"
TARGET="$DATA_DIR/Wiki-Vote.txt"

echo "准备 Wiki-Vote 数据集..."

if [ -f "$TARGET" ]; then
    echo "已存在: $TARGET"
    grep -m1 '^# Nodes:' "$TARGET" 2>/dev/null || true
    exit 0
fi

mkdir -p "$DATA_DIR"
echo "从 SNAP 下载 wiki-Vote.txt.gz ..."
wget -q --show-progress -O "$DATA_DIR/Wiki-Vote.txt.gz" \
    "https://snap.stanford.edu/data/wiki-Vote.txt.gz"
gunzip -f "$DATA_DIR/Wiki-Vote.txt.gz"

echo "下载完成: $TARGET"
grep -m3 '^#' "$TARGET" || true
wc -l < <(grep -v '^#' "$TARGET" | grep -v '^[[:space:]]*$') | xargs -I{} echo "边数(约): {}"
