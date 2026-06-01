#!/bin/bash
# 环境变量配置（本地模式，避免连接远程 HDFS）
PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

export JAVA_HOME="${JAVA_HOME:-$(dirname $(dirname $(readlink -f $(which java))))}"
export SPARK_HOME="${SPARK_HOME:-$PROJECT_DIR/spark-3.4.4-bin-hadoop3}"
export HADOOP_CONF_DIR="$PROJECT_DIR/hadoop-local/etc/hadoop"

if [ -d "$PROJECT_DIR/hadoop-3.3.6" ]; then
    export HADOOP_HOME="${HADOOP_HOME:-$PROJECT_DIR/hadoop-3.3.6}"
fi

if [ -n "$HADOOP_HOME" ]; then
    export PATH="$HADOOP_HOME/bin:$PATH"
fi

export PATH="$SPARK_HOME/bin:$PATH"
export HADOOP_OPTS="-Djava.net.preferIPv4Stack=true"

export PAGERANK_INPUT="${PAGERANK_INPUT:-$PROJECT_DIR/data/Wiki-Vote.txt}"

echo "JAVA_HOME=$JAVA_HOME"
echo "SPARK_HOME=$SPARK_HOME"
echo "HADOOP_HOME=${HADOOP_HOME:-<未设置>}"
echo "HADOOP_CONF_DIR=$HADOOP_CONF_DIR"
