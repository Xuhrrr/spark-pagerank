/**
 * Spark PageRank 实现（迭代 RDD 版本，Scala）
 *
 * PageRank 公式:
 *   PR(v) = (1-d)/N + d * sum(PR(u)/L(u))  对所有指向 v 的 u
 *   d = 阻尼系数 (默认 0.85)
 *   N = 节点总数
 *   L(u) = 节点 u 的出链数
 */
package com.example.pagerank

import org.apache.spark.sql.SparkSession

object PageRank {

  val DefaultDamping = 0.85

  def loadEdges(spark: SparkSession, path: String) = {
    val sc = spark.sparkContext
    sc.textFile(path)
      .filter(line => line.nonEmpty && !line.startsWith("#"))
      .map(_.split("\\s+"))
      .filter(_.length >= 2)
      .map(p => (p(0), p(1)))
  }

  def computePageRank(
      edges: org.apache.spark.rdd.RDD[(String, String)],
      numIters: Int = 10,
      damping: Double = DefaultDamping
  ): org.apache.spark.rdd.RDD[(String, Double)] = {
    val links = edges.groupByKey().mapValues(_.toList).cache()

    val allNodes = links.keys.union(edges.map(_._2)).distinct()
    val n = allNodes.count()

    var ranks = allNodes.map(node => (node, 1.0 / n))

    for (_ <- 0 until numIters) {
      val contribs = links
        .join(ranks)
        .flatMap { case (_, (outNeighbors, rank)) =>
          val outDegree = outNeighbors.size
          if (outDegree == 0) Seq.empty
          else outNeighbors.map(dst => (dst, rank / outDegree))
        }

      val rankSums = contribs.reduceByKey(_ + _)

      ranks = allNodes
        .map(node => (node, 0.0))
        .leftOuterJoin(rankSums)
        .mapValues { case (_, sumOpt) =>
          (1.0 - damping) / n + damping * sumOpt.getOrElse(0.0)
        }
    }

    ranks
  }

  def main(args: Array[String]): Unit = {
    if (args.length < 1) {
      System.err.println("Usage: PageRank <input_path> [iterations] [output_path]")
      sys.exit(1)
    }

    val inputPath = args(0)
    val numIters = if (args.length > 1) args(1).toInt else 10
    val outputPath = if (args.length > 2) Some(args(2)) else None

    val spark = SparkSession.builder().appName("PageRank-Spark").getOrCreate()
    val sc = spark.sparkContext
    sc.setLogLevel("WARN")

    val start = System.currentTimeMillis()
    val edges = loadEdges(spark, inputPath)
    val edgeCount = edges.count()
    val ranks = computePageRank(edges, numIters = numIters)
    val results = ranks.sortBy(-_._2).collect()
    val elapsed = (System.currentTimeMillis() - start) / 1000.0

    println(s"\n=== Spark PageRank 结果 (迭代 $numIters 次) ===")
    println(s"边数: $edgeCount, 节点数: ${results.length}, 耗时: ${"%.2f".format(elapsed)}s\n")
    println(f"${"节点"}%-12s ${"PageRank"}%12s")
    println("-" * 26)
    results.take(20).foreach { case (node, rank) =>
      println(f"$node%-12s $rank%12.6f")
    }
    if (results.length > 20) println(s"... 共 ${results.length} 个节点")

    outputPath.foreach { out =>
      sc.parallelize(results).map { case (n, r) => s"$n\t${"%.8f".format(r)}" }.saveAsTextFile(out)
      println(s"\n结果已保存到: $out")
    }

    spark.stop()
  }
}
