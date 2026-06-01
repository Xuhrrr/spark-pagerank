package com.example.pagerank;

import java.io.*;
import java.util.*;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.*;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.MRConfig;

/**
 * MapReduce PageRank 驱动程序
 * 每次迭代启动一个 MapReduce Job，共需 numIters 次
 */
public class PageRankDriver {

    private static final double DAMPING = 0.85;

    /**
     * 预处理：将边列表转为 node \t rank \t outlinks 格式
     */
    static String prepareGraph(String inputPath, String workDir, Configuration conf) throws IOException {
        FileSystem fs = FileSystem.get(conf);
        Path input = new Path(inputPath);
        Path prepared = new Path(workDir + "/graph_prepared");

        if (fs.exists(prepared)) {
            fs.delete(prepared, true);
        }

        // 读取边，构建邻接表
        Map<String, List<String>> adj = new LinkedHashMap<>();
        Set<String> allNodes = new LinkedHashSet<>();

        try (BufferedReader br = new BufferedReader(new InputStreamReader(fs.open(input)))) {
            String line;
            while ((line = br.readLine()) != null) {
                line = line.trim();
                if (line.isEmpty() || line.startsWith("#")) continue;
                String[] parts = line.split("\\s+");
                if (parts.length < 2) continue;
                String src = parts[0], dst = parts[1];
                allNodes.add(src);
                allNodes.add(dst);
                adj.computeIfAbsent(src, k -> new ArrayList<>()).add(dst);
            }
        }

        long n = allNodes.size();
        double initRank = 1.0 / n;

        // 写入 prepared 文件
        Path outFile = new Path(prepared, "part-00000");
        try (FSDataOutputStream out = fs.create(outFile)) {
            for (String node : allNodes) {
                List<String> links = adj.getOrDefault(node, Collections.emptyList());
                String outlinkStr = String.join(",", links);
                out.writeBytes(String.format("%s\t%.8f\t%s\n", node, initRank, outlinkStr));
            }
        }

        conf.setLong("pagerank.numNodes", n);
        System.out.println("图预处理完成: " + n + " 个节点");
        return prepared.toString();
    }

    static boolean runIteration(Configuration conf, String input, String output) throws Exception {
        Configuration jobConf = new Configuration(false);
        jobConf.set(MRConfig.FRAMEWORK_NAME, "local");
        jobConf.set("mapreduce.jobtracker.address", "local");
        jobConf.set("fs.defaultFS", "file:///");
        jobConf.setLong("pagerank.numNodes", conf.getLong("pagerank.numNodes", 1));

        System.out.println("  MR framework = " + jobConf.get(MRConfig.FRAMEWORK_NAME));

        Job job = new Job(jobConf, "PageRank-Iteration");
        job.setJarByClass(PageRankDriver.class);
        job.setMapperClass(PageRankMapper.class);
        job.setReducerClass(PageRankReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.setNumReduceTasks(1);

        FileInputFormat.addInputPath(job, new Path(input));
        Path outPath = new Path(output);
        FileSystem.get(conf).delete(outPath, true);
        FileOutputFormat.setOutputPath(job, outPath);

        return job.waitForCompletion(true);
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage: PageRankDriver <input> <output_dir> [iterations]");
            System.exit(1);
        }

        String inputPath = args[0];
        String outputBase = args[1];
        int numIters = args.length > 2 ? Integer.parseInt(args[2]) : 10;

        Configuration conf = new Configuration(false);
        conf.set(MRConfig.FRAMEWORK_NAME, "local");
        conf.set("mapreduce.jobtracker.address", "local");
        conf.set("fs.defaultFS", "file:///");

        long start = System.currentTimeMillis();

        String workDir = outputBase + "/work";
        String prepared = prepareGraph(inputPath, workDir, conf);

        String currentInput = prepared;
        for (int i = 0; i < numIters; i++) {
            String iterOutput = workDir + "/iter_" + i;
            System.out.println(">>> 迭代 " + (i + 1) + "/" + numIters);
            if (!runIteration(conf, currentInput, iterOutput)) {
                System.err.println("迭代 " + (i + 1) + " 失败");
                System.exit(1);
            }
            currentInput = iterOutput;
        }

        // 复制最终结果
        FileSystem fs = FileSystem.get(conf);
        Path finalOut = new Path(outputBase + "/final");
        if (fs.exists(finalOut)) fs.delete(finalOut, true);
        FileUtil.copy(fs, new Path(currentInput), fs, finalOut, false, conf);

        long elapsed = System.currentTimeMillis() - start;

        // 打印结果
        System.out.println("\n=== MapReduce PageRank 结果 (迭代 " + numIters + " 次) ===");
        System.out.println("耗时: " + (elapsed / 1000.0) + "s\n");

        List<Map.Entry<String, Double>> results = new ArrayList<>();
        RemoteIterator<LocatedFileStatus> files = fs.listFiles(finalOut, false);
        while (files.hasNext()) {
            LocatedFileStatus status = files.next();
            if (status.getPath().getName().startsWith("part-")) {
                try (BufferedReader br = new BufferedReader(new InputStreamReader(fs.open(status.getPath())))) {
                    String line;
                    while ((line = br.readLine()) != null) {
                        String[] parts = line.split("\t");
                        results.add(new AbstractMap.SimpleEntry<>(parts[0], Double.parseDouble(parts[1])));
                    }
                }
            }
        }

        results.sort((a, b) -> Double.compare(b.getValue(), a.getValue()));
        System.out.printf("%-12s %12s%n", "节点", "PageRank");
        System.out.println("--------------------------");
        for (int i = 0; i < Math.min(20, results.size()); i++) {
            Map.Entry<String, Double> e = results.get(i);
            System.out.printf("%-12s %12.6f%n", e.getKey(), e.getValue());
        }
        if (results.size() > 20) {
            System.out.println("... 共 " + results.size() + " 个节点");
        }
    }
}
