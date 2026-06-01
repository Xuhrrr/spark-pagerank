package com.example.pagerank;

import java.io.IOException;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

/**
 * 解析图数据，输出格式: node \t rank \t outlink1,outlink2,...
 * 对于边 (src, dst)，在第一次迭代前由 Driver 预处理为上述格式
 */
public class PageRankMapper extends Mapper<LongWritable, Text, Text, Text> {

    private static final double DAMPING = 0.85;

    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {
        String line = value.toString().trim();
        if (line.isEmpty() || line.startsWith("#")) {
            return;
        }

        String[] parts = line.split("\t");
        if (parts.length < 2) {
            return;
        }

        String node = parts[0];
        double rank = Double.parseDouble(parts[1]);
        String outlinks = parts.length > 2 ? parts[2] : "";

        // 保留节点结构信息
        context.write(new Text(node), new Text("STRUCT|" + rank + "|" + outlinks));

        // 向每个出链节点分发 rank
        if (!outlinks.isEmpty()) {
            String[] links = outlinks.split(",");
            double contrib = rank / links.length;
            for (String link : links) {
                context.write(new Text(link.trim()), new Text("CONTRIB|" + contrib));
            }
        }
    }
}
