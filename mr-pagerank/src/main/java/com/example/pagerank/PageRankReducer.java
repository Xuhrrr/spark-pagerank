package com.example.pagerank;

import java.io.IOException;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/**
 * 聚合 PageRank 贡献值，更新节点 rank
 */
public class PageRankReducer extends Reducer<Text, Text, Text, Text> {

    private static final double DAMPING = 0.85;
    private long numNodes;

    @Override
    protected void setup(Context context) {
        numNodes = context.getConfiguration().getLong("pagerank.numNodes", 1);
    }

    @Override
    protected void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {
        double rankSum = 0.0;
        double oldRank = 0.0;
        String outlinks = "";

        for (Text val : values) {
            String s = val.toString();
            if (s.startsWith("STRUCT|")) {
                String[] parts = s.split("\\|");
                oldRank = Double.parseDouble(parts[1]);
                outlinks = parts.length > 2 ? parts[2] : "";
            } else if (s.startsWith("CONTRIB|")) {
                rankSum += Double.parseDouble(s.substring(8));
            }
        }

        double newRank = (1 - DAMPING) / numNodes + DAMPING * rankSum;
        context.write(key, new Text(String.format("%.8f\t%s", newRank, outlinks)));
    }
}
