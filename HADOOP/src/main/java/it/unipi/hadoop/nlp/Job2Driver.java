package it.unipi.hadoop.nlp;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

public class Job2Driver extends Configured implements Tool {
    static Job buildJob(Configuration conf, Path input, Path output, int topN) throws IOException {
        conf.setInt("top.n", topN);

        Job job = Job.getInstance(conf, "sentiment-topn-ranker");
        job.setJarByClass(Job2Driver.class);

        job.setMapperClass(TopNMapper.class);
        job.setCombinerClass(TopNReducer.class);
        job.setReducerClass(TopNReducer.class);
        job.setPartitionerClass(SentimentPartitioner.class);
        job.setSortComparatorClass(DescendingIntComparator.class);
        job.setNumReduceTasks(2);

        job.setMapOutputKeyClass(IntWritable.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);

        job.setInputFormatClass(TextInputFormat.class);
        job.setOutputFormatClass(TextOutputFormat.class);

        FileInputFormat.addInputPath(job, input);
        FileOutputFormat.setOutputPath(job, output);

        return job;
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 3) {
            System.err.println("Usage: Job2Driver <input> <output> <topN>");
            return 1;
        }

        int topN;
        try {
            topN = Integer.parseInt(args[2]);
        } catch (NumberFormatException ex) {
            System.err.println("Usage: Job2Driver <input> <output> <topN>");
            return 1;
        }

        Configuration conf = getConf();
        Path input = new Path(args[0]);
        Path output = new Path(args[1]);

        Job job = buildJob(conf, input, output, topN);
        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new Job2Driver(), args));
    }
}
