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

public class Job1Driver extends Configured implements Tool {
    private static final int DEFAULT_REDUCERS = 10;

    static Job buildJob(Configuration conf, Path input, Path output) throws IOException {
        Job job = Job.getInstance(conf, "sentiment-tokenize-count");
        job.setJarByClass(Job1Driver.class);

        job.setMapperClass(SentimentTokenizerMapper.class);
        job.setCombinerClass(TokenCountCombiner.class);
        job.setReducerClass(TokenCountReducer.class);
        job.setNumReduceTasks(conf.getInt("job1.reducers", DEFAULT_REDUCERS));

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
        if (args.length != 2) {
            System.err.println("Usage: Job1Driver <input> <output>");
            return 1;
        }

        Configuration conf = getConf();
        Path input = new Path(args[0]);
        Path output = new Path(args[1]);

        Job job = buildJob(conf, input, output);
        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new Job1Driver(), args));
    }
}
