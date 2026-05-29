package it.unipi.hadoop.nlp;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.util.GenericOptionsParser;

public class Job1Driver {
    static Job buildJob(Configuration conf, Path input, Path output) throws IOException {
        Job job = Job.getInstance(conf, "sentiment-tokenize-count");
        job.setJarByClass(Job1Driver.class);

        job.setMapperClass(SentimentTokenizerMapper.class);
        job.setCombinerClass(TokenCountCombiner.class);
        job.setReducerClass(TokenCountReducer.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);

        job.setInputFormatClass(TextInputFormat.class);
        job.setOutputFormatClass(TextOutputFormat.class);

        FileInputFormat.addInputPath(job, input);
        FileOutputFormat.setOutputPath(job, output);

        return job;
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        String[] otherArgs = new GenericOptionsParser(conf, args).getRemainingArgs();
        if (otherArgs.length != 2) {
            System.err.println("Usage: Job1Driver <input> <output>");
            System.exit(2);
        }

        Path input = new Path(otherArgs[0]);
        Path output = new Path(otherArgs[1]);

        Job job = buildJob(conf, input, output);
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
