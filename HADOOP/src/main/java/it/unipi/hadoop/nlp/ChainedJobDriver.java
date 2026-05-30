package it.unipi.hadoop.nlp;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.util.GenericOptionsParser;

public class ChainedJobDriver {
    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        String[] otherArgs = new GenericOptionsParser(conf, args).getRemainingArgs();
        if (otherArgs.length != 4) {
            System.err.println("Usage: ChainedJobDriver <input> <job1Output> <job2Output> <topN>");
            System.exit(2);
        }

        Path input = new Path(otherArgs[0]);
        Path job1Output = new Path(otherArgs[1]);
        Path job2Output = new Path(otherArgs[2]);
        int topN = Integer.parseInt(otherArgs[3]);

        Job job1 = Job1Driver.buildJob(new Configuration(conf), input, job1Output);
        if (!job1.waitForCompletion(true)) {
            System.exit(1);
        }

        Job job2 = Job2Driver.buildJob(new Configuration(conf), job1Output, job2Output, topN);
        System.exit(job2.waitForCompletion(true) ? 0 : 1);
    }
}
