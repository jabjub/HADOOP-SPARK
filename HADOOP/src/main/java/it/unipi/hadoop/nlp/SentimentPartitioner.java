package it.unipi.hadoop.nlp;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Partitioner;

public class SentimentPartitioner extends Partitioner<IntWritable, Text> {
    @Override
    public int getPartition(IntWritable key, Text value, int numPartitions) {
        if (numPartitions <= 1) {
            return 0;
        }

        String[] parts = value.toString().split("\t", 2);
        int sentiment = 0;
        if (parts.length > 0) {
            try {
                sentiment = Integer.parseInt(parts[0].trim());
            } catch (NumberFormatException ex) {
                sentiment = 0;
            }
        }

        return sentiment == 1 ? 0 : 1 % numPartitions;
    }
}
