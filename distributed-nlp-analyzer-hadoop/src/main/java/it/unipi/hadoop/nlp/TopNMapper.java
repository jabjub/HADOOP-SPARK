package it.unipi.hadoop.nlp;

import java.io.IOException;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

public class TopNMapper extends Mapper<LongWritable, Text, IntWritable, Text> {
    private final IntWritable outKey = new IntWritable();
    private final Text outValue = new Text();

    @Override
    public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
        String[] parts = value.toString().split("\t");
        if (parts.length < 3) {
            return;
        }

        String sentiment = parts[0].trim();
        String word = parts[1].trim();
        String countText = parts[2].trim();

        if (sentiment.isEmpty() || word.isEmpty()) {
            return;
        }

        int count;
        try {
            count = Integer.parseInt(countText);
        } catch (NumberFormatException ex) {
            return;
        }

        outKey.set(count);
        outValue.set(sentiment + "\t" + word);
        context.write(outKey, outValue);
    }
}
