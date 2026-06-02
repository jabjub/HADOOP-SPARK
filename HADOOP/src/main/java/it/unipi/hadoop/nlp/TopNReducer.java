package it.unipi.hadoop.nlp;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.io.WritableComparable;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.TaskType;

public class TopNReducer extends Reducer<IntWritable, Text, WritableComparable, Writable> {
    private int topN;
    private boolean combinerMode;
    private final Map<String, Integer> emittedBySentiment = new HashMap<>();
    private final Text outText = new Text();
    private final IntWritable outCount = new IntWritable();

    @Override
    protected void setup(Context context) {
        topN = context.getConfiguration().getInt("top.n", 20);
        combinerMode = context.getTaskAttemptID().getTaskType() == TaskType.MAP;
        emittedBySentiment.clear();
    }

    @Override
    public void reduce(IntWritable key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {
        int count = key.get();
        for (Text value : values) {
            String[] parts = value.toString().split("\t", 2);
            if (parts.length < 2) {
                continue;
            }
            String sentiment = parts[0].trim();
            String word = parts[1].trim();
            if (sentiment.isEmpty() || word.isEmpty()) {
                continue;
            }

            int emittedForSentiment = emittedBySentiment.getOrDefault(sentiment, 0);
            if (emittedForSentiment >= topN) {
                if (!combinerMode) {
                    return;
                }
                continue;
            }

            if (combinerMode) {
                // Combiner emits map output types to shrink shuffle.
                outCount.set(count);
                outText.set(sentiment + "\t" + word);
                context.write(outCount, outText);
            } else {
                outText.set(sentiment + "\t" + word);
                outCount.set(count);
                context.write(outText, outCount);
            }
            emittedBySentiment.put(sentiment, emittedForSentiment + 1);
        }
    }
}
