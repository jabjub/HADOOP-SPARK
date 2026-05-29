package it.unipi.hadoop.nlp;

import java.io.IOException;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

public class TopNReducer extends Reducer<IntWritable, Text, Text, IntWritable> {
    private int topN;
    private int emitted;
    private final Text outKey = new Text();
    private final IntWritable outValue = new IntWritable();

    @Override
    protected void setup(Context context) {
        topN = context.getConfiguration().getInt("top.n", 20);
        emitted = 0;
    }

    @Override
    public void reduce(IntWritable key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {
        if (emitted >= topN) {
            return;
        }

        int count = key.get();
        for (Text value : values) {
            if (emitted >= topN) {
                return;
            }
            String[] parts = value.toString().split("\t", 2);
            if (parts.length < 2) {
                continue;
            }
            outKey.set(parts[0] + "\t" + parts[1]);
            outValue.set(count);
            context.write(outKey, outValue);
            emitted++;
        }
    }
}
