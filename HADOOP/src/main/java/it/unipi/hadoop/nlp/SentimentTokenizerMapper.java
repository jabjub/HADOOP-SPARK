package it.unipi.hadoop.nlp;

import java.io.IOException;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

public class SentimentTokenizerMapper extends Mapper<Object, Text, Text, IntWritable> {
    private static final String FLUSH_THRESHOLD_KEY = "inmapper.flush.threshold";
    private static final int DEFAULT_FLUSH_THRESHOLD = 10000;
    private static final Pattern TOKEN = Pattern.compile("[A-Za-z0-9]+");
    private final Text outKey = new Text();
    private final IntWritable outValue = new IntWritable();
    private final Map<String, Integer> localCounts = new HashMap<>();
    private int flushThreshold;

    @Override
    protected void setup(Context context) {
        flushThreshold = context.getConfiguration().getInt(FLUSH_THRESHOLD_KEY, DEFAULT_FLUSH_THRESHOLD);
        if (flushThreshold <= 0) {
            flushThreshold = DEFAULT_FLUSH_THRESHOLD;
        }
    }

    @Override
    public void map(Object key, Text value, Context context) throws IOException, InterruptedException {
        ReviewParser.ParsedReview parsed = ReviewParser.parse(value.toString());
        if (parsed == null) {
            return;
        }

        String text = parsed.reviewBody.toLowerCase(Locale.ROOT);
        Matcher matcher = TOKEN.matcher(text);
        while (matcher.find()) {
            String token = matcher.group();
            if (token.isEmpty()) {
                continue;
            }
            String compositeKey = parsed.rating + "\t" + token;
            Integer current = localCounts.get(compositeKey);
            if (current == null) {
                localCounts.put(compositeKey, 1);
            } else {
                localCounts.put(compositeKey, current + 1);
            }

            if (localCounts.size() >= flushThreshold) {
                flush(context);
            }
        }
    }

    @Override
    protected void cleanup(Context context) throws IOException, InterruptedException {
        flush(context);
    }

    private void flush(Context context) throws IOException, InterruptedException {
        if (localCounts.isEmpty()) {
            return;
        }

        for (Map.Entry<String, Integer> entry : localCounts.entrySet()) {
            outKey.set(entry.getKey());
            outValue.set(entry.getValue());
            context.write(outKey, outValue);
        }
        localCounts.clear();
    }
}
