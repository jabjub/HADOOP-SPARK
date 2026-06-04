package it.unipi.hadoop.nlp;

import java.io.IOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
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
    private static final HashSet<String> STOP_WORDS = new HashSet<>(Arrays.asList(
        "a", "about", "above", "after", "again", "against", "all", "am", "an", "and",
        "any", "are", "as", "at", "be", "because", "been", "before", "being", "below",
        "between", "both", "but", "by", "can", "cannot", "could", "did", "do", "does",
        "doing", "down", "during", "each", "few", "for", "from", "further", "had",
        "has", "have", "having", "he", "her", "here", "hers", "herself", "him",
        "himself", "his", "how", "i", "if", "in", "into", "is", "it", "its", "itself",
        "just", "me", "more", "most", "my", "myself", "no", "nor", "not", "now",
        "of", "off", "on", "once", "only", "or", "other", "our", "ours", "ourselves",
        "out", "over", "own", "same", "she", "should", "so", "some", "such", "than",
        "that", "the", "their", "theirs", "them", "themselves", "then", "there",
        "these", "they", "this", "those", "through", "to", "too", "under", "until",
        "up", "very", "was", "we", "were", "what", "when", "where", "which",
        "while", "who", "whom", "why", "with", "will", "would", "you", "your",
        "yours", "yourself", "yourselves",
        "aren", "couldn", "didn", "doesn", "don", "hadn", "hasn", "haven", "isn",
        "mightn", "mustn", "needn", "shan", "shouldn", "wasn", "weren", "wouldn",
        "d", "ll", "m", "re", "s", "t", "ve"
    ));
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
        ReviewParser.ParsedReview parsed = ReviewParser.parse(value.toString(), context);
        if (parsed == null) {
            return;
        }

        String text = parsed.reviewBody.toLowerCase(Locale.ROOT);
        Matcher matcher = TOKEN.matcher(text);
        while (matcher.find()) {
            String token = matcher.group();
            if (token.isEmpty() || STOP_WORDS.contains(token)) {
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
