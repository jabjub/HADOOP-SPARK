package it.unipi.hadoop.nlp;

import java.io.IOException;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

public class SentimentTokenizerMapper extends Mapper<Object, Text, Text, IntWritable> {
    private static final IntWritable ONE = new IntWritable(1);
    private static final Pattern TOKEN = Pattern.compile("[A-Za-z0-9]+");
    private final Text outKey = new Text();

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
            outKey.set(parsed.rating + "\t" + token);
            context.write(outKey, ONE);
        }
    }
}
