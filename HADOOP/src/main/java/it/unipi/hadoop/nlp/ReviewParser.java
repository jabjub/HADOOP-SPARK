package it.unipi.hadoop.nlp;

import org.apache.hadoop.mapreduce.TaskInputOutputContext;

final class ReviewParser {
    static final int STAR_RATING_INDEX = 7;
    static final int REVIEW_BODY_INDEX = 13;
    private static final String COUNTER_GROUP = "Data Quality";
    private static final String MALFORMED_LINES = "Malformed Lines";

    private ReviewParser() {
    }

    static ParsedReview parse(String line) {
        return parse(line, null);
    }

    static ParsedReview parse(String line, TaskInputOutputContext<?, ?, ?, ?> context) {
        if (line == null || line.isEmpty()) {
            incrementMalformed(context);
            return null;
        }

        String[] parts = line.split("\t", -1);
        if (parts.length <= STAR_RATING_INDEX) {
            incrementMalformed(context);
            return null;
        }

        String ratingText = parts[STAR_RATING_INDEX].trim();
        if ("star_rating".equalsIgnoreCase(ratingText)) {
            incrementMalformed(context);
            return null;
        }

        int rating;
        try {
            rating = Integer.parseInt(ratingText);
        } catch (NumberFormatException ex) {
            incrementMalformed(context);
            return null;
        }

        if (rating != 1 && rating != 5) {
            incrementMalformed(context);
            return null;
        }

        String body = "";
        if (parts.length > REVIEW_BODY_INDEX) {
            body = parts[REVIEW_BODY_INDEX];
        } else if (parts.length > 0) {
            body = parts[parts.length - 1];
        }

        return new ParsedReview(rating, body);
    }

    private static void incrementMalformed(TaskInputOutputContext<?, ?, ?, ?> context) {
        if (context == null) {
            return;
        }
        context.getCounter(COUNTER_GROUP, MALFORMED_LINES).increment(1);
    }

    static final class ParsedReview {
        final int rating;
        final String reviewBody;

        ParsedReview(int rating, String reviewBody) {
            this.rating = rating;
            this.reviewBody = reviewBody == null ? "" : reviewBody;
        }
    }
}
