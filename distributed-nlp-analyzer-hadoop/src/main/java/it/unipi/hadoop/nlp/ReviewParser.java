package it.unipi.hadoop.nlp;

final class ReviewParser {
    static final int STAR_RATING_INDEX = 7;
    static final int REVIEW_BODY_INDEX = 13;

    private ReviewParser() {
    }

    static ParsedReview parse(String line) {
        if (line == null || line.isEmpty()) {
            return null;
        }

        String[] parts = line.split("\t", -1);
        if (parts.length <= STAR_RATING_INDEX) {
            return null;
        }

        String ratingText = parts[STAR_RATING_INDEX].trim();
        if ("star_rating".equalsIgnoreCase(ratingText)) {
            return null;
        }

        int rating;
        try {
            rating = Integer.parseInt(ratingText);
        } catch (NumberFormatException ex) {
            return null;
        }

        if (rating != 1 && rating != 5) {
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

    static final class ParsedReview {
        final int rating;
        final String reviewBody;

        ParsedReview(int rating, String reviewBody) {
            this.rating = rating;
            this.reviewBody = reviewBody == null ? "" : reviewBody;
        }
    }
}
