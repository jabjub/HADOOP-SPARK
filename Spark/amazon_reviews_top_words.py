#!/usr/bin/env python3
"""PySpark job to find the top 10 frequent meaningful words per star rating.

This script is designed to run on a Hadoop YARN cluster. It reads Amazon US
Customer Reviews data from either TSV or Parquet, cleans the review text,
removes stop words, counts word frequencies per star rating, ranks the results,
and writes the final output to HDFS as CSV.
"""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import DataFrame
from pyspark.sql.types import StringType
from pyspark.ml.feature import StopWordsRemover


REQUIRED_COLUMNS = ("star_rating", "review_body")
ALLOWED_RATINGS = (1, 2, 3, 4, 5)


def build_spark_session(app_name: str) -> SparkSession:
    """Create a SparkSession configured to run on YARN."""
    return (
        SparkSession.builder
        .appName(app_name)
        .master("yarn")
        .config("spark.submit.deployMode", "client")
        .getOrCreate()
    )


def load_reviews(spark: SparkSession, input_path: str) -> DataFrame:
    """Load the Amazon reviews dataset from TSV or Parquet."""
    reader = spark.read.option("header", True).option("inferSchema", True)

    if input_path.lower().endswith(".parquet"):
        df = reader.parquet(input_path)
    else:
        # Assume TSV for text-based input. Header and schema inference help when
        # reading common Amazon review exports.
        df = reader.option("sep", "\t").csv(input_path)

    return df


def normalize_reviews(df: DataFrame) -> DataFrame:
    """Validate and normalize the Amazon review columns used by the job."""
    missing_columns = [column for column in REQUIRED_COLUMNS if column not in df.columns]
    if missing_columns:
        raise ValueError(
            "Missing required columns in the review dataset: "
            + ", ".join(missing_columns)
        )

    return (
        df.select(
            F.col("star_rating").cast("int").alias("star_rating"),
            F.trim(F.col("review_body").cast(StringType())).alias("review_body"),
        )
        .dropna(subset=["star_rating", "review_body"])
        .filter(
            (F.col("star_rating") >= ALLOWED_RATINGS[0])
            & (F.col("star_rating") <= ALLOWED_RATINGS[-1])
        )
        .filter(F.col("review_body") != "")
    )


def prepare_review_words(df: DataFrame) -> DataFrame:
    """Clean review text, tokenize it, and remove stop words."""
    base_df = normalize_reviews(df)

    # Normalize text by lowercasing and removing punctuation/numbers.
    cleaned_df = base_df.withColumn(
        "clean_review_body",
        F.lower(
            F.regexp_replace(
                F.col("review_body").cast(StringType()),
                r"[^a-zA-Z\s]",
                " ",
            )
        ),
    )

    # Split the cleaned text into tokens and remove empty entries.
    tokenized_df = cleaned_df.withColumn("tokens", F.split(F.col("clean_review_body"), r"\s+"))

    # Remove common English stop words so the remaining words are more meaningful.
    remover = StopWordsRemover(inputCol="tokens", outputCol="filtered_tokens")
    filtered_df = remover.transform(tokenized_df)

    # Explode the token arrays so each row contains one word for counting.
    words_df = filtered_df.select(
        F.col("star_rating").cast("int").alias("star_rating"),
        F.explode("filtered_tokens").alias("word"),
    )

    return words_df.filter(F.col("word") != "")


def top_words_per_rating(words_df: DataFrame, top_n: int = 10) -> DataFrame:
    """Count words per rating, rank them, and keep only the top N per group."""
    counts_df = (
        words_df.groupBy("star_rating", "word")
        .agg(F.count("*").alias("word_count"))
    )

    ranking_window = Window.partitionBy("star_rating").orderBy(
        F.desc("word_count"),
        F.asc("word"),
    )

    ranked_df = counts_df.withColumn("rank", F.row_number().over(ranking_window))

    return ranked_df.filter(F.col("rank") <= top_n)


def write_results(df: DataFrame, output_path: str) -> None:
    """Write the final aggregated results to HDFS as CSV."""
    (
        df.orderBy("star_rating", "rank")
        .coalesce(1)
        .write.mode("overwrite")
        .option("header", True)
        .csv(output_path)
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Top 10 frequent meaningful words per star rating from Amazon reviews"
    )
    parser.add_argument(
        "--input",
        required=True,
        help="HDFS input path to TSV or Parquet reviews data",
    )
    parser.add_argument(
        "--output",
        required=True,
        help="HDFS output path for CSV results",
    )
    parser.add_argument(
        "--app-name",
        default="AmazonReviewsTopWords",
        help="Spark application name",
    )
    return parser.parse_args()


def main():
    args = parse_args()
    spark = build_spark_session(args.app_name)

    try:
        reviews_df = load_reviews(spark, args.input)
        words_df = prepare_review_words(reviews_df)
        top_words_df = top_words_per_rating(words_df, top_n=10)
        write_results(top_words_df, args.output)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
