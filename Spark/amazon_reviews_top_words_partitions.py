#!/usr/bin/env python3

"""
PySpark job: Top N words per star_rating with configurable partitioning.

This variant adds a `--num-partitions` flag (default 5) and repartitions
the exploded token rows before aggregation. Use this to test parallelism
and partition behavior on your YARN cluster.
"""

from __future__ import annotations

import argparse
from typing import List, Optional

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import DataFrame
from pyspark.sql.types import StringType, StructType, StructField, IntegerType
from pyspark.ml.feature import StopWordsRemover

REQUIRED_COLUMNS = ("star_rating", "review_body")
ALLOWED_RATINGS = (1, 2, 3, 4, 5)
DEFAULT_INPUT_PATH = "/user/hadoop/amazon_reviews/amazon_reviews_us_Automotive_v1_00.tsv"
DEFAULT_OUTPUT_PATH = "/user/hadoop/amazon_reviews/top_words_out"
TOKEN_CLEAN_REGEX = r"[^a-z0-9\s]"


def build_spark_session(app_name: str, master: str = "yarn") -> SparkSession:
    builder = SparkSession.builder.appName(app_name).master(master)
    if master.lower() == "yarn":
        builder = builder.config("spark.submit.deployMode", "client")
    return builder.getOrCreate()


def load_reviews(spark: SparkSession, input_path: str, use_explicit_schema: bool = False) -> DataFrame:
    if input_path.lower().endswith(".parquet"):
        return spark.read.parquet(input_path)
    reader = spark.read.option("header", True)
    if use_explicit_schema:
        schema = StructType([
            StructField("star_rating", IntegerType(), True),
            StructField("review_body", StringType(), True),
        ])
        reader = reader.schema(schema)
        return reader.option("sep", "\t").csv(input_path)
    return reader.option("inferSchema", True).option("sep", "\t").csv(input_path)


def normalize_reviews(df: DataFrame) -> DataFrame:
    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError("Missing required columns: " + ", ".join(missing))
    return (
        df.select(
            F.col("star_rating").cast("int").alias("star_rating"),
            F.trim(F.col("review_body").cast(StringType())).alias("review_body"),
        )
        .dropna(subset=["star_rating", "review_body"])
        .filter((F.col("star_rating") >= ALLOWED_RATINGS[0]) & (F.col("star_rating") <= ALLOWED_RATINGS[-1]))
        .filter(F.col("review_body") != "")
    )


def prepare_review_words(df: DataFrame, min_word_length: int = 1, allowed_ratings: Optional[List[int]] = None) -> DataFrame:
    base = normalize_reviews(df)

    if allowed_ratings is not None:
        base = base.filter(F.col("star_rating").isin(*allowed_ratings))
    cleaned = base.withColumn("clean_review_body", F.lower(F.regexp_replace(F.col("review_body"), TOKEN_CLEAN_REGEX, " ")))
    tokenized = cleaned.withColumn("tokens", F.split(F.col("clean_review_body"), r"\s+"))
    remover = StopWordsRemover(inputCol="tokens", outputCol="filtered_tokens")
    filtered = remover.transform(tokenized)
    words = filtered.select(F.col("star_rating"), F.explode("filtered_tokens").alias("word"))
    return words.filter((F.col("word") != "") & (F.length(F.col("word")) >= F.lit(min_word_length)))


def top_words_per_rating(words_df: DataFrame, top_n: int = 10) -> DataFrame:
    counts = words_df.groupBy("star_rating", "word").agg(F.count("*").alias("word_count"))
    window = Window.partitionBy("star_rating").orderBy(F.desc("word_count"), F.asc("word"))
    ranked = counts.withColumn("rank", F.row_number().over(window))
    return ranked.filter(F.col("rank") <= top_n).select("star_rating", "word", "word_count", "rank")


def write_results(df: DataFrame, output_path: str, single_file: bool = False, partition_by_rating: bool = False, output_format: str = "csv") -> None:
    df = df.orderBy("star_rating", "rank")
    if single_file:
        df = df.coalesce(1)
    writer = df.write.mode("overwrite")
    if output_format == "parquet":
        if partition_by_rating:
            writer = writer.partitionBy("star_rating")
        writer.parquet(output_path)
    else:
        writer = writer.option("header", True)
        if partition_by_rating:
            writer = writer.partitionBy("star_rating")
        writer.csv(output_path)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Top N words per star rating with configurable partitions")
    p.add_argument("--input", default=DEFAULT_INPUT_PATH, help=f"HDFS input path (default: {DEFAULT_INPUT_PATH})")
    p.add_argument("--output", default=DEFAULT_OUTPUT_PATH, help=f"HDFS output path (default: {DEFAULT_OUTPUT_PATH})")
    p.add_argument("--ratings", type=str, default="all", help="Comma-separated star ratings to include, e.g. '1' or '1,2' or 'all' (default)")
    p.add_argument("--num-partitions", type=int, default=5, help="Number of partitions to repartition to (default 5)")
    p.add_argument("--min-word-length", type=int, default=1)
    p.add_argument("--top-n", type=int, default=10)
    p.add_argument("--single-file", action="store_true")
    p.add_argument("--partition-by-rating", action="store_true")
    p.add_argument("--use-explicit-schema", action="store_true")
    p.add_argument("--output-format", choices=["csv","parquet"], default="csv")
    p.add_argument("--app-name", default="AmazonReviewsTopWordsPartitions")
    p.add_argument("--master", default="yarn")
    return p.parse_args()


def main():
    args = parse_args()
    spark = build_spark_session(args.app_name, args.master)
    try:
        # parse ratings
        def _parse_ratings_arg(ratings_arg: str) -> Optional[List[int]]:
            if ratings_arg is None:
                return None
            arg = ratings_arg.strip().lower()
            if arg == "all" or arg == "":
                return None
            parts = [p.strip() for p in arg.split(",") if p.strip() != ""]
            if not parts:
                return None
            values = [int(p) for p in parts]
            for v in values:
                if v not in ALLOWED_RATINGS:
                    raise ValueError(f"Rating {v} is out of allowed range {ALLOWED_RATINGS}")
            return values

        try:
            ratings_list = _parse_ratings_arg(getattr(args, "ratings", "all"))
        except Exception as e:
            print("ERROR parsing --ratings:", e)
            import sys

            sys.exit(2)

        reviews = load_reviews(spark, args.input, use_explicit_schema=args.use_explicit_schema)
        words = prepare_review_words(reviews, min_word_length=args.min_word_length, allowed_ratings=ratings_list)

        # Repartition exploded tokens to control parallelism. We include
        # `star_rating` as a partition column so related ratings are colocated.
        words = words.repartition(args.num_partitions, F.col("star_rating"))

        results = top_words_per_rating(words, top_n=args.top_n)
        write_results(results, args.output, single_file=args.single_file, partition_by_rating=args.partition_by_rating, output_format=args.output_format)
    finally:
        try:
            spark.stop()
        except Exception:
            pass


if __name__ == "__main__":
    main()
