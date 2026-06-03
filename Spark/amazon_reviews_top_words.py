#!/usr/bin/env python3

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
# Normalize tokens by removing characters not in this class (lowercased first).
# Allows letters and digits; change here to disallow digits if desired.
TOKEN_CLEAN_REGEX = r"[^a-z0-9\s]"


def build_spark_session(app_name: str, master: str = "yarn") -> SparkSession:
    """Create a SparkSession and allow selecting master (yarn or local[*]).

    When running on YARN we also set deployMode=client; for local testing the
    deploy mode is not applied.
    """
    builder = SparkSession.builder.appName(app_name).master(master)
    if master.lower() == "yarn":
        builder = builder.config("spark.submit.deployMode", "client")

    return builder.getOrCreate()


def load_reviews(spark: SparkSession, input_path: str, use_explicit_schema: bool = False) -> DataFrame:
    """Load the Amazon reviews dataset.

    If `use_explicit_schema` is True the reader will use a small explicit
    schema (faster for large CSV/TSV inputs) that only defines the
    `star_rating` and `review_body` columns and relies on header mapping.
    """
    # For Parquet we just delegate to parquet reader (schema is embedded).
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

    # Default ad-hoc mode: infer schema (slower but convenient).
    return reader.option("inferSchema", True).option("sep", "\t").csv(input_path)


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


def prepare_review_words(
    df: DataFrame,
    min_word_length: int = 1,
    allowed_ratings: Optional[List[int]] = None,
) -> DataFrame:
    """Clean review text, tokenize it, and remove stop words.

    Args:
        df: input reviews DataFrame.
        min_word_length: minimum token length to keep.
    """
    base_df = normalize_reviews(df)

    # Optionally filter to only the requested star ratings to save work.
    if allowed_ratings is not None:
        # unpack list into .isin varargs
        base_df = base_df.filter(F.col("star_rating").isin(*allowed_ratings))

    # Normalize text by lowercasing and removing punctuation/numbers.
    cleaned_df = base_df.withColumn(
        "clean_review_body",
        F.lower(
            F.regexp_replace(
                F.col("review_body").cast(StringType()),
                TOKEN_CLEAN_REGEX,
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

    return (
        words_df.filter(F.col("word") != "")
        .filter(F.length(F.col("word")) >= F.lit(min_word_length))
    )

def _parse_ratings_arg(ratings_arg: str) -> Optional[List[int]]:
    """Parse the `--ratings` CLI value.

    Accepts a comma-separated list like "1,2" or the keyword "all".
    Returns None for "all" meaning no filtering, otherwise a list of ints.
    """
    if ratings_arg is None:
        return None
    arg = ratings_arg.strip().lower()
    if arg == "all" or arg == "":
        return None

    parts = [p.strip() for p in arg.split(",") if p.strip() != ""]
    if not parts:
        return None

    try:
        values = [int(p) for p in parts]
    except ValueError:
        raise ValueError("Invalid --ratings value; must be comma-separated integers 1..5 or 'all'")

    for v in values:
        if v not in ALLOWED_RATINGS:
            raise ValueError(f"Rating {v} is out of allowed range {ALLOWED_RATINGS}")

    return values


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


def write_results(
    df: DataFrame,
    output_path: str,
    output_format: str = "csv",
    single_file: bool = False,
    partition_by_rating: bool = False,
) -> None:
    """Write the final aggregated results to HDFS.

    - `single_file=True` will coalesce output to a single part file (slower).
    - `partition_by_rating=True` will partition output by `star_rating`.
    """
    df = df.orderBy("star_rating", "rank")

    # If requested, coalesce before creating the writer so the writer is bound
    # to the (possibly) coalesced DataFrame.
    if single_file:
        df = df.coalesce(1)

    writer = df.write.mode("overwrite")

    if output_format == "parquet":
        if partition_by_rating:
            writer = writer.partitionBy("star_rating")
        writer.parquet(output_path)
    else:
        # CSV
        writer = writer.option("header", True)
        if partition_by_rating:
            writer = writer.partitionBy("star_rating")
        writer.csv(output_path)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Top 10 frequent meaningful words per star rating from Amazon reviews"
    )
    parser.add_argument(
        "--input",
        default=DEFAULT_INPUT_PATH,
        help=f"HDFS input path to TSV or Parquet reviews data (default: {DEFAULT_INPUT_PATH})",
    )
    parser.add_argument(
        "--output",
        default=DEFAULT_OUTPUT_PATH,
        help=f"HDFS output path for CSV results (default: {DEFAULT_OUTPUT_PATH})",
    )
    parser.add_argument(
        "--app-name",
        default="AmazonReviewsTopWords",
        help="Spark application name",
    )
    parser.add_argument(
        "--master",
        default="yarn",
        help="Spark master (yarn or local[*])",
    )
    parser.add_argument(
        "--top-n",
        type=int,
        default=10,
        help="Top N words per rating",
    )
    parser.add_argument(
        "--min-word-length",
        type=int,
        default=1,
        help="Minimum word length to include",
    )
    parser.add_argument(
        "--output-format",
        choices=["csv", "parquet"],
        default="csv",
        help="Output format",
    )
    parser.add_argument(
        "--single-file",
        action="store_true",
        default=False,
        help="Write results as a single output file (coalesces partitions)",
    )
    parser.add_argument(
        "--partition-by-rating",
        action="store_true",
        default=False,
        help="Partition output by `star_rating`",
    )
    parser.add_argument(
        "--use-explicit-schema",
        action="store_true",
        default=False,
        help="Use a small explicit schema for faster TSV reading (recommended for large files)",
    )
    parser.add_argument(
        "--ratings",
        type=str,
        default="all",
        help="Comma-separated star ratings to include, e.g. '1' or '1,2' or 'all' (default)",
    )
    return parser.parse_args()


def main():
    args = parse_args()
    spark = build_spark_session(args.app_name, getattr(args, "master", "yarn"))

    try:
        # Parse requested ratings (e.g. "1,2" or "all")
        try:
            ratings_list = _parse_ratings_arg(getattr(args, "ratings", "all"))
        except ValueError as err:
            print("ERROR parsing --ratings:", err)
            import sys

            sys.exit(2)

        reviews_df = load_reviews(spark, args.input, use_explicit_schema=getattr(args, "use_explicit_schema", False))
        words_df = prepare_review_words(
            reviews_df,
            min_word_length=getattr(args, "min_word_length", 1),
            allowed_ratings=ratings_list,
        )
        results_df = top_words_per_rating(words_df, top_n=getattr(args, "top_n", 10))
        write_results(
            results_df,
            args.output,
            getattr(args, "output_format", "csv"),
            single_file=getattr(args, "single_file", False),
            partition_by_rating=getattr(args, "partition_by_rating", False),
        )
    except Exception as exc:
        import sys, traceback
        print("ERROR:", exc)
        traceback.print_exc()
        sys.exit(1)
    finally:
        try:
            spark.stop()
        except Exception:
            pass


if __name__ == "__main__":
    main()
