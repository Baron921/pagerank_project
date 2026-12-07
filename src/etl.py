import argparse
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, StringType


def main():
    parser = argparse.ArgumentParser(description="Convert WikiLinkGraphs TSV.gz to Parquet")
    parser.add_argument("--input", required=True, help="Chemin du fichier .csv.gz (local ou gs://)")
    parser.add_argument("--output", required=True, help="Dossier de sortie Parquet (local ou gs://)")
    parser.add_argument("--sample", type=float, default=1.0, help="Fraction à garder (ex: 0.1 pour 10%%)")
    parser.add_argument("--partitions", type=int, default=64, help="Nombre de fichiers Parquet en sortie")
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("WikiLinkGraphs-ETL")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    t0 = time.time()

    schema = StructType([
        StructField("page_id_from", IntegerType(), True),
        StructField("page_title_from", StringType(), True),
        StructField("page_id_to", IntegerType(), True),
        StructField("page_title_to", StringType(), True),
    ])

    raw = (
        spark.read
        .option("sep", "\t")
        .option("header", "true")
        .schema(schema)
        .csv(args.input)
        .dropna(subset=["page_id_from", "page_id_to"])
    )

    if args.sample < 1.0:
        raw = raw.sample(withReplacement=False, fraction=args.sample, seed=42)

    # 1. Table légère des arêtes (uniquement des entiers 32 bits, lu en streaming sans cache RAM)
    edges = (
        raw.select(
            F.col("page_id_from").alias("src"),
            F.col("page_id_to").alias("dst"),
        )
        .repartition(args.partitions)
    )
    edges.write.mode("overwrite").parquet(f"{args.output.rstrip('/')}/edges")

    # 2. Dictionnaire des titres (sources + cibles, dédupliqué par page_id)
    titles_from = raw.select(
        F.col("page_id_from").alias("page_id"),
        F.col("page_title_from").alias("title"),
    )
    titles_to = raw.select(
        F.col("page_id_to").alias("page_id"),
        F.col("page_title_to").alias("title"),
    )
    titles = (
        titles_from.union(titles_to)
        .dropDuplicates(["page_id"])
    )
    titles.write.mode("overwrite").parquet(f"{args.output.rstrip('/')}/titles")

    elapsed = time.time() - t0
    print(f"ETL terminé en {elapsed:.2f} s -> {args.output}")
    spark.stop()


if __name__ == "__main__":
    main()
