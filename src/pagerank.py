import argparse
import time
from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def build_spark(num_partitions: int) -> SparkSession:
    return (
        SparkSession.builder
        .appName("Wikipedia-PageRank-PPR")
        # Nombre fixe de partitions pour le co-partitionnement
        .config("spark.sql.shuffle.partitions", str(num_partitions))
        # Désactiver AQE pour empêcher la fusion dynamique de partitions (casserait le co-partitionnement)
        .config("spark.sql.adaptive.enabled", "false")
        # Désactiver le BroadcastJoin pour garantir un SortMergeJoin co-partitionné
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .getOrCreate()
    )


def prepare_graph(edges_df, num_partitions: int):
    """Prépare et met en cache la structure statique du graphe (co-partitionnée)."""
    t0 = time.time()

    all_nodes = (
        edges_df.select(F.col("src").alias("page_id"))
        .union(edges_df.select(F.col("dst").alias("page_id")))
        .distinct()
    )

    out_deg = edges_df.groupBy("src").agg(F.count("dst").alias("out_deg"))

    # Table statique des liens : partitionnée par 'src' en P partitions
    links = (
        edges_df.join(out_deg, on="src", how="inner")
        .repartition(num_partitions, "src")
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    # Table statique des nœuds : partitionnée par 'page_id' en P partitions
    nodes_meta = (
        all_nodes.join(out_deg, all_nodes.page_id == out_deg.src, how="left")
        .select(
            F.col("page_id"),
            F.col("out_deg").isNull().alias("is_dangling"),
        )
        .repartition(num_partitions, "page_id")
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    # Forcer la matérialisation du cache avant de lancer les chronos d'itérations
    num_edges = links.count()
    num_nodes = nodes_meta.count()
    prep_time = time.time() - t0

    return links, nodes_meta, num_nodes, num_edges, prep_time


def run_pagerank(
    links,
    nodes_meta,
    num_nodes: int,
    num_partitions: int,
    seed_id=None,
    num_iters: int = 20,
    d: float = 0.85,
    show_plan: bool = False,
):
    """Exécute PR (seed_id=None) ou PPR (seed_id=int) et retourne (ranks_df, stats)."""
    t_init = time.time()

    v_expr = (
        F.when(F.col("page_id") == F.lit(seed_id), F.lit(1.0)).otherwise(F.lit(0.0))
        if seed_id is not None
        else F.lit(1.0 / num_nodes)
    )

    base_nodes = (
        nodes_meta.withColumn("v", v_expr)
        .repartition(num_partitions, "page_id")
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    base_nodes.count()  # Matérialisation

    ranks = (
        base_nodes.select("page_id", F.col("v").alias("rank"), "is_dangling")
        .localCheckpoint(eager=True)
    )
    init_time = time.time() - t_init

    iter_times = []
    for i in range(num_iters):
        t_iter = time.time()

        # Masse D des nœuds pendants (sans lien sortant)
        dangling_sum = (
            ranks.filter(F.col("is_dangling"))
            .agg(F.coalesce(F.sum("rank"), F.lit(0.0)))
            .collect()[0][0]
        )

        # Jointure links (src) + ranks (page_id) -> 0 Shuffle
        # groupBy(dst) -> 1 seul Shuffle (Exchange)
        contribs = (
            links.join(ranks, links.src == ranks.page_id, how="inner")
            .select(
                F.col("dst").alias("page_id"),
                (F.col("rank") / F.col("out_deg")).alias("contrib"),
            )
            .groupBy("page_id")
            .agg(F.sum("contrib").alias("sum_contrib"))
        )

        # Jointure base_nodes (page_id) + contribs (page_id) -> 0 Shuffle
        new_ranks = (
            base_nodes.join(contribs, on="page_id", how="left")
            .select(
                F.col("page_id"),
                (
                    (1.0 - d) * F.col("v")
                    + d * (F.coalesce(F.col("sum_contrib"), F.lit(0.0)) + F.col("v") * F.lit(dangling_sum))
                ).alias("rank"),
                F.col("is_dangling"),
            )
        )

        if show_plan and i == 1:
            print("\n=== PLAN D'EXÉCUTION D'UNE ITÉRATION (1 seul Exchange attendu) ===")
            new_ranks.explain("formatted")

        old_ranks = ranks
        ranks = new_ranks.localCheckpoint(eager=True)
        old_ranks.unpersist(blocking=False)

        elapsed = time.time() - t_iter
        iter_times.append(elapsed)
        print(f"  Itération {i + 1:02d}/{num_iters} terminée en {elapsed:.2f} s (D = {dangling_sum:.6f})")

    rank_sum = ranks.agg(F.sum("rank")).collect()[0][0]
    base_nodes.unpersist(blocking=False)

    stats = {
        "init_time": init_time,
        "iter_times": iter_times,
        "total_iter_time": sum(iter_times),
        "avg_iter_time": sum(iter_times) / len(iter_times),
        "rank_sum": rank_sum,
    }
    return ranks.select("page_id", "rank"), stats


def print_top20(df, title: str, score_cols: list):
    print(f"\n================ {title} ================")
    rows = df.limit(20).collect()
    for idx, row in enumerate(rows, start=1):
        scores_str = " | ".join(f"{c}={row[c]:.8e}" for c in score_cols)
        print(f"{idx:2d}. [{row['page_id']}] {row['title']}  ({scores_str})")


def main():
    parser = argparse.ArgumentParser(description="PySpark DataFrame PageRank & PPR on Wikipedia")
    parser.add_argument("--data", required=True, help="Dossier Parquet contenant edges/ et titles/")
    parser.add_argument("--partitions", type=int, default=64, help="Nombre de partitions (2x à 4x le nb de vCPU)")
    parser.add_argument("--iters", type=int, default=20, help="Nombre d'itérations (défaut: 20)")
    parser.add_argument("--seed-id", type=int, default=67453, help="ID de la page seed pour le PPR (Nantes = 67453)")
    parser.add_argument(
        "--ppr-threshold-mult",
        type=float,
        default=10.0,
        help="Seuil PPR = mult / N pour le calcul du rapport PPR/PR (défaut: 10.0)",
    )
    parser.add_argument("--output", default=None, help="Dossier optionnel pour sauvegarder les Top 20 en CSV")
    args = parser.parse_args()

    spark = build_spark(args.partitions)
    spark.sparkContext.setLogLevel("WARN")

    base_path = args.data.rstrip("/")
    edges_df = spark.read.parquet(f"{base_path}/edges")
    titles_df = spark.read.parquet(f"{base_path}/titles")

    print(f">>> Préparation du graphe ({base_path}, partitions={args.partitions})...")
    links, nodes_meta, N, E, prep_time = prepare_graph(edges_df, args.partitions)
    print(f"Graphe prêt : N = {N:,} pages | E = {E:,} liens | Préparation = {prep_time:.2f} s")

    # Vérifier que la page seed existe bien dans le graphe
    seed_exists = nodes_meta.filter(F.col("page_id") == args.seed_id).count() > 0
    if not seed_exists:
        print(f"ATTENTION : La page seed_id={args.seed_id} n'existe pas dans ce sous-graphe !")

    # 1. PageRank classique
    print("\n>>> Calcul du PageRank classique...")
    pr_df, pr_stats = run_pagerank(
        links, nodes_meta, N, args.partitions,
        seed_id=None, num_iters=args.iters, show_plan=True,
    )
    pr_df = pr_df.withColumnRenamed("rank", "pr").persist(StorageLevel.MEMORY_AND_DISK)

    # 2. PageRank personnalisé (PPR) depuis Nantes
    print(f"\n>>> Calcul du PageRank personnalisé (seed_id={args.seed_id})...")
    ppr_df, ppr_stats = run_pagerank(
        links, nodes_meta, N, args.partitions,
        seed_id=args.seed_id, num_iters=args.iters, show_plan=False,
    )
    ppr_df = ppr_df.withColumnRenamed("rank", "ppr").persist(StorageLevel.MEMORY_AND_DISK)

    # 3. Top 20 PR, PPR et Ratio PPR / PR
    top20_pr = (
        pr_df.orderBy(F.desc("pr"))
        .limit(20)
        .join(titles_df, on="page_id", how="left")
        .orderBy(F.desc("pr"))
    )

    top20_ppr = (
        ppr_df.orderBy(F.desc("ppr"))
        .limit(20)
        .join(titles_df, on="page_id", how="left")
        .orderBy(F.desc("ppr"))
    )

    ppr_threshold = args.ppr_threshold_mult / N
    top20_ratio = (
        ppr_df.filter(F.col("ppr") >= F.lit(ppr_threshold))
        .join(pr_df, on="page_id", how="inner")
        .withColumn("ratio", F.col("ppr") / F.col("pr"))
        .orderBy(F.desc("ratio"))
        .limit(20)
        .join(titles_df, on="page_id", how="left")
        .orderBy(F.desc("ratio"))
    )

    print_top20(top20_pr, "TOP 20 PAGERANK CLASSIQUE", ["pr"])
    print_top20(top20_ppr, f"TOP 20 PPR (seed={args.seed_id})", ["ppr"])
    print_top20(
        top20_ratio,
        f"TOP 20 RAPPORT PPR/PR (seuil PPR >= {ppr_threshold:.3e} = {args.ppr_threshold_mult}/N)",
        ["ratio", "ppr", "pr"],
    )

    # Résumé des temps pour le README
    print("\n================ RÉSUMÉ DES BENCHMARKS ================")
    print(f"Nœuds (N)              : {N:,}")
    print(f"Liens (E)              : {E:,}")
    print(f"Partitions             : {args.partitions}")
    print(f"Préparation graphe     : {prep_time:.2f} s")
    print(f"PR  - Init             : {pr_stats['init_time']:.2f} s")
    print(f"PR  - 20 itérations    : {pr_stats['total_iter_time']:.2f} s (moy: {pr_stats['avg_iter_time']:.2f} s/iter)")
    print(f"PR  - Somme des rangs  : {pr_stats['rank_sum']:.8f}")
    print(f"PPR - Init             : {ppr_stats['init_time']:.2f} s")
    print(f"PPR - 20 itérations    : {ppr_stats['total_iter_time']:.2f} s (moy: {ppr_stats['avg_iter_time']:.2f} s/iter)")
    print(f"PPR - Somme des rangs  : {ppr_stats['rank_sum']:.8f}")

    if args.output:
        out = args.output.rstrip("/")
        top20_pr.coalesce(1).write.mode("overwrite").option("header", "true").csv(f"{out}/top20_pr")
        top20_ppr.coalesce(1).write.mode("overwrite").option("header", "true").csv(f"{out}/top20_ppr")
        top20_ratio.coalesce(1).write.mode("overwrite").option("header", "true").csv(f"{out}/top20_ratio")
        print(f"\nRésultats Top 20 sauvegardés dans {out}/")

        metrics = {
            "nodes_count": N,
            "edges_count": E,
            "partitions": args.partitions,
            "prep_time": round(prep_time, 2),
            "pr_init": round(pr_stats["init_time"], 2),
            "pr_iter_total": round(pr_stats["total_iter_time"], 2),
            "pr_iter_avg": round(pr_stats["avg_iter_time"], 2),
            "ppr_init": round(ppr_stats["init_time"], 2),
            "ppr_iter_total": round(ppr_stats["total_iter_time"], 2),
            "ppr_iter_avg": round(ppr_stats["avg_iter_time"], 2),
        }
        spark.createDataFrame([metrics]).coalesce(1).write.mode("overwrite").json(f"{out}/metrics")

    links.unpersist()
    nodes_meta.unpersist()
    pr_df.unpersist()
    ppr_df.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()