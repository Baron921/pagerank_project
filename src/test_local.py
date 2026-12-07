import networkx as nx
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def build_spark(num_partitions: int = 4) -> SparkSession:
    return (
        SparkSession.builder
        .appName("PageRank-Local-Test")
        .master("local[*]")
        # 1. Nombre fixe de partitions pour aligner links, base_nodes et contribs
        .config("spark.sql.shuffle.partitions", str(num_partitions))
        # 2. Désactiver AQE pour qu'il ne fusionne pas les partitions (casserait le co-partitionnement)
        .config("spark.sql.adaptive.enabled", "false")
        # 3. Désactiver le BroadcastJoin pour tester le vrai co-partitionnement même sur 4 nœuds
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .getOrCreate()
    )


def run_pagerank(spark, edges_df, seed_id=None, num_iters=20, d=0.85, num_partitions=4):
    # Liste de TOUTES les pages (sources ET cibles)
    all_nodes = (
        edges_df.select(F.col("src").alias("page_id"))
        .union(edges_df.select(F.col("dst").alias("page_id")))
        .distinct()
    )
    N = all_nodes.count()

    # Degré sortant de chaque page source
    out_deg = edges_df.groupBy("src").agg(F.count("dst").alias("out_deg"))

    # Table statique des liens : partitionnée par 'src' en P partitions et mise en cache
    links = (
        edges_df.join(out_deg, on="src", how="inner")
        .repartition(num_partitions, "src")
        .persist()
    )

    # Table statique des nœuds (v(p) et indicateur de cul-de-sac) : partitionnée par 'page_id' en P partitions
    v_expr = (
        F.when(F.col("page_id") == F.lit(seed_id), F.lit(1.0)).otherwise(F.lit(0.0))
        if seed_id is not None
        else F.lit(1.0 / N)
    )
    base_nodes = (
        all_nodes.join(out_deg, all_nodes.page_id == out_deg.src, how="left")
        .select(
            F.col("page_id"),
            F.col("out_deg").isNull().alias("is_dangling"),
            v_expr.alias("v"),
        )
        .repartition(num_partitions, "page_id")
        .persist()
    )

    # Initialisation : r = v
    ranks = (
        base_nodes.select("page_id", F.col("v").alias("rank"), "is_dangling")
        .localCheckpoint(eager=True)
    )

    # Boucle des 20 itérations
    for i in range(num_iters):
        # Masse D des pages sans lien sortant
        dangling_sum = (
            ranks.filter(F.col("is_dangling"))
            .agg(F.coalesce(F.sum("rank"), F.lit(0.0)))
            .collect()[0][0]
        )

        # Jointure links (partitionné par src) + ranks (partitionné par page_id) => 0 SHUFFLE !
        # Puis groupBy(dst) => 1 SEUL SHUFFLE (Exchange) !
        contribs = (
            links.join(ranks, links.src == ranks.page_id, how="inner")
            .select(
                F.col("dst").alias("page_id"),
                (F.col("rank") / F.col("out_deg")).alias("contrib"),
            )
            .groupBy("page_id")
            .agg(F.sum("contrib").alias("sum_contrib"))
        )

        # Jointure base_nodes (partitionné par page_id) + contribs (partitionné par page_id) => 0 SHUFFLE !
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

        # On affiche le plan à l'itération 1 (après un premier localCheckpoint) pour prouver que
        # le partitionnement est bien conservé et qu'il n'y a qu'un seul Exchange
        if i == 1:
            print("\n=== PLAN D'EXÉCUTION D'UNE ITÉRATION (doit contenir 1 seul Exchange) ===")
            new_ranks.explain("formatted")

        # Coupure de la lignée
        ranks = new_ranks.localCheckpoint(eager=True)

    links.unpersist()
    base_nodes.unpersist()
    return ranks.select("page_id", "rank")


def main():
    spark = build_spark(num_partitions=4)
    spark.sparkContext.setLogLevel("ERROR")

    # Petit graphe de test à 4 pages (la page 4 est un cul-de-sac : aucun lien sortant !)
    edges = [
        (1, 2),
        (2, 1),
        (2, 3),
        (3, 1),
        (3, 4),
    ]
    edges_df = spark.createDataFrame(edges, ["src", "dst"])

    # Graphe équivalent dans NetworkX pour comparer
    G = nx.DiGraph()
    G.add_edges_from(edges)

    # --- TEST 1 : PageRank classique ---
    print("\n>>> TEST 1 : PageRank classique")
    pr_df = run_pagerank(spark, edges_df, seed_id=None, num_iters=20)
    pr_spark = {row.page_id: row.rank for row in pr_df.collect()}
    pr_nx = nx.pagerank(G, alpha=0.85, max_iter=100, tol=1e-10)

    print(f"Somme des rangs Spark : {sum(pr_spark.values()):.6f}")
    for node in sorted(pr_nx):
        print(f"  Page {node} | Spark: {pr_spark[node]:.6f} | NetworkX: {pr_nx[node]:.6f}")

    # --- TEST 2 : PageRank personnalisé (PPR) depuis la page 1 ---
    print("\n>>> TEST 2 : PageRank personnalisé depuis la page 1")
    ppr_df = run_pagerank(spark, edges_df, seed_id=1, num_iters=20)
    ppr_spark = {row.page_id: row.rank for row in ppr_df.collect()}
    ppr_nx = nx.pagerank(G, alpha=0.85, personalization={1: 1.0, 2: 0.0, 3: 0.0, 4: 0.0}, max_iter=100, tol=1e-10)

    print(f"Somme des rangs Spark : {sum(ppr_spark.values()):.6f}")
    for node in sorted(ppr_nx):
        print(f"  Page {node} | Spark: {ppr_spark[node]:.6f} | NetworkX: {ppr_nx[node]:.6f}")

    spark.stop()


if __name__ == "__main__":
    main()