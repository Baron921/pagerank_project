# PageRank & Personalized PageRank (PPR) sur Wikipedia avec Apache Spark

Ce projet implémente les algorithmes **PageRank (PR)** et **Personalized PageRank (PPR)** sur le graphe complet des liens internes de Wikipédia en anglais (*WikiLinkGraphs*, instantané du **1er mars 2018**) à l'aide de l'API **PySpark DataFrame** sur **Google Cloud Dataproc**.

- **Jeu de données :** `enwiki.wikilink_graph.2018-03-01.csv.gz` (converti en Parquet via `etl.py`)
- **Taille du graphe :** **13 685 337 nœuds** (pages) et **163 380 007 liens** dirigés
- **Paramètres algorithmiques :** facteur d'amortissement $d = 0{,}85$, 20 itérations, redistribution exacte de la masse des nœuds pendants (*dangling nodes*), conservation de la masse vérifiée ($\sum \text{rank} = 1{,}00000000$)
- **Infrastructure :** clusters Dataproc homogènes composés de machines **`e2-standard-4`** (4 vCPU, 16 Go RAM, disque 100 Go) pour le master et les workers, `spark.executor.memory=8g`, `spark.executor.memoryOverhead=2g`, **96 partitions**

---

## 1. Top 20 du PageRank classique : l'entité au centre de Wikipedia

| Rang | Page ID | Titre | Score PageRank |
|---:|---:|---|---:|
| 1 | 3434750 | **United States** | `1.41488329e-03` |
| 2 | 32927 | World War II | `6.55100888e-04` |
| 3 | 31717 | United Kingdom | `6.18781718e-04` |
| 4 | 11867 | Germany | `5.57521686e-04` |
| 5 | 30680 | The New York Times | `5.27306438e-04` |
| 6 | 10568 | Association football | `5.26107785e-04` |
| 7 | 68253 | List of sovereign states | `5.23866511e-04` |
| 8 | 273285 | Race and ethnicity in the United States Census | `5.00176667e-04` |
| 9 | 14533 | India | `4.91729298e-04` |
| 10 | 5042916 | Canada | `4.68660330e-04` |
| 11 | 645042 | New York City | `4.43385070e-04` |
| 12 | 11039790 | Animal | `4.12254626e-04` |
| 13 | 606848 | Catholic Church | `4.09474550e-04` |
| 14 | 5405 | China | `4.06427346e-04` |
| 15 | 4689264 | Australia | `3.97095627e-04` |
| 16 | 14532 | Italy | `3.87554410e-04` |
| 17 | 17867 | London | `3.85009541e-04` |
| 18 | 15573 | Japan | `3.82685838e-04` |
| 19 | 25391 | Russia | `3.79828210e-04` |
| 20 | 9316 | England | `3.79729248e-04` |

![Top 10 PageRank classique](images/03_top10_pagerank.png)

**Quelle est l'entité au centre de Wikipedia ?**
L'entité centrale de Wikipédia en anglais est largement **`United States`** (`1.41e-03`), avec un score **plus de deux fois supérieur** au deuxième du classement (`World War II`, `6.55e-04`). Le reste du Top 20 est dominé par les grandes puissances géopolitiques anglophones et mondiales (*United Kingdom*, *Germany*, *India*, *Canada*, *China*, *Australia*, *Japan*, *Russia*) ainsi que par des nœuds structurants liés à des modèles/infoboîtes générés en masse sur Wikipédia (*The New York Times* pour les citations, *Race and ethnicity in the United States Census* pour les milliers de villes américaines, *Animal* pour les taxoboxes biologiques).

---

## 2. Top 20 du PPR depuis Nantes et du rapport PPR / PR

La page source (*seed*) choisie est **Nantes** (`page_id = 67453`). Pour éviter que des pages quasi isolées à très faible PageRank n'explosent artificiellement le quotient, le rapport $\text{PPR}/\text{PR}$ est calculé avec un seuil minimal $\text{PPR} \ge \frac{10}{N} = 7{,}307 \times 10^{-7}$.

### Top 20 PPR brut (`seed = 67453`)

| Rang | Page ID | Titre | Score PPR |
|---:|---:|---|---:|
| 1 | 67453 | **Nantes** | `1.52199470e-01` |
| 2 | 38523 | Departments of France | `1.90914551e-03` |
| 3 | 410219 | Communes of France | `1.69093231e-03` |
| 4 | 22989 | Paris | `1.22190766e-03` |
| 5 | 32927 | World War II | `1.06060518e-03` |
| 6 | 90579 | Loire-Atlantique | `1.04682186e-03` |
| 7 | 31464821 | Loire | `1.03958078e-03` |
| 8 | 3434750 | United States | `1.03770533e-03` |
| 9 | 38748 | Brittany | `8.41761031e-04` |
| 10 | 198748 | Pays de la Loire | `8.36221117e-04` |
| 11 | 11867 | Germany | `8.25064625e-04` |
| 12 | 31717 | United Kingdom | `8.07289145e-04` |
| 13 | 196444 | Communes of the Loire-Atlantique department | `7.64815688e-04` |
| 14 | 74493 | Prefectures in France | `7.19475848e-04` |
| 15 | 14532 | Italy | `6.88699413e-04` |
| 16 | 40888948 | Marseille | `6.80794461e-04` |
| 17 | 17730 | Latin | `6.64769245e-04` |
| 18 | 1570341 | Nantes Metropolis | `6.44372305e-04` |
| 19 | 11188 | French Revolution | `6.37783094e-04` |
| 20 | 26667 | Spain | `5.99416115e-04` |

### Top 20 du rapport PPR / PR (seuil $\text{PPR} \ge 10/N$)

| Rang | Page ID | Titre | Ratio PPR/PR | PPR | PR |
|---:|---:|---|---:|---:|---:|
| 1 | 67453 | **Nantes** | `1.4066e+04` | `1.5220e-01` | `1.0820e-05` |
| 2 | 34872912 | Ile de Nantes | `8.2756e+03` | `2.2114e-04` | `2.6722e-08` |
| 3 | 15757179 | Château des Ducs de Bretagne | `8.2756e+03` | `2.2114e-04` | `2.6722e-08` |
| 4 | 2426951 | Brittany (region) | `8.2756e+03` | `2.2114e-04` | `2.6722e-08` |
| 5 | 18002187 | West France | `7.8513e+03` | `2.2115e-04` | `2.8168e-08` |
| 6 | 3126238 | Passage Pommeraye | `7.8207e+03` | `2.2347e-04` | `2.8574e-08` |
| 7 | 41532084 | Coupes de France | `7.7512e+03` | `2.2115e-04` | `2.8531e-08` |
| 8 | 27729729 | Palais de la Bourse (Nantes) | `7.5128e+03` | `2.3579e-04` | `3.1385e-08` |
| 9 | 54412906 | Cantons of Nantes | `7.4977e+03` | `2.2166e-04` | `2.9563e-08` |
| 10 | 24309540 | Paul-Louis Rossi | `7.3175e+03` | `2.2134e-04` | `3.0248e-08` |
| 11 | 42457253 | Fouace | `7.1184e+03` | `2.2121e-04` | `3.1076e-08` |
| 12 | 32688942 | Île de Nantes | `6.7109e+03` | `4.1090e-04` | `6.1229e-08` |
| 13 | 24437379 | Tour Bretagne | `6.3847e+03` | `2.2787e-04` | `3.5689e-08` |
| 14 | 47475651 | Johanna Rolland | `6.2302e+03` | `2.4023e-04` | `3.8559e-08` |
| 15 | 37841509 | Order of the Ladies of the Cord | `6.0755e+03` | `2.2253e-04` | `3.6628e-08` |
| 16 | 11586986 | Estuaire (biennale) | `6.0704e+03` | `2.2348e-04` | `3.6814e-08` |
| 17 | 3379422 | A Little Tour in France | `5.9858e+03` | `2.2130e-04` | `3.6971e-08` |
| 18 | 45138510 | Timeline of Nantes | `5.7381e+03` | `2.2143e-04` | `3.8589e-08` |
| 19 | 40827317 | École de design Nantes Atlantique | `5.2510e+03` | `2.3195e-04` | `4.4173e-08` |
| 20 | 15810211 | Piriac-sur-Mer | `5.2419e+03` | `2.2653e-04` | `4.3216e-08` |

![Comparaison PPR brut vs Ratio PPR/PR](images/04_ppr_vs_ratio.png)

### Commentaire sur les différences entre PPR et PPR / PR

- **Le PPR brut reste biaisé par la popularité globale (les « hubs ») :** bien qu'il recentre le classement autour de Nantes et de son contexte administratif français (*Departments of France*, *Communes of France*, *Paris*, *Loire-Atlantique*, *Loire*, *Brittany*, *Pays de la Loire*), il reste fortement pollué par les super-hubs mondiaux qui dominent déjà le PageRank classique (*World War II* en 5e, *United States* en 8e, *Germany* en 11e, *United Kingdom* en 12e, *Italy* en 15e). Dès qu'une marche aléatoire quitte Nantes de 2 ou 3 sauts, elle est naturellement aspirée par ces nœuds à très fort degré entrant.
- **Le rapport PPR / PR normalise cette popularité globale et révèle la spécificité locale :** diviser le PPR par le PR pénalise les hubs universels (qui ont un PR très élevé) et fait ressortir les pages qui sont **beaucoup plus accessibles depuis Nantes que depuis le reste de Wikipédia**. Tous les hubs mondiaux disparaissent totalement pour laisser place à l'écosystème proprement nantais : monuments et quartiers (*Île de Nantes*, *Château des Ducs de Bretagne*, *Passage Pommeraye*, *Palais de la Bourse*, *Tour Bretagne*), vie politique et culturelle (*Johanna Rolland*, *Estuaire*, *Paul-Louis Rossi*, *École de design Nantes Atlantique*), gastronomie locale (*Fouace*) et géographie proche (*Piriac-sur-Mer*, *Cantons of Nantes*).

---

## 3. Benchmarks de performance (2, 4 et 6 nœuds)

### Pré-traitement ETL (effectué une seule fois)

La conversion du fichier brut `enwiki.wikilink_graph.2018-03-01.csv.gz` en tables Parquet partitionnées (`edges/` et `titles/`, 96 partitions) par `etl.py` a pris **1 240,10 s** (20 min 40 s) sur `cluster-2nodes`. Les trois benchmarks ci-dessous lisent ensuite directement ces mêmes fichiers Parquet.

### Temps d'exécution mesurés (`e2-standard-4`, 96 partitions, 20 itérations)

| Métrique | 2 nœuds (8 vCPU / 32 Go) | 4 nœuds (16 vCPU / 64 Go) | 6 nœuds (24 vCPU / 96 Go) |
|---|---:|---:|---:|
| **Préparation des données** *(lecture, découpage, partitionnement, cache)* | **262,99 s** | **122,46 s** | **105,87 s** |
| **PR — Initialisation** | 10,66 s | 4,38 s | 4,72 s |
| **PR — 20 itérations (total)** | 1 294,78 s | 500,36 s | 429,82 s |
| **PR — Temps moyen par itération** | **64,74 s/iter** | **25,02 s/iter** | **21,49 s/iter** |
| **PPR — Initialisation** | 9,25 s | 3,26 s | 4,10 s |
| **PPR — 20 itérations (total)** | 1 294,64 s | 488,99 s | 424,34 s |
| **PPR — Temps moyen par itération** | **64,73 s/iter** | **24,45 s/iter** | **21,22 s/iter** |
| **Temps total du job** | **2 872,32 s** *(47 min 52)* | **1 119,45 s** *(18 min 39)* | **968,85 s** *(16 min 09)* |
| **Speedup global (réf. = 2 nœuds)** | 1,00× | **2,57×** *(idéal : 2,00×)* | **2,96×** *(idéal : 3,00×)* |
| **Speedup itérations PR / PPR** | 1,00× | **2,59× / 2,65×** | **3,01× / 3,05×** |
| **Efficacité globale** $S_p / (p / 2)$ | 100 % | **128 %** | **99 %** |

![Temps d'exécution décomposés et temps moyen par itération](images/01_temps_decomposition.png)

![Speedup réel vs idéal et efficacité parallèle](images/02_speedup_efficacite.png)

### Analyse de la scalabilité

- **Symétrie PR / PPR :** à configuration identique, le temps moyen par itération est quasi identique entre PR et PPR (`64,74 s` vs `64,73 s` sur 2 nœuds ; `21,49 s` vs `21,22 s` sur 6 nœuds), car les deux algorithmes exécutent exactement le même DAG Spark (seul le vecteur de téléportation $v$ change).
- **Accélération super-linéaire entre 2 et 4 nœuds (2,57× pour 2× de ressources) :** sur 2 workers (16 Go de heap Spark cumulée), les 163,38 M d'arêtes et les buffers de shuffle débordent de la RAM et provoquent du *disk spill* ainsi qu'une forte activité du *Garbage Collector*. À 4 workers (32 Go de heap), le graphe tient majoritairement en mémoire vive : la suppression des I/O disque explique l'efficacité de **128 %**.
- **Rendements décroissants entre 4 et 6 nœuds (1,16× pour 1,5× de ressources) :** une fois les données en mémoire, le gain marginal diminue à cause du trafic réseau du shuffle réparti sur 6 machines, de l'ordonnancement par le driver et de la partie séquentielle (loi d'Amdahl). La configuration à **4 nœuds** constitue ainsi le meilleur compromis coût/performance.

---

## 4. Plan d'exécution d'une itération, co-partitionnement et coupure de lignée

### Stratégie de co-partitionnement en DataFrame

Contrairement aux RDD (`partitionBy`), les DataFrames ne permettent pas d'attacher directement un partitionneur explicite. Pour éliminer tout shuffle sur la jointure `links ⋈ ranks` (et `base_nodes ⋈ contribs`), trois mesures sont combinées dans `pagerank.py` :

1. **Verrouillage de la configuration Spark :**
   - `spark.sql.shuffle.partitions = 96` (nombre fixe de partitions $P = 96$).
   - `spark.sql.adaptive.enabled = false` : désactivation de l'**AQE** (*Adaptive Query Execution*), qui fusionnerait sinon dynamiquement les partitions lors du shuffle et casserait l'alignement physique entre `links` et `ranks`.
   - `spark.sql.autoBroadcastJoinThreshold = -1` : force l'usage d'un `SortMergeJoin` co-partitionné.
2. **Co-partitionnement statique mis en cache :** `links` est partitionné une fois par `repartition(96, "src")` et `base_nodes` par `repartition(96, "page_id")`, puis persistés en `MEMORY_AND_DISK`.
3. **Préservation du partitionnement au fil des itérations :** à chaque itération, l'agrégation `groupBy("page_id").agg(sum("contrib"))` produit naturellement un DataFrame partitionné en `HashPartitioning(page_id, 96)`, déjà aligné avec `base_nodes` et avec `links` pour l'itération suivante.

### Coupure de la lignée

À chaque itération, le plan Catalyst s'allongerait exponentiellement sans coupure de lignée. Nous utilisons **`ranks = new_ranks.localCheckpoint(eager=True)`** (suivi d'un `old_ranks.unpersist(blocking=False)`), qui :
- tronque immédiatement le DAG logique et physique à chaque tour ;
- matérialise `ranks` localement sur les exécuteurs (sans le surcoût d'écriture sur Cloud Storage d'un `checkpoint()` distribué) ;
- **préserve le `HashPartitioning(page_id, 96)` et le tri**, évitant que Catalyst ne réintroduise un `Exchange` à l'itération suivante.

### Preuve : plan d'exécution physique (`explain("formatted")`) à l'itération 2

```text
== Physical Plan ==
- Project (53)
+- * SortMergeJoin LeftOuter (52)
   :- InMemoryTableScan (1)
   :     +- InMemoryRelation (2)
   :           +- * Project (25)
   :              +- InMemoryTableScan (3)
   :                    +- InMemoryRelation (4)
   :                          +- * Project (24)
   :                             +- * SortMergeJoin LeftOuter (23)
   :                                :- * Sort (15)
   :                                :  +- * HashAggregate (14)
   :                                :     +- Exchange (13)
   :                                :        +- * HashAggregate (12)
   :                                :           +- Union (11)
   :                                :              :- * Project (7)
   :                                :              :  +- * ColumnarToRow (6)
   :                                :              :     +- Scan parquet  (5)
   :                                :              +- * Project (10)
   :                                :                 +- * ColumnarToRow (9)
   :                                :                    +- Scan parquet  (8)
   :                                +- * Sort (22)
   :                                   +- * HashAggregate (21)
   :                                      +- Exchange (20)
   :                                         +- * HashAggregate (19)
   :                                            +- * Filter (18)
   :                                               +- * ColumnarToRow (17)
   :                                                  +- Scan parquet  (16)
   +- * Sort (51)
      +- * HashAggregate (50)
         +- Exchange (49)
            +- * HashAggregate (48)
               +- * Project (47)
                  +- * SortMergeJoin Inner (46)
                     :- * Filter (42)
                     :  +- InMemoryTableScan (26)
                     :        +- InMemoryRelation (27)
                     :              +- * Project (41)
                     :                 +- * SortMergeJoin Inner (40)
                     :                    :- * Sort (32)
                     :                    :  +- Exchange (31)
                     :                    :     +- * Filter (30)
                     :                    :        +- * ColumnarToRow (29)
                     :                    :           +- Scan parquet  (28)
                     :                    +- * Sort (39)
                     :                       +- * HashAggregate (38)
                     :                          +- Exchange (37)
                     :                             +- * HashAggregate (36)
                     :                                +- * Filter (35)
                     :                                   +- * ColumnarToRow (34)
                     :                                      +- Scan parquet  (33)
                     +- * Project (45)
                        +- * Filter (44)
                           +- * Scan ExistingRDD (43)


(1) InMemoryTableScan
Output [3]: [page_id#8, is_dangling#56, v#269]
Arguments: [page_id#8, is_dangling#56, v#269]

(2) InMemoryRelation
Arguments: [page_id#8, is_dangling#56, v#269], CachedRDDBuilder(org.apache.spark.sql.execution.columnar.DefaultCachedBatchSerializer@31dfed1f,StorageLevel(disk, memory, 1 replicas),*(1) Project [page_id#8, is_dangling#56, 7.307090793599017E-8 AS v#269]
+- InMemoryTableScan [is_dangling#56, page_id#8]
      +- InMemoryRelation [page_id#8, is_dangling#56], StorageLevel(disk, memory, 1 replicas)
            +- *(7) Project [page_id#8, isnull(out_deg#20L) AS is_dangling#56]
               +- *(7) SortMergeJoin [page_id#8], [src#47], LeftOuter
                  :- *(4) Sort [page_id#8 ASC NULLS FIRST], false, 0
                  :  +- *(4) HashAggregate(keys=[page_id#8], functions=[], output=[page_id#8])
                  :     +- Exchange hashpartitioning(page_id#8, 96), ENSURE_REQUIREMENTS, [plan_id=196]
                  :        +- *(3) HashAggregate(keys=[page_id#8], functions=[], output=[page_id#8])
                  :           +- Union
                  :              :- *(1) Project [src#0 AS page_id#8]
                  :              :  +- *(1) ColumnarToRow
                  :              :     +- FileScan parquet [src#0] Batched: true, DataFilters: [], Format: Parquet, Location: InMemoryFileIndex(1 paths)[gs://pagerank-flo-2026/parquet_2018_full/edges], PartitionFilters: [], PushedFilters: [], ReadSchema: struct<src:int>
                  :              +- *(2) Project [dst#14 AS page_id#11]
                  :                 +- *(2) ColumnarToRow
                  :                    +- FileScan parquet [dst#14] Batched: true, DataFilters: [], Format: Parquet, Location: InMemoryFileIndex(1 paths)[gs://pagerank-flo-2026/parquet_2018_full/edges], PartitionFilters: [], PushedFilters: [], ReadSchema: struct<dst:int>
                  +- *(6) Sort [src#47 ASC NULLS FIRST], false, 0
                     +- *(6) HashAggregate(keys=[src#47], functions=[count(dst#48)], output=[src#47, out_deg#20L])
                        +- Exchange hashpartitioning(src#47, 96), ENSURE_REQUIREMENTS, [plan_id=207]
                           +- *(5) HashAggregate(keys=[src#47], functions=[partial_count(dst#48)], output=[src#47, count#60L])