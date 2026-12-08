# PROJET : PAGERANK ET PERSONALIZED PAGERANK (PPR) SUR WIKIPEDIA AVEC APACHE SPARK

---

Ce projet implémente les algorithmes **PageRank (PR)** et **Personalized PageRank (PPR)** sur le graphe complet des liens internes de Wikipédia (*WikiLinkGraphs*, instantané du **1er mars 2018**) à l'aide de l'API **PySpark DataFrame** sur **Google Cloud Dataproc**.

- **Jeu de données :** `enwiki.wikilink_graph.2018-03-01.csv.gz`
- **Taille du graphe :** **13 685 337 nœuds** (pages) et **163 380 007 liens** dirigés environ entre ces pages.
- **Paramètres algorithmiques :** facteur d'amortissement $d = 0{,}85$, 20 itérations, redistribution exacte de la masse des nœuds, conservation de la masse vérifiée ($\sum \text{rank} = 1{,}00000000$)
- **Infrastructure :** clusters Dataproc homogènes composés de machines **`e2-standard-4`**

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

L'entité centrale de Wikipédia est **`United States`** (`1.41e-03`), avec un score **plus de deux fois supérieur** au deuxième du classement (`World War II`, `6.55e-04`). Le reste du Top 20 est dominé par des grandes puissances mondiales (*United Kingdom*, *Germany*, *India*, *Canada*, *China*, *Australia*, *Japan*, *Russia*) ainsi que des pages citées en masse par les modèles de Wikipédia, comme *The New York Times* pour les citations, *Race and ethnicity in the United States Census* pour les milliers de villes américaines, *Animal* pour les taxoboxes biologiques.

---

## 2. Top 20 du PPR depuis Nantes et du rapport PPR / PR

La page source (*seed*) choisie est **Nantes** (`page_id = 67453`). Pour éviter que des pages quasi isolées à très faible PageRank n'explosent artificiellement le quotient, le rapport $\text{PPR}/\text{PR}$ est calculé avec un seuil minimal $\text{PPR} \ge \frac{10}{N} = 7{,}307 \times 10^{-7}$.

Ce seuil s'explique par trois raisons :
- **Repère par rapport à la moyenne :** comme la somme des scores vaut $1$, une page moyenne dans un graphe de $N$ pages a un score de $\frac{1}{N}$. Imposer $\frac{10}{N}$ revient à ne garder que les pages visitées au moins **10 fois plus souvent que la moyenne** depuis Nantes, donc vraiment proches du point de départ.
- **Élimination du bruit :** sans ce filtre, des pages quasi isolées ou très peu liées dans Wikipédia (dont le $\text{PR}(p)$ est proche du minimum $\frac{1-d}{N}$) obtiennent un quotient $\text{PPR}/\text{PR}$ artificiellement énorme alors que leur PPR reste insignifiant.
- **Équilibre des résultats :** un seuil plus élevé risquerait d'écarter des pages locales légitimes. Avec $\frac{10}{N}$, le bruit disparaît quasiment et le Top 20 ne conserve que des entités propres à Nantes (*Île de Nantes*, *Château des Ducs de Bretagne*, *Passage Pommeraye*, *Tour Bretagne*, *Johanna Rolland*…).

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

- **Le PPR brut reste biaisé par la popularité globale :** bien qu'il recentre le classement autour de Nantes et de son contexte administratif français (*Departments of France*, *Communes of France*, *Paris*, *Loire-Atlantique*, *Loire*, *Brittany*, *Pays de la Loire*), il reste fortement pollué par la popularité globale qui dominent déjà le PageRank classique (*World War II* en 5e, *United States* en 8e, *Germany* en 11e, *United Kingdom* en 12e, *Italy* en 15e).
- **Le rapport PPR / PR normalise cette popularité globale et révèle la spécificité locale :** diviser le PPR par le PR pénalise les hubs universels (qui ont un PR très élevé) et fait ressortir les pages qui sont **beaucoup plus accessibles depuis Nantes que depuis le reste de Wikipédia**. Tous les hubs mondiaux disparaissent totalement pour laisser place à l'écosystème proprement nantais : monuments et quartiers (*Île de Nantes*, *Château des Ducs de Bretagne*, *Passage Pommeraye*, *Palais de la Bourse*, *Tour Bretagne*), vie politique et culturelle (*Johanna Rolland*, *Estuaire*, *Paul-Louis Rossi*, *École de design Nantes Atlantique*), gastronomie locale (*Fouace*) et géographie proche (*Piriac-sur-Mer*, *Cantons of Nantes*).

---

## 3. Benchmarks de performance (2, 4 et 6 nœuds)

### Pré-traitement ETL (effectué une seule fois)

La conversion du fichier brut `enwiki.wikilink_graph.2018-03-01.csv.gz` en tables Parquet partitionnées (`edges/` et `titles/`, 96 partitions) par `etl.py` a pris **1 240,10 s** (20 min 40 s) sur `cluster-2nodes`. Les trois benchmarks ci-dessous lisent ensuite directement ces mêmes fichiers Parquet.

### Temps d'exécution mesurés (`e2-standard-4`, 96 partitions, 20 itérations)

| Métrique | 2 workers | 4 workers | 6 workers |
|---|---:|---:|---:|
| **Préparation des données** *(lecture, découpage, partitionnement, cache)* | **262,99 s** | **122,46 s** | **105,87 s** |
| **PR - Initialisation** | 10,66 s | 4,38 s | 4,72 s |
| **PR - 20 itérations (total)** | 1 294,78 s | 500,36 s | 429,82 s |
| **PR - Temps moyen par itération** | **64,74 s/iter** | **25,02 s / iter** | **21,49 s / iter** |
| **PPR - Initialisation** | 9,25 s | 3,26 s | 4,10 s |
| **PPR - 20 itérations (total)** | 1 294,64 s | 488,99 s | 424,34 s |
| **PPR - Temps moyen par itération** | **64,73 s / iter** | **24,45 s / iter** | **21,22 s / iter** |
| **Temps total du job** | **2 872,32 s** *(47 min 52)* | **1 119,45 s** *(18 min 39)* | **968,85 s** *(16 min 09)* |
| **Speedup global** | 1,00x | **2,57x** *(idéal : 2,00x)* | **2,96x** *(idéal : 3,00x)* |
| **Speedup itérations PR / PPR** | 1,00× | **2,59× / 2,65×** | **3,01× / 3,05×** |


![Temps d'exécution décomposés et temps moyen par itération](images/01_temps_decomposition.png)

![Speedup réel vs idéal et efficacité parallèle](images/02_speedup_efficacite.png)

### Analyse de la scalabilité

- **Symétrie PR / PPR :** à configuration identique, le temps moyen par itération est quasi identique entre PR et PPR (`64,74 s` vs `64,73 s` sur 2 nœuds ; `21,49 s` vs `21,22 s` sur 6 nœuds), car les deux algorithmes exécutent exactement le même DAG Spark (seul le vecteur de téléportation $v$ change).
- **Accélération super-linéaire entre 2 et 4 nœuds (2,57× pour 2× de ressources) :** sur 2 workers (16 Go de heap Spark cumulée), les 163,38 M d'arêtes et les buffers de shuffle débordent de la RAM et provoquent du *disk spill* ainsi qu'une forte activité du *Garbage Collector*. À 4 workers (32 Go de heap), le graphe tient majoritairement en mémoire vive : la suppression des I/O disque explique l'efficacité de **128 %**.
- **Rendements décroissants entre 4 et 6 nœuds (1,16× pour 1,5× de ressources) :** une fois les données en mémoire, le gain marginal diminue à cause du trafic réseau du shuffle réparti sur 6 machines, de l'ordonnancement par le driver et de la partie séquentielle (loi d'Amdahl). La configuration à **4 nœuds** constitue ainsi le meilleur compromis coût/performance.

---

## 4. Plan d'exécution d'une itération, co-partitionnement et coupure de lignée

### Stratégie de co-partitionnement en DataFrame

Contrairement aux RDD, les DataFrames ne permettent pas d'attacher directement un partitionneur explicite. Pour éliminer tout shuffle sur la jointure, trois mesures sont combinées dans `pagerank.py` :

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

```

---

## 5. Bonus : l'évolution dans le temps (2008 vs 2018)

Les deux mêmes calculs (PageRank classique et PPR depuis Nantes, `seed = 67453`, $d = 0{,}85$, 20 itérations) ont été rejoués sur l'instantané du **1er mars 2008** (`enwiki.wikilink_graph.2008-03-01.csv.gz`) sur un cluster Dataproc de 4 workers `e2-standard-4`.

### Croissance du graphe et temps d'exécution en 10 ans

| Indicateur | 2008 | 2018 | Évolution |
|---|---:|---:|---:|
| **Nœuds (pages)** | 3 676 126 | 13 685 337 | **× 3,72** |
| **Liens dirigés** | 50 270 571 | 163 380 007 | **× 3,25** |
| **Préparation du graphe** | 69,64 s | 122,46 s | × 1,76 |
| **PR — Temps moyen / itération** | 11,25 s/iter | 25,02 s/iter | × 2,22 |
| **PPR — Temps moyen / itération** | 10,40 s/iter | 24,45 s/iter | × 2,35 |
| **Temps total du job** | **507,99 s** *(8 min 28)* | **1 119,45 s** *(18 min 39)* | × 2,20 |

---

### Top 20 PR : 2008 vs 2018

| Rang | Top 20 PR — 2008 | Score 2008 | Top 20 PR — 2018 | Score 2018 |
|---:|---|---:|---|---:|
| 1 | **United States** | `3.50e-03` | **United States** | `1.41e-03` |
| 2 | United Kingdom | `1.41e-03` | World War II | `6.55e-04` |
| 3 | **2007** | `1.29e-03` | United Kingdom | `6.19e-04` |
| 4 | Germany | `1.20e-03` | Germany | `5.58e-04` |
| 5 | **2006** | `1.18e-03` | The New York Times | `5.27e-04` |
| 6 | England | `1.16e-03` | Association football | `5.26e-04` |
| 7 | Race and ethnicity in the US Census | `1.10e-03` | List of sovereign states | `5.24e-04` |
| 8 | Canada | `1.07e-03` | Race and ethnicity in the US Census | `5.00e-04` |
| 9 | **2005** | `9.91e-04` | India | `4.92e-04` |
| 10 | World War II | `9.05e-04` | Canada | `4.69e-04` |
| 11 | Australia | `8.28e-04` | New York City | `4.43e-04` |
| 12 | **2004** | `8.15e-04` | Animal | `4.12e-04` |
| 13 | Japan | `8.00e-04` | Catholic Church | `4.09e-04` |
| 14 | English language | `7.72e-04` | China | `4.06e-04` |
| 15 | India | `7.69e-04` | Australia | `3.97e-04` |
| 16 | Italy | `7.22e-04` | Italy | `3.88e-04` |
| 17 | **2003** | `6.59e-04` | London | `3.85e-04` |
| 18 | London | `6.44e-04` | Japan | `3.83e-04` |
| 19 | Spain | `6.13e-04` | Russia | `3.80e-04` |
| 20 | **2001** | `6.03e-04` | England | `3.80e-04` |

![Top 10 PageRank classique — 2008](images/images_2008/03_top10_pagerank.png)

**Analyse :**
- `United States` domine toujours largement le graphe (avec un score plus de **2× supérieur** au deuxième en 2008 comme en 2018). La baisse apparente des scores absolus (`3.50e-03` → `1.41e-03`) est purement mécanique : la masse totale reste fixée à $1$ alors que le nombre de pages a été multiplié par 3,72.
- En 2008, **6 années** occupaient le Top 20 (`2007`, `2006`, `2005`, `2004`, `2003`, `2001`). En 2018, elles ont **totalement disparu**. Cela reflète un changement éditorial majeur de Wikipédia fin 2008 : l'abandon de la pratique qui consistait à mettre des liens internes systématiques sur chaque date (`[[2007]]`).
- En 2018, les places libérées par les années sont occupées par des nœuds liés à la professionnalisation des articles : sources de référence (*The New York Times* #5), sport mondial (*Association football* #6), taxoboxes biologiques (*Animal* #12) et grandes puissances non anglophones (*China* #14, *Russia* #19). *World War II* passe de la 10e à la 2e place.

---

#### Top 20 PPR brut depuis Nantes (`seed = 67453`) : 2008 vs 2018

| Rang | Top 20 PPR brut — 2008 | Score 2008 | Top 20 PPR brut — 2018 | Score 2018 |
|---:|---|---:|---|---:|
| 1 | **Nantes** | `1.70e-01` | **Nantes** | `1.52e-01` |
| 2 | Departments of France | `2.68e-03` | Departments of France | `1.91e-03` |
| 3 | Communes of France | `2.23e-03` | Communes of France | `1.69e-03` |
| 4 | United States | `2.15e-03` | Paris | `1.22e-03` |
| 5 | Germany | `1.94e-03` | World War II | `1.06e-03` |
| 6 | **2007** | `1.85e-03` | Loire-Atlantique | `1.05e-03` |
| 7 | England | `1.82e-03` | Loire | `1.04e-03` |
| 8 | Loire-Atlantique | `1.82e-03` | United States | `1.04e-03` |
| 9 | Paris | `1.77e-03` | Brittany | `8.42e-04` |
| 10 | **2006** | `1.71e-03` | Pays de la Loire | `8.36e-04` |
| 11 | Nantes Cathedral | `1.70e-03` | Germany | `8.25e-04` |
| 12 | Château des ducs de Bretagne | `1.68e-03` | United Kingdom | `8.07e-04` |
| 13 | Claude Cahun | `1.66e-03` | Communes of the Loire-Atlantique department | `7.65e-04` |
| 14 | Brittany | `1.63e-03` | Prefectures in France | `7.19e-04` |
| 15 | **2005** | `1.61e-03` | Italy | `6.89e-04` |
| 16 | French language | `1.52e-03` | Marseille | `6.81e-04` |
| 17 | Latin | `1.49e-03` | Latin | `6.65e-04` |
| 18 | London | `1.47e-03` | Nantes Metropolis | `6.44e-04` |
| 19 | **2004** | `1.47e-03` | French Revolution | `6.38e-04` |
| 20 | Pays de la Loire | `1.45e-03` | Spain | `5.99e-04` |

### PPR & PPR / PR : 2008 vs 2018

| Rang | Top 15 PPR/PR — 2008 *(seuil $10/N = 2{,}72\times 10^{-6}$)* | Ratio 2008 | Top 15 PPR/PR — 2018 *(seuil $10/N = 7{,}31\times 10^{-7}$)* | Ratio 2018 |
|---:|---|---:|---|---:|
| 1 | **Nantes** | `17 194×` | **Nantes** | `14 066×` |
| 2 | Passage Pommeraye | `9 006×` | Ile de Nantes | `8 276×` |
| 3 | Alain Barbe-Torte | `9 006×` | Château des Ducs de Bretagne | `8 276×` |
| 4 | Castle of the Dukes of Brittany | `9 006×` | Brittany (region) | `8 276×` |
| 5 | Nantes cathedral | `9 006×` | West France | `7 851×` |
| 6 | Théâtre Graslin | `8 874×` | Passage Pommeraye | `7 821×` |
| 7 | Université de Nantes | `8 769×` | Coupes de France | `7 751×` |
| 8 | Chronicle of Nantes | `8 768×` | Palais de la Bourse (Nantes) | `7 513×` |
| 9 | Notre-Dame-des-Landes | `7 986×` | Cantons of Nantes | `7 498×` |
| 10 | Machines of the Isle of Nantes | `7 791×` | Paul-Louis Rossi | `7 318×` |
| 11 | La Roche sur Yon | `6 620×` | Fouace | `7 118×` |
| 12 | Lucy Schwob *(Claude Cahun)* | `6 569×` | Île de Nantes | `6 711×` |
| 13 | Duchess of Brittany | `6 343×` | Tour Bretagne | `6 385×` |
| 14 | Jean Graton | `6 009×` | **Johanna Rolland** | `6 230×` |
| 15 | École des mines de Nantes | `5 678×` | Order of the Ladies of the Cord | `6 076×` |
| *18* | ***Jean-Marc Ayrault*** *(rang 18)* | *`5 291×`* | *Timeline of Nantes* *(rang 18)* | *`5 738×`* |

![Comparaison PPR brut vs Ratio PPR/PR — 2008](images/images_2008/04_ppr_vs_ratio.png)

**Analyse :**
- **PPR brut (même effet des années) :** en 2008, les années `2007` (#6), `2006` (#10), `2005` (#15) et `2004` (#19) polluaient aussi le PPR brut de Nantes avant de disparaître en 2018. Le noyau administratif (*Departments of France*, *Communes of France*, *Loire-Atlantique*, *Paris*, *Brittany*, *Pays de la Loire*) reste en revanche stable au fil des années.
- **Un miroir de l'actualité politique et urbaine nantaise (PPR / PR) :**
  - **Transition politique :** en 2008, le maire de Nantes **`Jean-Marc Ayrault`** (#18) figure dans le Top 20 du voisinage local ; en 2018, il a laissé place à **`Johanna Rolland`** (#14, élue en 2014).
  - **Actualité et aménagements :** en 2008 ressortent les *Machines of the Isle of Nantes* (#10, inaugurées en 2007), *Notre-Dame-des-Landes* (#9) et l'*École des mines de Nantes* (#15, devenue IMT Atlantique en 2017). En 2018, le renouvellement urbain et culturel fait apparaître l'*Île de Nantes* (#2 et #12), le *Palais de la Bourse* (#8), la *Tour Bretagne* (#13), la biennale *Estuaire* (#16) et l'*École de design Nantes Atlantique* (#19).
  - **Permanence patrimoniale :** deux emblèmes restent solidement ancrés au sommet sur toute la décennie : le **Château des Ducs de Bretagne** (#4 en 2008, #3 en 2018) et le **Passage Pommeraye** (#2 en 2008, #6 en 2018).


### CONCLUSION : Le voisinage de Nantes a-t-il changé ?
En dix ans, le centre géopolitique de Wikipédia (United States) et le noyau administratif et patrimonial de Nantes sont restés stables, mais la topologie des liens a nettement évolué avec la disparition complète des pages d'années au profit de grands pôles de référence, tandis que le voisinage local de Nantes (via le ratio PPR/PR) s'est renouvelé au rythme de son actualité politique et urbaine (passage de Jean-Marc Ayrault à Johanna Rolland, essor de l'Île de Nantes).