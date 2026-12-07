import argparse
import csv
import glob
import json
import os
import matplotlib.pyplot as plt
import numpy as np

plt.rcParams["axes.spines.top"] = False
plt.rcParams["axes.spines.right"] = False


def load_spark_csv(folder: str) -> list[dict]:
    """Lit les fichiers part-*.csv générés par Spark dans un dossier."""
    files = sorted(glob.glob(os.path.join(folder, "part-*.csv")))
    if not files:
        raise FileNotFoundError(f"Aucun fichier part-*.csv trouvé dans : {folder}")
    rows = []
    for fpath in files:
        with open(fpath, mode="r", encoding="utf-8", newline="") as f:
            rows.extend(csv.DictReader(f))
    return rows


def plot_benchmarks(bench_data: list[dict], out_dir: str):
    bench_data = sorted(bench_data, key=lambda r: r["nodes"])

    nodes = np.array([r["nodes"] for r in bench_data], dtype=float)
    vcpus = np.array([r["nodes"] * r["vcpus_per_node"] for r in bench_data], dtype=int)
    t_prep = np.array([r["prep_time"] for r in bench_data], dtype=float)
    t_init = np.array([r["pr_init"] + r["ppr_init"] for r in bench_data], dtype=float)
    t_pr = np.array([r["pr_iter_total"] for r in bench_data], dtype=float)
    t_ppr = np.array([r["ppr_iter_total"] for r in bench_data], dtype=float)
    t_tot = t_prep + t_init + t_pr + t_ppr

    iter_pr = np.array([r["pr_iter_avg"] for r in bench_data], dtype=float)
    iter_ppr = np.array([r["ppr_iter_avg"] for r in bench_data], dtype=float)

    scale = nodes / nodes[0]
    sp_tot = t_tot[0] / t_tot
    sp_prep = t_prep[0] / t_prep
    sp_pr = iter_pr[0] / iter_pr
    sp_ppr = iter_ppr[0] / iter_ppr
    eff_tot = (sp_tot / scale) * 100.0

    # --- 1. Temps total décomposé + temps moyen par itération ---
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13, 5))

    w = 0.85
    ax1.bar(nodes, t_prep, width=w, color="#4C72B0", label="Préparation graphe")
    ax1.bar(nodes, t_pr, width=w, bottom=t_prep, color="#55A868", label="PR (itérations)")
    ax1.bar(nodes, t_ppr, width=w, bottom=t_prep + t_pr, color="#DD8452", label="PPR (itérations)")
    for x, y in zip(nodes, t_tot):
        ax1.text(x, y + t_tot.max() * 0.02, f"{y:.0f} s\n({y/60:.1f} min)",
                 ha="center", va="bottom", fontweight="bold", fontsize=9)
    ax1.set_title("Temps total décomposé par phase", fontweight="bold")
    ax1.set_xlabel("Nombre de workers")
    ax1.set_ylabel("Temps (secondes)")
    ax1.set_xticks(nodes)
    ax1.set_ylim(0, t_tot.max() * 1.18)
    ax1.legend()
    ax1.grid(axis="y", linestyle="--", alpha=0.4)

    x_pos = np.arange(len(nodes))
    bw = 0.32
    b1 = ax2.bar(x_pos - bw / 2, iter_pr, width=bw, color="#55A868", label="PageRank (PR)")
    b2 = ax2.bar(x_pos + bw / 2, iter_ppr, width=bw, color="#DD8452", label="PPR")
    iter_max = max(iter_pr.max(), iter_ppr.max())
    for bars in (b1, b2):
        for bar in bars:
            h = bar.get_height()
            ax2.text(bar.get_x() + bar.get_width() / 2, h + iter_max * 0.02,
                     f"{h:.2f} s", ha="center", va="bottom", fontsize=9, fontweight="bold")
    ax2.set_title("Temps moyen par itération (PR vs PPR)", fontweight="bold")
    ax2.set_xlabel("Configuration du cluster")
    ax2.set_ylabel("Secondes / itération")
    ax2.set_xticks(x_pos)
    ax2.set_xticklabels([f"{int(n)} nœuds\n({v} vCPU)" for n, v in zip(nodes, vcpus)])
    ax2.set_ylim(0, iter_max * 1.18)
    ax2.legend()
    ax2.grid(axis="y", linestyle="--", alpha=0.4)

    plt.tight_layout()
    plt.savefig(os.path.join(out_dir, "01_temps_decomposition.png"), dpi=200)
    plt.close()

    # --- 2. Speedup réel vs idéal + Efficacité parallèle ---
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13, 5))

    ax1.plot(nodes, scale, "--", color="gray", linewidth=1.8, label="Speedup linéaire idéal")
    ax1.plot(nodes, sp_pr, "o-", color="#55A868", linewidth=2.2, markersize=7, label="Itérations PR")
    ax1.plot(nodes, sp_ppr, "s-", color="#DD8452", linewidth=2.2, markersize=7, label="Itérations PPR")
    ax1.plot(nodes, sp_prep, "^:", color="#4C72B0", linewidth=2, markersize=7, label="Préparation graphe")
    for x, y in zip(nodes, sp_pr):
        ax1.annotate(f"{y:.2f}×", (x, y), textcoords="offset points", xytext=(0, 9),
                     ha="center", fontweight="bold", color="#2E7D32")
    ax1.set_title(f"Speedup (référence = {int(nodes[0])} nœuds)", fontweight="bold")
    ax1.set_xlabel("Nombre de workers")
    ax1.set_ylabel("Facteur d'accélération")
    ax1.set_xticks(nodes)
    ax1.set_ylim(0.8, max(scale.max(), sp_pr.max(), sp_ppr.max()) * 1.18)
    ax1.legend(loc="upper left")
    ax1.grid(True, linestyle="--", alpha=0.4)

    colors_eff = ["#55A868" if e > 105 else ("#4C72B0" if e >= 95 else "#C44E52") for e in eff_tot]
    ax2.bar(nodes, eff_tot, width=0.85, color=colors_eff)
    ax2.axhline(100, linestyle="--", color="gray", linewidth=1.5, label="Efficacité idéale (100 %)")
    for x, y in zip(nodes, eff_tot):
        ax2.text(x, y + eff_tot.max() * 0.025, f"{y:.0f} %", ha="center", va="bottom", fontweight="bold", fontsize=10)
    ax2.set_title("Efficacité parallèle globale", fontweight="bold")
    ax2.set_xlabel("Nombre de workers")
    ax2.set_ylabel("Efficacité (%)")
    ax2.set_xticks(nodes)
    ax2.set_ylim(0, eff_tot.max() * 1.2)
    ax2.legend(loc="lower right")
    ax2.grid(axis="y", linestyle="--", alpha=0.4)

    plt.tight_layout()
    plt.savefig(os.path.join(out_dir, "02_speedup_efficacite.png"), dpi=200)
    plt.close()


def plot_rankings(top20_dir: str, out_dir: str, top_k: int = 10):
    pr_rows = load_spark_csv(os.path.join(top20_dir, "top20_pr"))
    ppr_rows = load_spark_csv(os.path.join(top20_dir, "top20_ppr"))
    ratio_rows = load_spark_csv(os.path.join(top20_dir, "top20_ratio"))

    # Tri défensif au cas où l'ordre des lignes diffère
    pr_rows.sort(key=lambda r: float(r["pr"]), reverse=True)
    ppr_rows.sort(key=lambda r: float(r["ppr"]), reverse=True)
    ratio_rows.sort(key=lambda r: float(r["ratio"]), reverse=True)

    # --- 3. Top K PageRank classique ---
    pr_top = pr_rows[:top_k][::-1]
    pr_titles = [r["title"] for r in pr_top]
    pr_scores = np.array([float(r["pr"]) for r in pr_top]) * 1e3

    fig, ax = plt.subplots(figsize=(9.5, 5.2))
    bar_colors = ["#4C72B0"] * (len(pr_top) - 1) + ["#C44E52"]
    ax.barh(pr_titles, pr_scores, color=bar_colors)
    for i, v in enumerate(pr_scores):
        ax.text(v + pr_scores.max() * 0.015, i, f"{v:.3f} ×10⁻³",
                va="center", fontsize=9, fontweight="bold" if i == len(pr_top) - 1 else "normal")
    ax.set_title(f"Top {top_k} PageRank classique", fontweight="bold")
    ax.set_xlabel("Score PageRank (×10⁻³)")
    ax.set_xlim(0, pr_scores.max() * 1.22)
    ax.grid(axis="x", linestyle="--", alpha=0.4)

    plt.tight_layout()
    plt.savefig(os.path.join(out_dir, "03_top10_pagerank.png"), dpi=200)
    plt.close()

    # --- 4. PPR brut vs Ratio PPR/PR (hors rang #1 = seed pour la lisibilité) ---
    global_hub_ids = {r["page_id"] for r in pr_rows}

    seed_ppr = ppr_rows[0]
    ppr_sub = ppr_rows[1:top_k + 1][::-1]
    ppr_titles = [r["title"] for r in ppr_sub]
    ppr_scores = np.array([float(r["ppr"]) for r in ppr_sub]) * 1e3
    ppr_colors = ["#C44E52" if r["page_id"] in global_hub_ids else "#4C72B0" for r in ppr_sub]

    seed_ratio = ratio_rows[0]
    ratio_sub = ratio_rows[1:top_k + 1][::-1]
    ratio_titles = [r["title"] for r in ratio_sub]
    ratio_scores = np.array([float(r["ratio"]) for r in ratio_sub])

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14.5, 5.5))

    ax1.barh(ppr_titles, ppr_scores, color=ppr_colors)
    for i, v in enumerate(ppr_scores):
        ax1.text(v + ppr_scores.max() * 0.015, i, f"{v:.2f}", va="center", fontsize=8.5)
    ax1.set_title(
        f"Top 2–{top_k + 1} PPR brut depuis {seed_ppr['title']}\n"
        f"(rouge = hubs du Top 20 PR ; #1 {seed_ppr['title']} = {float(seed_ppr['ppr'])*1e3:.1f} ×10⁻³)",
        fontweight="bold", fontsize=10,
    )
    ax1.set_xlabel("Score PPR (×10⁻³)")
    ax1.set_xlim(0, ppr_scores.max() * 1.2)
    ax1.grid(axis="x", linestyle="--", alpha=0.4)

    ax2.barh(ratio_titles, ratio_scores, color="#55A868")
    for i, v in enumerate(ratio_scores):
        ax2.text(v + ratio_scores.max() * 0.015, i, f"{v:,.0f}×", va="center", fontsize=8.5)
    ax2.set_title(
        f"Top 2–{top_k + 1} Ratio PPR / PR\n"
        f"(#1 {seed_ratio['title']} = {float(seed_ratio['ratio']):,.0f}×)",
        fontweight="bold", fontsize=10,
    )
    ax2.set_xlabel("Facteur d'enrichissement (PPR / PR)")
    ax2.set_xlim(0, ratio_scores.max() * 1.2)
    ax2.grid(axis="x", linestyle="--", alpha=0.4)

    plt.tight_layout()
    plt.savefig(os.path.join(out_dir, "04_ppr_vs_ratio.png"), dpi=200)
    plt.close()


def main():
    parser = argparse.ArgumentParser(description="Génère les graphiques depuis les sorties Spark + benchmarks.json")
    parser.add_argument("--benchmarks", required=True, help="Chemin vers benchmarks.json")
    parser.add_argument("--top20-dir", required=True, help="Dossier contenant top20_pr/, top20_ppr/, top20_ratio/")
    parser.add_argument("--out-dir", default="images", help="Dossier de sortie des PNG (défaut: images)")
    parser.add_argument("--top-k", type=int, default=10, help="Nombre de pages à afficher (défaut: 10)")
    args = parser.parse_args()

    os.makedirs(args.out_dir, exist_ok=True)

    with open(args.benchmarks, mode="r", encoding="utf-8") as f:
        bench_data = json.load(f)

    plot_benchmarks(bench_data, args.out_dir)
    plot_rankings(args.top20_dir, args.out_dir, top_k=args.top_k)
    print(f"4 graphiques générés dynamiquement dans ./{args.out_dir}/")


if __name__ == "__main__":
    main()