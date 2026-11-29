#!/usr/bin/env python3
"""Graphiques et tableau LaTeX produits uniquement à partir du CSV mesuré.

    python3 experiments/plots.py [--csv chemin] [--out report/figures]

Sorties : time_vs_workers.png, speedup.png, efficiency.png, phases.png,
summary_table.tex (médianes sur les essais répétés).
Speedup S(N) = T_séquentiel / T_parallèle(N) ; efficacité E(N) = S(N) / N.
"""
import argparse
import csv
import statistics
import sys
from collections import defaultdict
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent


def load(csv_path: Path):
    with open(csv_path, newline="") as f:
        rows = list(csv.DictReader(f))
    if not rows:
        sys.exit(f"{csv_path} ne contient aucune mesure : lancez d'abord run_benchmarks.py")
    return rows


def median_by(rows, key_fn, value):
    groups = defaultdict(list)
    for r in rows:
        groups[key_fn(r)].append(float(r[value]))
    return {k: statistics.median(v) for k, v in groups.items()}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv", type=Path, default=ROOT / "experiments/results/benchmark_results.csv")
    ap.add_argument("--out", type=Path, default=ROOT / "report/figures")
    args = ap.parse_args()
    if not args.csv.exists():
        sys.exit(f"{args.csv} introuvable : lancez d'abord run_benchmarks.py")
    rows = load(args.csv)
    args.out.mkdir(parents=True, exist_ok=True)

    t_total = median_by(rows, lambda r: (int(r["size"]), r["mode"], int(r["workers"])), "total_time_s")
    sizes = sorted({k[0] for k in t_total})
    workers = sorted({k[2] for k in t_total if k[1] == "parallel"})
    seq = {s: t_total[(s, "sequential", 1)] for s in sizes if (s, "sequential", 1) in t_total}
    speedup = {(s, w): seq[s] / t_total[(s, "parallel", w)] for s in seq for w in workers if (s, "parallel", w) in t_total}

    def finish(name, xlabel, ylabel, title):
        plt.xlabel(xlabel); plt.ylabel(ylabel); plt.title(title)
        plt.grid(alpha=.3); plt.legend(); plt.tight_layout()
        plt.savefig(args.out / name, dpi=200); plt.close()

    plt.figure(figsize=(6, 4))
    for s in sizes:
        plt.plot(workers, [t_total[(s, "parallel", w)] for w in workers if (s, "parallel", w) in t_total], "o-", label=f"{s:,} lignes".replace(",", " "))
        if s in seq:
            plt.axhline(seq[s], ls="--", lw=.8, color=plt.gca().lines[-1].get_color())
    finish("time_vs_workers.png", "Nombre de workers", "Temps total médian (s)", "Temps d'exécution (pointillés : séquentiel)")

    plt.figure(figsize=(6, 4))
    for s in sizes:
        plt.plot(workers, [speedup.get((s, w), float("nan")) for w in workers], "o-", label=f"{s:,} lignes".replace(",", " "))
    plt.plot(workers, workers, "k:", label="Idéal S(N) = N")
    finish("speedup.png", "Nombre de workers N", "Speedup S(N)", "Speedup par rapport au séquentiel")

    plt.figure(figsize=(6, 4))
    for s in sizes:
        plt.plot(workers, [speedup.get((s, w), float("nan")) / w for w in workers], "o-", label=f"{s:,} lignes".replace(",", " "))
    plt.axhline(1, ls=":", color="k", label="Idéal E(N) = 1")
    finish("efficiency.png", "Nombre de workers N", "Efficacité E(N) = S(N)/N", "Efficacité parallèle")

    big = sizes[-1]
    phases = {p: median_by([r for r in rows if int(r["size"]) == big], lambda r: (r["mode"], int(r["workers"])), f"{p}_time_s")
              for p in ("map", "shuffle", "reduce")}
    cfg = [("sequential", 1)] + [("parallel", w) for w in workers if ("parallel", w) in phases["map"]]
    labels = ["séq."] + [f"{w} w." for _, w in cfg[1:]]
    plt.figure(figsize=(6, 4)); bottom = [0.0] * len(cfg)
    for p, color in zip(("map", "shuffle", "reduce"), ("#2563eb", "#7c3aed", "#0f766e")):
        vals = [phases[p].get(c, 0.0) for c in cfg]
        plt.bar(labels, vals, bottom=bottom, label=p.capitalize(), color=color)
        bottom = [b + v for b, v in zip(bottom, vals)]
    finish("phases.png", "Configuration", "Temps médian (s)", f"Répartition par phase ({big:,} lignes)".replace(",", " "))

    with open(args.out / "summary_table.tex", "w", encoding="utf-8") as f:
        f.write("\\begin{tabular}{rrrrr}\n\\toprule\nLignes & Workers & Temps (s) & Speedup & Efficacité \\\\\n\\midrule\n")
        for s in sizes:
            if s in seq:
                f.write(f"{s} & séquentiel & {seq[s]:.4f} & -- & -- \\\\\n")
            for w in workers:
                if (s, w) in speedup:
                    f.write(f"{s} & {w} & {t_total[(s, 'parallel', w)]:.4f} & {speedup[(s, w)]:.2f} & {speedup[(s, w)] / w:.2f} \\\\\n")
            f.write("\\midrule\n")
        f.write("\\bottomrule\n\\end{tabular}\n")
    print(f"Figures et tableau écrits dans {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
