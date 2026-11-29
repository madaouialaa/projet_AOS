#!/usr/bin/env python3
"""Campagne expérimentale : séquentiel contre parallèle (1, 2, 4, 8 workers).

Appelle uniquement ``run_analysis`` (aucune logique MapReduce dupliquée) et
enregistre chaque essai dans un CSV. Les journaux de test sont synthétiques et
reproductibles (graine fixe). Chaque configuration est répétée ; le champ
« correct » compare le résultat à la référence séquentielle de la même taille.

Exemples :
    python3 experiments/run_benchmarks.py                 # campagne complète
    python3 experiments/run_benchmarks.py --quick         # essai rapide (vérifier que tout marche)
    python3 experiments/run_benchmarks.py --sizes 50000 200000 --workers 1 2 4 --repeats 5
"""
import argparse
import csv
import os
import platform
import random
import sys
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))
os.environ.setdefault("MAPREDUCE_LOG_LEVEL", "WARNING")

from mapreduce.api import run_analysis  # noqa: E402
from mapreduce.master import default_start_method

RESULTS = ROOT / "experiments" / "results"
FIELDS = ["timestamp", "size", "mode", "workers", "repeat", "total_time_s", "map_time_s", "shuffle_time_s",
          "reduce_time_s", "num_records", "num_tasks", "retries", "failed_tasks", "correct",
          "cpu_count", "os", "processor", "python", "start_method"]


def machine_info() -> dict:
    return {"cpu_count": os.cpu_count() or 1, "os": platform.platform(),
            "processor": platform.processor() or platform.machine(),
            "python": platform.python_version(), "start_method": default_start_method()}


def make_dataset(size: int, directory: Path) -> Path:
    """Journal synthétique reproductible : 70 % d'échecs, 200 adresses, quelques « grosses » sources."""
    path = directory / f"auth_{size}.log"
    if path.exists():
        return path
    rng = random.Random(42)
    ips = [f"10.1.{i // 250}.{i % 250 + 1}" for i in range(200)]
    weights = [30 if i < 5 else 1 for i in range(200)]
    directory.mkdir(parents=True, exist_ok=True)
    with open(path, "w") as out:
        for ip in rng.choices(ips, weights, k=size):
            out.write(("FAILED " if rng.random() < 0.7 else "SUCCESS ") + ip + "\n")
    return path


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--sizes", type=int, nargs="+", default=[20_000, 100_000, 400_000], help="nombres de lignes")
    ap.add_argument("--workers", type=int, nargs="+", default=None,
                    help="nombres de workers (défaut : 1, 2, 4, 8 limités aux cœurs disponibles)")
    ap.add_argument("--repeats", type=int, default=3, help="répétitions par configuration")
    ap.add_argument("--out", type=Path, default=RESULTS / "benchmark_results.csv")
    ap.add_argument("--quick", action="store_true", help="petite campagne pour vérifier le fonctionnement")
    args = ap.parse_args()

    cores = os.cpu_count() or 1
    if args.quick:
        args.sizes, args.repeats = [2_000, 20_000], 2
    workers_list = args.workers or [w for w in (1, 2, 4, 8) if w <= cores] or [1]
    machine = machine_info()
    print(f"Cœurs disponibles : {cores} | tailles : {args.sizes} | workers : {workers_list} | répétitions : {args.repeats}")
    print(f"Machine : {machine['os']} | {machine['processor']} | Python {machine['python']} | "
          f"démarrage des processus : {machine['start_method']}")

    args.out.parent.mkdir(parents=True, exist_ok=True)
    rows = []
    with open(args.out, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS)
        writer.writeheader()
        f.flush()
        for size in args.sizes:
            data = make_dataset(size, RESULTS / "datasets")
            reference = None
            for repeat in range(1, args.repeats + 1):
                configs = [("sequential", 1)] + [("parallel", w) for w in workers_list]
                for mode, w in configs:
                    res = run_analysis(str(data), mode, w)
                    if res["status"] != "ok":
                        print("ERREUR :", res["errors"])
                        print(f"{len(rows)} mesures déjà enregistrées dans {args.out}")
                        return 1
                    if reference is None:
                        reference = res["results"]  # première exécution séquentielle = référence de correction
                    m = res["metrics"]
                    row = {"timestamp": datetime.now().isoformat(timespec="seconds"), "size": size, "mode": mode,
                           "workers": w, "repeat": repeat, "correct": res["results"] == reference,
                           **{k: m[k] for k in FIELDS if k in m}, **machine}
                    rows.append(row)
                    writer.writerow(row)
                    f.flush()
                    print(f"taille={size:>7} essai={repeat} {mode:<10} workers={w} total={m['total_time_s']:.4f}s "
                          f"correct={row['correct']}")

    print(f"\n{len(rows)} mesures enregistrées dans {args.out}")
    if not all(r["correct"] for r in rows):
        print("ATTENTION : au moins un résultat parallèle diffère de la référence !"); return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
