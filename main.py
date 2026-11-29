#!/usr/bin/env python3
"""Point d'entrée en ligne de commande du mini-framework MapReduce.

Exemples :
    python3 main.py --input examples/sample_auth.log --mode parallel --workers 2
    python3 main.py --input examples/sample_records.txt --workload generic
    python3 main.py --input examples/sample_auth.log --workers 2 --inject-fault 0:crash:1
"""
import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))

from mapreduce.api import run_analysis  # noqa: E402


def parse_fault(text: str):
    """« TÂCHE:TYPE[:FOIS] », par exemple 0:crash:1 (type : exception, crash ou hang)."""
    parts = text.split(":")
    if len(parts) not in (2, 3):
        raise argparse.ArgumentTypeError("format attendu : TÂCHE:TYPE[:FOIS], ex. 0:crash:1")
    try:
        return int(parts[0]), (parts[1], int(parts[2]) if len(parts) == 3 else 1)
    except ValueError:
        raise argparse.ArgumentTypeError("TÂCHE et FOIS doivent être des entiers") from None


def main() -> int:
    ap = argparse.ArgumentParser(description="Mini-framework MapReduce local (analyse de journaux de sécurité)")
    ap.add_argument("--input", required=True, help="fichier de journaux ou de données")
    ap.add_argument("--mode", choices=["sequential", "parallel"], default="parallel")
    ap.add_argument("--workers", type=int, default=2, help="nombre de workers (ignoré en séquentiel)")
    ap.add_argument("--timeout", type=float, default=None, help="délai maximal par tâche, en secondes")
    ap.add_argument("--max-retries", type=int, default=2, help="reprises maximales par tâche")
    ap.add_argument("--workload", choices=["security", "generic"], default="security")
    ap.add_argument("--inject-fault", type=parse_fault, action="append", default=[],
                    help="simule une panne : TÂCHE:TYPE[:FOIS] (démonstration)")
    ap.add_argument("--json", action="store_true", help="affiche le dictionnaire complet en JSON")
    args = ap.parse_args()

    try:
        res = run_analysis(args.input, args.mode, args.workers, args.timeout, args.max_retries,
                           args.workload, dict(args.inject_fault) or None)
    except KeyboardInterrupt:
        print("\nInterrompu : les workers ont été arrêtés proprement.", file=sys.stderr)
        return 130

    if args.json:
        print(json.dumps(res, indent=2, ensure_ascii=False))
        return 0 if res["status"] == "ok" else 1

    m = res["metrics"]
    print(f"Statut : {res['status']}   Mode : {res['mode']}   Workers : {res['workers']}")
    for err in res["errors"]:
        print(f"  - [{err['type']}] {err['message']}")
    if res["status"] == "ok":
        unit = "échecs" if args.workload == "security" else "occurrences"
        for key, count in res["results"].items():
            print(f"{key} : {count} {unit}")
    print(f"Enregistrements : {m['num_records']}   Tâches : {m['num_tasks']}   "
          f"Reprises : {m['retries']}   Tâches échouées : {m['failed_tasks']}")
    print(f"Temps total : {m['total_time_s']:.4f} s  (map {m['map_time_s']:.4f}, "
          f"shuffle {m['shuffle_time_s']:.4f}, reduce {m['reduce_time_s']:.4f})")
    return 0 if res["status"] == "ok" else 1


if __name__ == "__main__":
    sys.exit(main())
