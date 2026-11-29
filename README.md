# SecMapReduce — mini-framework MapReduce local pour l'analyse de journaux de sécurité

Projet du module **Advanced Operating Systems (AOS)** : un mini-framework MapReduce en Python (processus
`multiprocessing`, files de communication), appliqué au comptage des **tentatives de connexion échouées par
adresse IP**, avec une interface web locale, des tests, des expériences et des livrables LaTeX.

Un seul moteur (`src/mapreduce/api.py`) sert la ligne de commande, l'interface web et les benchmarks.

## Installation

Python 3.10 ou plus récent.

```bash
python3 -m venv .venv
source .venv/bin/activate          # Windows : .venv\Scripts\activate
pip install -r requirements.txt
```

Le moteur n'utilise que la bibliothèque standard. Flask sert l'interface web, matplotlib les graphiques,
pytest les tests.

**Windows** : remplacer `python3` par `python` (ou `py`) dans toutes les commandes de ce fichier.

## Utilisation

### Ligne de commande

```bash
python3 main.py --input examples/sample_auth.log --mode parallel --workers 2
python3 main.py --input examples/sample_auth.log --mode sequential
python3 main.py --input examples/sample_records.txt --workload generic     # exemple A B A C B A
python3 main.py --input examples/synthetic_auth.log --workers 4 --json     # sortie complète en JSON
```

Résultat attendu pour `sample_auth.log` : `192.168.1.10 : 3 échecs`, `192.168.1.20 : 2 échecs`
(l'adresse `192.168.1.30`, authentification réussie, n'est pas comptée).

Options : `--timeout S` (délai maximal par tâche), `--max-retries N` (2 par défaut), `--inject-fault TÂCHE:TYPE[:FOIS]`
(panne simulée pour la démonstration : `exception`, `crash` ou `hang`). Une panne `hang` exige `--timeout`,
sinon la tâche resterait bloquée ; une panne visant une tâche inexistante est refusée.

```bash
python3 main.py --input examples/sample_auth.log --workers 2 --inject-fault 0:crash:1
python3 main.py --input examples/sample_auth.log --workers 2 --inject-fault 0:hang:1 --timeout 1
```

### Interface web locale

```bash
python3 -m webapp.app          # depuis la racine du projet, puis ouvrir http://127.0.0.1:5000
```

Choisir un fichier de `examples/`, le mode, le nombre de workers et le seuil d'alerte, puis « Lancer l'analyse ».
Le seuil est appliqué par `webapp/services/analysis_service.py`, jamais par le moteur. Les adresses qui le
dépassent sont marquées « À vérifier » : cela attire l'attention, sans affirmer qu'une adresse est malveillante.
Variable `LOG_DIR` pour changer le dossier des journaux (`examples/` par défaut), variable `ANALYSIS_TIMEOUT`
pour le délai maximal par tâche (30 s par défaut). Seuil d'alerte accepté : de 1 à 1000 échecs.

### Tests

```bash
python3 -m pytest
```

Couvrent le mapper, le reducer, Shuffle, le partitionneur, l'intégration (résultat identique pour tout nombre de
workers et égal au séquentiel), les pannes (exception, worker tué, délai dépassé, reprises épuisées, arrêt propre),
le combineur local, la validation des pannes simulées, la ligne de commande (`parse_fault`) et le service web
(seuil d'alerte, liste blanche des fichiers, traduction des erreurs).

### Expériences et graphiques

```bash
python3 experiments/run_benchmarks.py --quick      # essai rapide pour vérifier que tout fonctionne
python3 experiments/run_benchmarks.py              # campagne complète (écrit experiments/results/benchmark_results.csv)
python3 experiments/plots.py                       # figures et tableau dans report/figures/
```

`benchmark_results.csv` est livré vide : il ne contient que les en-têtes. Les figures ne sont produites qu'à partir
de **vos** mesures. Speedup `S(N) = T_séquentiel / T_parallèle(N)` et efficacité `E(N) = S(N) / N`.
Pour un protocole propre : machine au repos, mêmes données, essais répétés (médiane), noter le nombre de cœurs.
Chaque mesure est écrite dès qu'elle est faite, avec la machine (cœurs, système, processeur, version de Python,
méthode de démarrage des processus). Sous Windows (`spawn`), la création des processus coûte nettement plus cher
que sous Linux (`fork`) : pour comparer, lancer aussi la campagne sous WSL ou Linux.

### Rapport et présentation

```bash
cd report && pdflatex main && bibtex main && pdflatex main && pdflatex main
cd ../presentation && pdflatex slides && pdflatex slides
```

Les passages `[À compléter : ...]` (en rouge) sont à rédiger ou à faire valider.

## Contrat d'interface (`src/mapreduce/api.py`)

```python
run_analysis(input_path, mode="parallel", workers=1, timeout=None, max_retries=2,
             workload="security", fault_plan=None) -> dict
```

Les cinq premiers paramètres sont ceux du contrat ; `workload` (`"security"` ou `"generic"`) et `fault_plan`
(pannes simulées, mode parallèle uniquement) sont facultatifs et compatibles. Retour :

```text
{"status": "ok" | "error", "mode", "workers", "results": {ip: nb_échecs},
 "metrics": {total_time_s, map_time_s, shuffle_time_s, reduce_time_s,
             num_records, num_tasks, retries, failed_tasks},
 "errors": [{"task_id", "type", "message"}]}
```

`workers` est le nombre de processus réellement créés : il peut être inférieur au nombre demandé quand le fichier
contient moins d'enregistrements que de workers.

Types d'erreur : `invalid_argument`, `file_not_found`, `permission_error`, `decode_error`, `unreadable`,
`empty_input`, `task_error`, `worker_crash`, `timeout`, `max_retries_exceeded`, `internal_error`.

## Architecture

```text
Interface web / main.py / benchmarks  ->  api.run_analysis  ->  MASTER
                                           MASTER -> Worker 1..N (processus, 2 files chacun)
                                           résultats Map -> SHUFFLE -> REDUCE -> résultats
```

- `partitioner.py` : blocs contigus, sans perte ni doublon ; 2 tâches par worker (ordonnancement dynamique).
- `master.py` : supervision, reprises limitées, délais (comptés dès qu'un worker prêt reçoit la tâche), arrêt propre ;
  une tâche n'est validée qu'une fois.
- `worker.py` : exécute Map, additionne ses paires par clé (combineur local) puis rend compte au Master ; ne partage
  aucune structure globale.
- `shuffle.py`, `reducer.py` : regroupement par clé (crc32 stable) puis somme.
- `sequential.py` : référence de correction et de performance.
- `metrics.py`, `monitor.py`, `logging_config.py` : temps (horloge monotone), événements, journaux (date, niveau, PID).
- `workloads/security_logs.py` : extraction de l'IP des lignes `FAILED`.

Méthode de démarrage des processus : `fork` sous Linux, `spawn` ailleurs ; forçable avec
`MAPREDUCE_START_METHOD=spawn|fork|forkserver`. Niveau de journalisation : `MAPREDUCE_LOG_LEVEL=DEBUG|INFO|WARNING`.

## Limites

Exécution locale uniquement ; journaux synthétiques ; les lignes sont envoyées aux workers par sérialisation ;
Reduce s'exécute dans le Master (après le combineur, il ne reçoit que quelques valeurs par clé) ; sur de petits fichiers, la création des processus coûte plus que le gain
(le mode parallèle y est plus lent, ce que les expériences mesurent) ; le speedup est borné par le nombre de cœurs.
Le Master adaptatif (V3) n'est pas implémenté : il ne doit venir qu'après des résultats fiables.

## Rappel

Déclarer l'assistance par IA conformément aux consignes de l'enseignant. Chaque membre doit pouvoir
expliquer et modifier le code présenté.
