"""Interface web locale du mini-framework MapReduce (module AOS).

Ce fichier ne fait que deux choses : afficher la page et relayer la demande
d'analyse vers ``services/analysis_service.py``. Il ne contient aucune
logique MapReduce.

Lancement (depuis la racine du projet) :
    python -m webapp.app
puis ouvrir http://127.0.0.1:5000
"""
from __future__ import annotations

import logging
import os
import sys
from pathlib import Path

from flask import Flask, jsonify, render_template, request

# Racine du projet et dossier du moteur, pour que « import mapreduce » fonctionne.
BASE_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = BASE_DIR.parent
for extra in (PROJECT_ROOT, PROJECT_ROOT / "src"):
    if str(extra) not in sys.path:
        sys.path.insert(0, str(extra))

from webapp.services import analysis_service  # noqa: E402  (après le réglage de sys.path)

# Dossier des jeux de logs (examples/ dans l'arborescence du projet).
# Modifiable sans toucher au code : set LOG_DIR=chemin
LOG_DIR = Path(os.environ.get("LOG_DIR", PROJECT_ROOT / "examples"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

app = Flask(__name__)


@app.get("/")
def index():
    """Page unique du tableau de bord."""
    return render_template(
        "index.html",
        logs=analysis_service.list_logs(LOG_DIR),
        log_dir=LOG_DIR.name,
        source_type=analysis_service.source_label(),
        engine_connected=analysis_service.ENGINE_CONNECTED,
    )


@app.post("/api/analyze")
def api_analyze():
    """Reçoit les choix de l'utilisateur (JSON) et renvoie le résultat prêt à afficher."""
    payload = request.get_json(silent=True) or {}
    result = analysis_service.analyze(payload, LOG_DIR)
    return jsonify(result), (200 if result["status"] == "ok" else 422)


@app.errorhandler(500)
def server_error(_exc):
    """Dernier filet de sécurité : jamais de trace technique à l'écran."""
    return jsonify({
        "status": "error",
        "message": "Le programme a rencontré un problème inattendu.",
        "advice": "Relancez l'analyse. Si cela continue, redémarrez l'application.",
        "errors": [],
    }), 500


if __name__ == "__main__":
    # Écoute uniquement sur cet ordinateur (127.0.0.1) : personne d'autre ne peut y accéder.
    # threaded=False : une analyse à la fois, ce qui évite de créer des processus depuis plusieurs threads.
    app.run(host="127.0.0.1", port=5000, threaded=False, debug=os.environ.get("FLASK_DEBUG") == "1")
