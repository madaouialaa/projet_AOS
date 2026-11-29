/* Interactions du tableau de bord.
   Aucune logique MapReduce ici : les choix sont envoyés à /api/analyze et
   le résultat renvoyé par le serveur est affiché. Tout texte passe par
   textContent (aucune injection HTML possible depuis les logs). */
document.addEventListener("DOMContentLoaded", () => {
    const $ = (id) => document.getElementById(id);
    const el = (tag, cls, text) => {
        const n = document.createElement(tag);
        if (cls) n.className = cls;
        if (text !== undefined) n.textContent = text;
        return n;
    };

    const workers = $("workers");
    const runBtn = $("run-btn");
    const onlyAlerts = $("only-alerts");
    const ipSearch = $("ip-search");

    const LEVEL_RANK = { check: 3, watch: 2, ok: 1 };
    let current = null;
    let sortKey = "count";
    let sortDir = "desc";
    let history = [];

    /* ---------- Formats ---------- */
    const nf = (n, d = 0) => n.toLocaleString("fr-FR", { minimumFractionDigits: d, maximumFractionDigits: d });
    const plural = (n, one, many) => `${nf(n)} ${n < 2 ? one : many}`;
    const seconds = (s) => `${nf(s || 0, 3)} s`;
    const selectedMode = () => document.querySelector('input[name="mode"]:checked').value;

    function setStatus(state, text) {
        $("engine-status").dataset.state = state;
        if (text) $("engine-status-text").textContent = text;
    }

    function showError(message, advice) {
        $("error-message").textContent = message;
        $("error-advice").textContent = advice || "";
        const b = $("error-banner");
        b.classList.remove("hidden");
        b.focus();
        $("empty-state").classList.add("hidden");
        $("results-section").classList.add("hidden");
    }

    /* ---------- Paramètres ---------- */
    workers.addEventListener("input", () => { $("workers-val").textContent = workers.value; });
    document.querySelectorAll('input[name="mode"]').forEach((r) => r.addEventListener("change", () => {
        const seq = selectedMode() === "sequential";
        workers.disabled = seq;
        $("workers-field").classList.toggle("disabled", seq);
    }));

    /* ---------- Lancement ---------- */
    $("analysis-form").addEventListener("submit", async (e) => {
        e.preventDefault();
        const threshold = parseInt($("threshold").value, 10);
        if (!Number.isInteger(threshold) || threshold < 1 || threshold > 1000) {
            showError("Seuil d'alerte invalide.", "Saisissez un entier entre 1 et 1000.");
            return;
        }
        runBtn.disabled = true;
        runBtn.textContent = "Analyse en cours…";
        setStatus("running", "Analyse en cours…");
        $("error-banner").classList.add("hidden");

        const payload = { filename: $("filename").value, mode: selectedMode(), workers: parseInt(workers.value, 10), threshold };
        try {
            const res = await fetch("/api/analyze", {
                method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(payload),
            });
            const data = await res.json();
            if (data.status !== "ok") {
                setStatus("error", data.source_type);
                showError(data.message || "L'analyse n'a pas abouti.", data.advice);
                return;
            }
            current = data;
            setStatus("ok", data.source_type);
            history.unshift({ filename: payload.filename, mode: data.mode, workers: data.workers, time: data.metrics.total_time_s || 0 });
            history = history.slice(0, 8);
            render(data);
        } catch (_) {
            setStatus("error", "Serveur injoignable");
            showError("Serveur injoignable.", "Vérifiez que l'application Flask est démarrée, puis rechargez la page.");
        } finally {
            runBtn.disabled = false;
            runBtn.textContent = "Lancer l'analyse";
        }
    });

    /* ---------- Rendu ---------- */
    function render(data) {
        const m = data.metrics || {};
        const s = data.summary;
        $("empty-state").classList.add("hidden");
        $("results-section").classList.remove("hidden");
        $("side-nav").classList.remove("hidden");

        $("kpi-failed").textContent = nf(s.total_failed);
        $("kpi-failed-sub").textContent = plural(s.alert_count, "adresse à vérifier", "adresses à vérifier");
        $("kpi-ips").textContent = nf(s.unique_ips);
        $("kpi-ips-sub").textContent = `Seuil : ${plural(data.threshold, "échec", "échecs")}`;
        $("kpi-time").textContent = seconds(m.total_time_s);
        $("kpi-time-sub").textContent = plural(m.num_records || 0, "enregistrement", "enregistrements");
        $("kpi-workers").textContent = data.workers;
        $("kpi-mode").textContent = data.mode === "sequential" ? "Séquentiel" : "Parallèle";

        const parts = { map: m.map_time_s || 0, shuffle: m.shuffle_time_s || 0, reduce: m.reduce_time_s || 0 };
        const total = parts.map + parts.shuffle + parts.reduce || 1;
        for (const [k, t] of Object.entries(parts)) {
            $(`bar-${k}`).style.width = `${(t / total) * 100}%`;
            $(`time-${k}`).textContent = `${seconds(t)}  (${nf((t / total) * 100, 1)} %)`;
        }
        $("stat-tasks").textContent = nf(m.num_tasks || 0);
        $("stat-retries").textContent = nf(m.retries || 0);
        $("stat-failed").textContent = nf(m.failed_tasks || 0);

        renderChart(data);
        renderHistory();
        renderTable();
        $("journal-list").replaceChildren(...(data.events || []).map((ev) => {
            const li = el("li");
            li.append(el("span", `tag ${ev.level}`, { info: "Info", warn: "Attention", error: "Erreur", done: "Terminé" }[ev.level] || "Info"), el("span", null, ev.text));
            return li;
        }));
    }

    function renderChart(data) {
        const body = $("chart-body");
        body.replaceChildren();
        let legend = $("chart-legend");
        if (!legend) { legend = el("p", "chart-legend"); legend.id = "chart-legend"; body.after(legend); }
        const rows = data.records.slice(0, 10);
        if (!rows.length) {
            body.appendChild(el("p", "table-empty", "Aucun échec d'authentification dans ce fichier."));
            legend.textContent = "";
            return;
        }
        const scale = Math.max(rows[0].count, data.threshold);
        rows.forEach((r) => {
            const row = el("div", "bar-row");
            row.setAttribute("role", "listitem");
            row.setAttribute("aria-label", `${r.ip} : ${plural(r.count, "échec", "échecs")}. ${r.message}`);
            const track = el("div", "bar-track");
            const fill = el("div", `bar-fill ${r.level}`);
            fill.style.width = `${(r.count / scale) * 100}%`;
            const line = el("span", "threshold-line");
            line.style.left = `${(data.threshold / scale) * 100}%`;
            track.append(fill, line);
            row.append(el("span", "bar-ip", r.ip), track, el("span", "bar-value", String(r.count)));
            body.appendChild(row);
        });
        legend.textContent = `Trait pointillé : seuil d'alerte (${plural(data.threshold, "échec", "échecs")}).` +
            (data.records.length > rows.length ? ` ${rows.length} adresses les plus actives sur ${data.records.length}.` : "");
    }

    /* Speedup S(N) = T_séquentiel / T_parallèle(N) ; efficacité E(N) = S(N) / N.
       Référence : l'exécution séquentielle la plus récente sur le même fichier. */
    function renderHistory() {
        const tbody = $("history-tbody");
        tbody.replaceChildren();
        history.forEach((h) => {
            const ref = history.find((x) => x.filename === h.filename && x.mode === "sequential");
            const parallel = h.mode !== "sequential";
            let sp = "—", ef = "—";
            if (!parallel) { sp = "Référence"; }
            else if (ref && h.time > 0) {
                const s = ref.time / h.time;
                sp = nf(s, 2);
                ef = nf(s / h.workers, 2);
            }
            const tr = el("tr");
            tr.append(el("td", "muted", h.filename), el("td", null, parallel ? "Parallèle" : "Séquentiel"),
                el("td", "num", String(h.workers)), el("td", "num", seconds(h.time)),
                el("td", "num", sp), el("td", "num", ef));
            tbody.appendChild(tr);
        });
    }
    $("history-clear").addEventListener("click", () => { history = current ? [history[0]] : []; renderHistory(); });

    /* ---------- Tableau des adresses ---------- */
    const ipNum = (ip) => String(ip).split(".").reduce((a, p) => a * 256 + (parseInt(p, 10) || 0), 0);
    const isV4 = (ip) => /^\d{1,3}(\.\d{1,3}){3}$/.test(String(ip));
    const expandV6 = (ip) => {
        const s = String(ip).toLowerCase();
        const [head, tail] = s.includes("::") ? s.split("::") : [s, null];
        const h = head ? head.split(":") : [];
        const t = tail ? tail.split(":") : [];
        const fill = tail === null ? [] : Array(Math.max(0, 8 - h.length - t.length)).fill("0");
        return [...h, ...fill, ...t].map((g) => g.padStart(4, "0")).join(":");
    };
    const ipCompare = (a, b) => {
        const va = isV4(a), vb = isV4(b);
        if (va && vb) return ipNum(a) - ipNum(b);
        if (va !== vb) return va ? -1 : 1;
        const ea = expandV6(a), eb = expandV6(b);
        return ea < eb ? -1 : ea > eb ? 1 : 0;
    };

    function visibleRecords() {
        if (!current) return [];
        const q = ipSearch.value.trim();
        const dir = sortDir === "asc" ? 1 : -1;
        return current.records
            .filter((r) => (!onlyAlerts.checked || r.is_alert) && (!q || r.ip.includes(q)))
            .sort((a, b) => {
                const d = sortKey === "ip" ? ipCompare(a.ip, b.ip)
                    : sortKey === "level" ? LEVEL_RANK[a.level] - LEVEL_RANK[b.level]
                    : a.count - b.count;
                return d * dir || b.count - a.count;
            });
    }

    function renderTable() {
        const tbody = $("results-tbody");
        tbody.replaceChildren();
        const rows = visibleRecords();
        const total = current.summary.total_failed || 1;
        $("table-count").textContent = `${plural(rows.length, "adresse affichée", "adresses affichées")} sur ${nf(current.records.length)}`;

        if (!rows.length) {
            const td = el("td", "table-empty", current.records.length ? "Aucune adresse ne correspond aux filtres." : "Aucun échec d'authentification dans ce fichier.");
            td.colSpan = 4;
            const tr = el("tr"); tr.appendChild(td); tbody.appendChild(tr);
            return;
        }
        const frag = document.createDocumentFragment();
        rows.forEach((r) => {
            const pct = (r.count / total) * 100;
            const tr = el("tr", r.is_alert ? "row-check" : "");
            tr.title = r.message;

            const tdIp = el("td"); tdIp.appendChild(el("code", null, r.ip));
            const tdStatus = el("td");
            tdStatus.appendChild(el("span", `badge ${r.level}`, r.label));
            if (r.detail) tdStatus.appendChild(el("span", "detail", r.detail));

            const share = el("div", "share");
            const track = el("div", "share-track");
            const fill = el("div", "share-fill");
            fill.style.width = `${Math.min(pct, 100)}%`;
            track.appendChild(fill);
            share.append(track, el("span", "share-pct", `${nf(pct, pct < 10 ? 1 : 0)} %`));
            const tdShare = el("td"); tdShare.appendChild(share);

            tr.append(tdIp, el("td", "num", nf(r.count)), tdStatus, tdShare);
            frag.appendChild(tr);
        });
        tbody.appendChild(frag);
    }

    onlyAlerts.addEventListener("change", () => current && renderTable());
    ipSearch.addEventListener("input", () => current && renderTable());

    document.querySelectorAll(".sort").forEach((btn) => btn.addEventListener("click", () => {
        const k = btn.dataset.key;
        if (sortKey === k) sortDir = sortDir === "asc" ? "desc" : "asc";
        else { sortKey = k; sortDir = k === "ip" ? "asc" : "desc"; }
        document.querySelectorAll("#results-table thead th").forEach((th) => {
            const b = th.querySelector(".sort");
            th.setAttribute("aria-sort", b && b.dataset.key === sortKey ? (sortDir === "asc" ? "ascending" : "descending") : "none");
        });
        current && renderTable();
    }));

    $("export-btn").addEventListener("click", () => {
        const lines = ["ip,echecs,statut"].concat(visibleRecords().map((r) => [r.ip, r.count, r.label].join(",")));
        const url = URL.createObjectURL(new Blob(["\uFEFF" + lines.join("\n")], { type: "text/csv;charset=utf-8" }));
        const a = el("a"); a.href = url; a.download = "echecs_par_ip.csv"; a.click();
        URL.revokeObjectURL(url);
    });
});
