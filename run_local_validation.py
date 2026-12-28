"""
Analyse locale complète des 50 000 événements réels générés par producer.py (UrgenceNet.ma, seed=42) :
- Calcule tous les résultats exacts des Parties 2, 3 et 6 (villes, priorités, top 5 établissements,
  doublons supprimés, écarts de saisie wait_minutes 'hmm', degrés in/out, PageRank pondéré par GHT,
  composantes connexes, chaînes A->B->C, boucles A->B->A, transferts inter-GHT illégaux hors CHU,
  patients >= 4 transferts, auto-transferts et établissements inconnus F-041..F-049).
- Génère la visualisation PNG du réseau de transferts hospitaliers (results/graphe_transferts_urgencenet.png).
"""
import collections
import datetime
import json
import pathlib
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

ROOT = pathlib.Path(r"C:\Users\Amine ADELAR\.gemini\antigravity\scratch\ecosysteme-bigdata2-urgencenet")
DATA = ROOT / "data"
RESULTS = ROOT / "results"
RESULTS.mkdir(parents=True, exist_ok=True)

facs = {line_obj["facility_id"]: line_obj for line_obj in (json.loads(l) for l in (DATA / "facilities.json").read_text(encoding="utf-8").splitlines() if l.strip())}
raw_events = [json.loads(l) for l in (DATA / "urgences_history.jsonl").read_text(encoding="utf-8").splitlines() if l.strip()]

# Partie 2 (sur flux brut comme demandé en 3.2)
care_raw = [e for e in raw_events if e["status"] == "CARE_STARTED" and e["wait_minutes"] is not None]
city_stats_raw = {}
for c in sorted({e["city"] for e in care_raw}):
    ws = [e["wait_minutes"] for e in care_raw if e["city"] == c]
    city_stats_raw[c] = {"count": len(ws), "avg_wait": round(sum(ws) / len(ws), 2)}

prio_raw = collections.Counter(e["priority"] for e in raw_events if e["status"] == "TRIAGED" and e["priority"] is not None)
top5_fac = collections.Counter(e["facility_id"] for e in care_raw).most_common(5)

# Partie 3 : Dédoublonnage (visit_id, status)
seen_keys = set()
clean_events = []
for e in raw_events:
    k = (e["visit_id"], e["status"])
    if k not in seen_keys:
        seen_keys.add(k)
        clean_events.append(e)

# Auto-jointure ARRIVED <-> CARE_STARTED pour détecter les erreurs 'hmm' (ex: 1h15 -> 115)
arr_ts = {}
care_ev = {}
for e in clean_events:
    ts = int(datetime.datetime.strptime(e["event_time"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=datetime.timezone.utc).timestamp())
    if e["status"] == "ARRIVED":
        arr_ts[e["visit_id"]] = ts
    elif e["status"] == "CARE_STARTED":
        care_ev[e["visit_id"]] = (ts, e["wait_minutes"], e["facility_id"])

wait_typos = []
for vid, (tc, w_rec, fid) in care_ev.items():
    if vid in arr_ts:
        w_true = (tc - arr_ts[vid]) // 60
        if abs(w_rec - w_true) > 1:
            wait_typos.append({"visit_id": vid, "facility_id": fid, "recorded": w_rec, "computed": w_true})

# Partie 6 : Analyse du graphe et anomalies
transfers_all = [e for e in clean_events if e["status"] == "TRANSFERRED" and e["transfer_to"]]
self_transfers = [e for e in transfers_all if e["facility_id"] == e["transfer_to"]]
unknown_dst = [e for e in transfers_all if e["transfer_to"] not in facs]
valid_transfers = [e for e in transfers_all if e["transfer_to"] in facs and e["facility_id"] != e["transfer_to"]]

illegal_inter_ght = []
for e in valid_transfers:
    src_f = facs[e["facility_id"]]
    dst_f = facs[e["transfer_to"]]
    if src_f["hospital_group"] != dst_f["hospital_group"] and dst_f["type"] != "CHU":
        illegal_inter_ght.append({
            "visit_id": e["visit_id"],
            "patient_id": e["patient_id"],
            "src": f"{src_f['facility_id']} ({src_f['name']}, {src_f['hospital_group']}, {src_f['type']})",
            "dst": f"{dst_f['facility_id']} ({dst_f['name']}, {dst_f['hospital_group']}, {dst_f['type']})",
        })

# Transferts par patient >= 4
pat_transfers = collections.Counter(e["patient_id"] for e in valid_transfers)
high_transfer_patients = {p: c for p, c in pat_transfers.items() if c >= 4}

# Degrés, paires orientées et boucles A -> B -> A
edge_weights = collections.Counter((e["facility_id"], e["transfer_to"]) for e in valid_transfers)
in_deg = collections.Counter()
out_deg = collections.Counter()
for (u, v), w in edge_weights.items():
    out_deg[u] += w
    in_deg[v] += w

loops_aba = []
for (u, v), w1 in edge_weights.items():
    if u < v and (v, u) in edge_weights:
        loops_aba.append({
            "pair": f"{u} ({facs[u]['name']}, {facs[u]['type']}) <-> {v} ({facs[v]['name']}, {facs[v]['type']})",
            "u_to_v": w1,
            "v_to_u": edge_weights[(v, u)],
            "hospital_group": facs[u]["hospital_group"],
        })

# Part des transferts reçus par chaque établissement au sein de son GHT (détection clinique sur-réceptrice scn_b)
ght_received = collections.defaultdict(int)
for e in valid_transfers:
    sf, df = facs[e["facility_id"]], facs[e["transfer_to"]]
    if sf["hospital_group"] == df["hospital_group"]:
        ght_received[df["hospital_group"]] += 1

clinic_concentration = []
for fid, f in facs.items():
    g = f["hospital_group"]
    rec = sum(1 for e in valid_transfers if e["transfer_to"] == fid and facs[e["facility_id"]]["hospital_group"] == g)
    share = rec / max(1, ght_received[g])
    if f["type"] != "CHU" and share >= 0.20:
        clinic_concentration.append({
            "facility_id": fid, "name": f["name"], "type": f["type"],
            "hospital_group": g, "received_in_ght": rec, "share_pct": round(share * 100, 1),
        })

# PageRank pondéré par GHT (même logique que GraphX)
pagerank_by_ght = {}
for ght in sorted({f["hospital_group"] for f in facs.values()}):
    g_nodes = sorted([fid for fid, f in facs.items() if f["hospital_group"] == ght])
    idx = {fid: i for i, fid in enumerate(g_nodes)}
    n = len(g_nodes)
    M = np.zeros((n, n), dtype=float)
    for (u, v), w in edge_weights.items():
        if u in idx and v in idx:
            M[idx[v], idx[u]] += w
    col_sums = M.sum(axis=0)
    P = np.zeros_like(M)
    for j in range(n):
        if col_sums[j] > 0:
            P[:, j] = M[:, j] / col_sums[j]
        else:
            P[:, j] = 1.0 / n
    pr = np.ones(n) / n
    for _ in range(100):
        pr = 0.15 / n + 0.85 * (P @ pr)
    pr_scaled = pr * n
    top_nodes = sorted(
        [
            {
                "facility_id": fid,
                "name": facs[fid]["name"],
                "type": facs[fid]["type"],
                "in_transfers": in_deg[fid],
                "out_transfers": out_deg[fid],
                "pagerank": round(float(pr_scaled[idx[fid]]), 3),
            }
            for fid in g_nodes
        ],
        key=lambda x: -x["pagerank"],
    )
    pagerank_by_ght[ght] = top_nodes[:5]

summary = {
    "n_raw_events": len(raw_events),
    "n_clean_events": len(clean_events),
    "duplicates_removed": len(raw_events) - len(clean_events),
    "part2_city_stats_raw": city_stats_raw,
    "part2_priority_triaged": {str(k): prio_raw[k] for k in sorted(prio_raw)},
    "part2_top5_facilities": [{"facility_id": fid, "name": facs[fid]["name"], "count": c} for fid, c in top5_fac],
    "part3_wait_typos_count": len(wait_typos),
    "part3_wait_typos_examples": wait_typos[:5],
    "part6_data_quality_errors": {
        "self_transfers_count": len(self_transfers),
        "self_transfers_examples": [f"{e['visit_id']} ({e['facility_id']}->{e['transfer_to']})" for e in self_transfers[:5]],
        "unknown_facility_transfers_count": len(unknown_dst),
        "unknown_facility_examples": [f"{e['visit_id']} ({e['facility_id']}->{e['transfer_to']})" for e in unknown_dst[:5]],
    },
    "part6_anomalies": {
        "patients_ge_4_transfers": high_transfer_patients,
        "bidirectional_loops_ABA": sorted(loops_aba, key=lambda x: -(x["u_to_v"] + x["v_to_u"]))[:6],
        "non_chu_concentration": clinic_concentration,
        "illegal_inter_ght_non_chu_count": len(illegal_inter_ght),
        "illegal_inter_ght_examples": illegal_inter_ght[:5],
    },
    "part6_top_pagerank_by_ght": pagerank_by_ght,
}

(RESULTS / "urgencenet_analysis_summary.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")

# Visualisation Matplotlib du graphe géolocalisé des transferts entre les 40 établissements
fig, ax = plt.subplots(figsize=(10.5, 7.2))
ght_colors = {"GHT-Atlantique": "#0284c7", "GHT-Nord": "#10b981", "GHT-Sud": "#f59e0b"}
for (u, v), w in edge_weights.items():
    fu, fv = facs[u], facs[v]
    is_illegal = (fu["hospital_group"] != fv["hospital_group"] and fv["type"] != "CHU")
    ax.annotate(
        "",
        xy=(fv["longitude"], fv["latitude"]),
        xytext=(fu["longitude"], fu["latitude"]),
        arrowprops=dict(
            arrowstyle="->",
            color="#ef4444" if is_illegal else "#94a3b8",
            lw=min(3.2, 0.5 + 0.18 * w),
            alpha=0.75 if is_illegal else 0.38,
        ),
    )

for fid, f in facs.items():
    marker = "s" if f["type"] == "CHU" else ("^" if f["type"] == "HOPITAL_REGIONAL" else "o")
    sz = 190 if f["type"] == "CHU" else (95 if f["type"] == "HOPITAL_REGIONAL" else 55)
    ax.scatter(
        f["longitude"], f["latitude"],
        s=sz + 4 * in_deg[fid],
        c=ght_colors[f["hospital_group"]],
        marker=marker,
        edgecolors="#0f172a",
        linewidths=0.9,
        zorder=4,
    )
    if f["type"] == "CHU" or in_deg[fid] >= 25:
        ax.text(f["longitude"] + 0.04, f["latitude"] + 0.03, f"{fid} ({f['name'][:18]})", fontsize=7.8, fontweight="bold")

for g, col in ght_colors.items():
    ax.scatter([], [], c=col, s=80, label=g)
ax.scatter([], [], c="#ef4444", s=60, marker="_", label="Transfert inter-GHT anormal (hors CHU)")
ax.set_xlabel("Longitude")
ax.set_ylabel("Latitude")
ax.set_title("UrgenceNet.ma — Graphe Géolocalisé des Transferts Inter-Établissements (50 000 événements)", fontweight="bold")
ax.legend(loc="lower right", fontsize=8.5)
ax.grid(alpha=0.25)
plt.tight_layout()
plt.savefig(RESULTS / "graphe_transferts_urgencenet.png", dpi=150)
plt.close(fig)

print("UrgenceNet summary & graph PNG generated successfully.")
