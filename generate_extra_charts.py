"""
Génère les graphiques complémentaires pour Écosystème Big Data 2 (UrgenceNet.ma) :
1. results/kpis_villes_priorites_top5.png
2. results/pagerank_et_anomalies_ght.png
"""
import json
import pathlib
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

ROOT = pathlib.Path(r"C:\Users\Amine ADELAR\.gemini\antigravity\scratch\ecosysteme-bigdata2-urgencenet")
RES = ROOT / "results"
summary = json.loads((RES / "urgencenet_analysis_summary.json").read_text(encoding="utf-8"))

# Figure 1 : KPIs par ville + Priorités TRIAGED + Top 5 établissements
fig, (ax1, ax2, ax3) = plt.subplots(1, 3, figsize=(14, 4.3))

cities = list(summary["part2_city_stats_raw"].keys())
counts = [summary["part2_city_stats_raw"][c]["count"] for c in cities]
waits = [summary["part2_city_stats_raw"][c]["avg_wait"] for c in cities]
x = np.arange(len(cities))
ax1.bar(x, counts, color="#006b3f", alpha=0.85)
ax1.set_xticks(x); ax1.set_xticklabels(cities, fontsize=8.5, rotation=15)
ax1.set_title("Prises en charge & Attente moy. / Ville", fontweight="bold", fontsize=9.5)
ax1.set_ylabel("Nb CARE_STARTED")
for i, (cnt, w) in enumerate(zip(counts, waits)):
    ax1.text(i, cnt + 90, f"{w} min", ha="center", fontsize=8, fontweight="bold", color="#0f172a")
ax1.set_ylim(0, max(counts) * 1.18); ax1.grid(axis="y", alpha=0.3)

prios = [f"P{k}" for k in summary["part2_priority_triaged"].keys()]
p_vals = list(summary["part2_priority_triaged"].values())
ax2.bar(prios, p_vals, color=["#dc2626", "#f97316", "#eab308", "#0284c7", "#64748b"])
ax2.set_title("Répartition TRIAGED par Priorité (1=Urgent)", fontweight="bold", fontsize=9.5)
ax2.set_ylabel("Nombre de passages"); ax2.grid(axis="y", alpha=0.3)

top5 = summary["part2_top5_facilities"][::-1]
names5 = [f"{t['facility_id']} {t['name'][:16]}" for t in top5]
vals5 = [t["count"] for t in top5]
ax3.barh(names5, vals5, color="#047857")
ax3.set_title("Top 5 Établissements (CARE_STARTED)", fontweight="bold", fontsize=9.5)
ax3.set_xlabel("Prises en charge"); ax3.grid(axis="x", alpha=0.3)

plt.tight_layout()
plt.savefig(RES / "kpis_villes_priorites_top5.png", dpi=150)
plt.close(fig)

# Figure 2 : Top PageRank par GHT + Résumé des Anomalies Détectées
fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12.5, 4.5))
ght_colors = {"GHT-Atlantique": "#0284c7", "GHT-Nord": "#10b981", "GHT-Sud": "#f59e0b"}
labels, prs, cols = [], [], []
for ght, nodes in summary["part6_top_pagerank_by_ght"].items():
    for n in nodes[:3]:
        labels.append(f"{n['facility_id']} ({ght.replace('GHT-','')})")
        prs.append(n["pagerank"])
        cols.append(ght_colors[ght])
y = np.arange(len(labels))[::-1]
ax1.barh(y, prs, color=cols)
ax1.set_yticks(y); ax1.set_yticklabels(labels, fontsize=8.5)
ax1.set_xlabel("Score PageRank pondéré (GraphX)")
ax1.set_title("Top 3 Centralités PageRank par Groupe Hospitalier", fontweight="bold", fontsize=10)
ax1.grid(axis="x", alpha=0.3)

anom_labels = [
    "Erreurs saisie\nwait_minutes (hmm)",
    "Transferts inter-GHT\nillégaux (hors CHU)",
    "Transferts vers\nID inconnu (F-04x)",
    "Auto-transferts\n(F -> F)",
    "Patients >= 4\ntransferts",
]
anom_vals = [
    summary["part3_wait_typos_count"],
    summary["part6_anomalies"]["illegal_inter_ght_non_chu_count"],
    summary["part6_data_quality_errors"]["unknown_facility_transfers_count"],
    summary["part6_data_quality_errors"]["self_transfers_count"],
    len(summary["part6_anomalies"]["patients_ge_4_transfers"]),
]
ax2.bar(np.arange(len(anom_labels)), anom_vals, color="#dc2626", alpha=0.85)
ax2.set_xticks(np.arange(len(anom_labels))); ax2.set_xticklabels(anom_labels, fontsize=8)
ax2.set_title("Anomalies Qualité & Graphe Détectées (50 000 év.)", fontweight="bold", fontsize=10)
for i, v in enumerate(anom_vals):
    ax2.text(i, v + 0.6, str(v), ha="center", fontweight="bold")
ax2.set_ylim(0, max(anom_vals) * 1.18); ax2.grid(axis="y", alpha=0.3)

plt.tight_layout()
plt.savefig(RES / "pagerank_et_anomalies_ght.png", dpi=150)
plt.close(fig)
print("Generated 2 extra figures for Big Data 2.")
