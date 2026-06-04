"""Generate all 4 report figures as high-resolution PNGs."""
import os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.patches as mpatches
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch
import numpy as np

OUT = r"c:\Users\jabjub\Desktop\second\figures"
os.makedirs(OUT, exist_ok=True)

DPI = 180
BG  = "#FFFFFF"

# ─────────────────────────────────────────────────────────────
# Colour palette
# ─────────────────────────────────────────────────────────────
C_CLIENT  = "#1565C0"   # dark blue
C_REST    = "#2E7D32"   # dark green
C_HADOOP  = "#E65100"   # deep orange
C_SPARK   = "#6A1B9A"   # deep purple
C_HDFS    = "#00695C"   # teal
C_YARN    = "#4527A0"   # indigo
C_ARROW   = "#37474F"   # dark grey
C_BOX_BG  = "#F5F5F5"   # light grey box fill
C_TEXT    = "#212121"

def box(ax, x, y, w, h, label, sublabel="", fc="#E3F2FD", ec="#1565C0", fs=10, sfs=8):
    rect = FancyBboxPatch((x, y), w, h,
                          boxstyle="round,pad=0.02",
                          facecolor=fc, edgecolor=ec, linewidth=1.8, zorder=3)
    ax.add_patch(rect)
    cy = y + h / 2 + (0.03 if sublabel else 0)
    ax.text(x + w/2, cy, label, ha="center", va="center",
            fontsize=fs, fontweight="bold", color=C_TEXT, zorder=4)
    if sublabel:
        ax.text(x + w/2, y + h/2 - 0.04, sublabel, ha="center", va="center",
                fontsize=sfs, color="#555555", zorder=4, style="italic")

def arrow(ax, x1, y1, x2, y2, label="", color=C_ARROW):
    ax.annotate("", xy=(x2, y2), xytext=(x1, y1),
                arrowprops=dict(arrowstyle="-|>", color=color,
                                lw=1.6, mutation_scale=18), zorder=3)
    if label:
        mx, my = (x1+x2)/2, (y1+y2)/2
        ax.text(mx+0.01, my, label, fontsize=7.5, color=color,
                ha="left", va="center", zorder=5)


# ═══════════════════════════════════════════════════════════════
# FIGURE 1 – System Architecture
# ═══════════════════════════════════════════════════════════════
fig, ax = plt.subplots(figsize=(12, 9), facecolor=BG)
ax.set_xlim(0, 1); ax.set_ylim(0, 1)
ax.axis("off")
fig.suptitle("Figure 1 — Overall System Architecture",
             fontsize=14, fontweight="bold", y=0.97, color=C_TEXT)

# Windows client
box(ax, 0.35, 0.82, 0.30, 0.10,
    "Windows Client", "client.py (Python terminal)",
    fc="#E3F2FD", ec=C_CLIENT, fs=11, sfs=8)

# REST / NameNode
box(ax, 0.20, 0.60, 0.60, 0.13,
    "REST Service  —  NameNode (10.1.1.5)",
    "FastAPI  |  POST /api/jobs  ·  GET /api/jobs/{id}  ·  POST /api/benchmark/golden",
    fc="#E8F5E9", ec=C_REST, fs=11, sfs=8)

# Arrow client → REST
arrow(ax, 0.50, 0.82, 0.50, 0.73, "HTTP / REST  (port 8000)", color=C_REST)

# YARN cluster box
cluster_rect = FancyBboxPatch((0.05, 0.12), 0.90, 0.42,
                               boxstyle="round,pad=0.02",
                               facecolor="#EDE7F6", edgecolor=C_YARN,
                               linewidth=2, linestyle="--", zorder=2)
ax.add_patch(cluster_rect)
ax.text(0.50, 0.52, "YARN Cluster  (3 nodes  ·  6 vCPU  ·  10.5 GB managed memory)",
        ha="center", va="center", fontsize=9.5, fontweight="bold",
        color=C_YARN, zorder=4)

# Hadoop box
box(ax, 0.08, 0.26, 0.34, 0.20,
    "Hadoop MapReduce",
    "ChainedJobDriver  (Java)\nJob1: tokenise+count\nJob2: rank top-N\nInput: TSV  (1.35 GB)",
    fc="#FFF3E0", ec=C_HADOOP, fs=10, sfs=8)

# Spark box
box(ax, 0.58, 0.26, 0.34, 0.20,
    "Apache Spark",
    "PySpark script\nCatalyst + Tungsten engine\nAQE  ·  5 executors × 1536 MB\nInput: Parquet  (~200 MB)",
    fc="#F3E5F5", ec=C_SPARK, fs=10, sfs=8)

# HDFS box
box(ax, 0.30, 0.14, 0.40, 0.09,
    "HDFS  (2 DataNodes, 3× replication)",
    "TSV  1.35 GB  |  Parquet  ~200 MB  |  Job outputs (CSV)",
    fc="#E0F2F1", ec=C_HDFS, fs=10, sfs=8)

# Arrow REST → Hadoop
arrow(ax, 0.35, 0.60, 0.25, 0.46, "nohup subprocess", color=C_HADOOP)
# Arrow REST → Spark
arrow(ax, 0.65, 0.60, 0.75, 0.46, "nohup subprocess", color=C_SPARK)
# Arrow Hadoop → HDFS
arrow(ax, 0.25, 0.26, 0.38, 0.23, "", color=C_HDFS)
# Arrow Spark → HDFS
arrow(ax, 0.75, 0.26, 0.62, 0.23, "", color=C_HDFS)

# Node labels
for xi, label in [(0.13, "NameNode"), (0.50, "Datanode-2"), (0.85, "Datanode-3")]:
    ax.text(xi, 0.14, label, ha="center", va="center", fontsize=7.5,
            color="#555", style="italic", zorder=4)

plt.tight_layout(rect=[0, 0, 1, 0.96])
plt.savefig(os.path.join(OUT, "fig1_architecture.png"), dpi=DPI, bbox_inches="tight")
plt.close()
print("Figure 1 saved.")


# ═══════════════════════════════════════════════════════════════
# FIGURE 2 – Hadoop Two-Job Chain
# ═══════════════════════════════════════════════════════════════
fig, ax = plt.subplots(figsize=(11, 12), facecolor=BG)
ax.set_xlim(0, 1); ax.set_ylim(0, 1)
ax.axis("off")
fig.suptitle("Figure 2 — Hadoop MapReduce Workflow (Two-Job Chain)",
             fontsize=14, fontweight="bold", y=0.99, color=C_TEXT)

def hbox(ax, x, y, w, h, title, body, fc, ec):
    rect = FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.015",
                          facecolor=fc, edgecolor=ec, linewidth=2, zorder=3)
    ax.add_patch(rect)
    ax.text(x+w/2, y+h-0.025, title,
            ha="center", va="top", fontsize=10, fontweight="bold",
            color=C_TEXT, zorder=4)
    ax.text(x+w/2, y+h/2-0.01, body,
            ha="center", va="center", fontsize=8.5, color="#333",
            zorder=4, linespacing=1.5)

# Input
hbox(ax, 0.25, 0.87, 0.50, 0.08,
     "HDFS Input  — Amazon Reviews TSV  (1.35 GB)",
     "TextInputFormat  ·  128 MB blocks  ·  ~11 map splits",
     "#E0F2F1", C_HDFS)

arrow(ax, 0.50, 0.87, 0.50, 0.825, "", color=C_ARROW)

# JOB 1 frame
job1 = FancyBboxPatch((0.05, 0.50), 0.90, 0.32,
                       boxstyle="round,pad=0.015",
                       facecolor="#FFF8F0", edgecolor=C_HADOOP,
                       linewidth=2.2, zorder=2)
ax.add_patch(job1)
ax.text(0.50, 0.818, "JOB 1 — Parsing · Tokenisation · Counting",
        ha="center", va="center", fontsize=11, fontweight="bold",
        color=C_HADOOP, zorder=4)

# MAP
hbox(ax, 0.08, 0.62, 0.38, 0.16,
     "MAP — SentimentTokenizerMapper",
     "• Parse TSV → star_rating, review_body\n• Filter: keep 1★ and 5★ reviews only\n• Lowercase + strip punctuation\n• Tokenise review_body\n• Emit  (rating\\tword) → 1",
     "#FFF3E0", C_HADOOP)

# REDUCE
hbox(ax, 0.54, 0.62, 0.38, 0.16,
     "REDUCE — TopNReducer",
     "• Group by  (star_rating, word)\n• Sum partial counts\n• Emit  rating\\tword\\ttotal_count\n• 10 parallel reducers",
     "#FFE0B2", C_HADOOP)

# Shuffle label
ax.text(0.50, 0.68, "── Shuffle & Sort ──", ha="center", va="center",
        fontsize=8.5, color="#777", style="italic", zorder=4)
arrow(ax, 0.46, 0.70, 0.54, 0.70, "", color=C_HADOOP)

# Intermediate HDFS
arrow(ax, 0.50, 0.50, 0.50, 0.455, "", color=C_ARROW)
hbox(ax, 0.25, 0.37, 0.50, 0.08,
     "Intermediate HDFS Output",
     "Word counts per (star_rating, word)  — written to disk",
     "#E0F2F1", C_HDFS)

arrow(ax, 0.50, 0.37, 0.50, 0.325, "", color=C_ARROW)

# JOB 2 frame
job2 = FancyBboxPatch((0.05, 0.13), 0.90, 0.19,
                       boxstyle="round,pad=0.015",
                       facecolor="#F3E5F5", edgecolor=C_SPARK,
                       linewidth=2.2, zorder=2)
ax.add_patch(job2)
ax.text(0.50, 0.318, "JOB 2 — Ranking · Top-N Selection",
        ha="center", va="center", fontsize=11, fontweight="bold",
        color=C_SPARK, zorder=4)

hbox(ax, 0.08, 0.15, 0.38, 0.13,
     "MAP  (identity pass-through)",
     "Re-emit counts unchanged\nKey: (star_rating, -count)\nfor descending sort",
     "#EDE7F6", C_SPARK)

hbox(ax, 0.54, 0.15, 0.38, 0.13,
     "REDUCE — Top-N Filter",
     "• Keep only top-N words per rating\n• Emit  rating, word, count, rank",
     "#D1C4E9", C_SPARK)

ax.text(0.50, 0.21, "── Shuffle & Sort  (by count DESC) ──",
        ha="center", va="center", fontsize=8.5, color="#777", style="italic", zorder=4)
arrow(ax, 0.46, 0.22, 0.54, 0.22, "", color=C_SPARK)

arrow(ax, 0.50, 0.13, 0.50, 0.085, "", color=C_ARROW)

# Final output
hbox(ax, 0.25, 0.01, 0.50, 0.07,
     "HDFS Output  — Top-N Words per Star Rating",
     "CSV  ·  columns: star_rating, word, count, rank",
     "#E0F2F1", C_HDFS)

plt.tight_layout(rect=[0, 0, 1, 0.98])
plt.savefig(os.path.join(OUT, "fig2_hadoop_workflow.png"), dpi=DPI, bbox_inches="tight")
plt.close()
print("Figure 2 saved.")


# ═══════════════════════════════════════════════════════════════
# FIGURE 3 – Spark NLP Pipeline
# ═══════════════════════════════════════════════════════════════
fig, ax = plt.subplots(figsize=(10, 13), facecolor=BG)
ax.set_xlim(0, 1); ax.set_ylim(0, 1)
ax.axis("off")
fig.suptitle("Figure 3 — Apache Spark NLP Pipeline",
             fontsize=14, fontweight="bold", y=0.99, color=C_TEXT)

stages = [
    # (y_top, title, body, fc, ec)
    (0.89, "HDFS Input  —  Parquet (~200 MB)",
     "Columnar projection: reads only star_rating + review_body\n"
     "≈ 10× less I/O than row-oriented TSV  (1.35 GB avoided)",
     "#E0F2F1", C_HDFS),

    (0.76, "LOAD  &  NORMALIZE",
     "inferSchema=False  +  .select(star_rating.cast(Int), review_body)\n"
     "Maps columns by name from TSV header — avoids inferSchema double-scan\n"
     "dropna()  ·  filter star_rating ∈ {1…5}  ·  optional rating subset filter",
     "#E8EAF6", "#3949AB"),

    (0.62, "CLEAN TEXT",
     "F.lower(review_body)\n"
     "F.regexp_replace([^a-z0-9\\s], \" \")  — remove punctuation & digits",
     "#E8F5E9", "#2E7D32"),

    (0.49, "TOKENISE  &  EXPLODE",
     "F.explode(F.split(clean_review_body, r\"\\s+\"))\n"
     "One row per word — skips intermediate array column in memory\n"
     "Produces ≈ 70–100 million rows across the cluster",
     "#FFF8E1", "#F57F17"),

    (0.36, "STOP-WORD FILTER  (Catalyst-native)",
     "~F.col(\"word\").isin(*StopWordsRemover.loadDefaultStopWords(\"english\"))\n"
     "Pure Tungsten execution — no MLlib transformer / JVM serialisation overhead\n"
     "Also filters empty tokens and tokens shorter than min_word_length",
     "#FCE4EC", "#C62828"),

    (0.23, "AGGREGATE  &  COUNT  (Shuffle)",
     "groupBy(star_rating, word).agg(F.count(\"*\").alias(\"word_count\"))\n"
     "Map-side partial aggregation reduces shuffle volume before network transfer\n"
     "spark.sql.shuffle.partitions = 10  ·  coalescePartitions DISABLED",
     "#EDE7F6", C_SPARK),

    (0.10, "WINDOW RANK  +  FILTER TOP-N",
     "Window.partitionBy(\"star_rating\").orderBy(desc(\"word_count\"))\n"
     "F.row_number().over(window)  →  filter rank ≤ N  →  50 rows (10 per rating)\n"
     "→  HDFS output  CSV  |  star_rating, word, word_count, rank",
     "#F3E5F5", C_SPARK),
]

for i, (yt, title, body, fc, ec) in enumerate(stages):
    h = 0.10
    rect = FancyBboxPatch((0.05, yt - h), 0.90, h,
                          boxstyle="round,pad=0.015",
                          facecolor=fc, edgecolor=ec, linewidth=1.8, zorder=3)
    ax.add_patch(rect)
    ax.text(0.50, yt - 0.018, title,
            ha="center", va="top", fontsize=9.5, fontweight="bold",
            color=C_TEXT, zorder=4)
    ax.text(0.50, yt - h/2 - 0.01, body,
            ha="center", va="center", fontsize=8, color="#333",
            zorder=4, linespacing=1.6)
    if i < len(stages) - 1:
        next_yt = stages[i+1][0]
        arrow(ax, 0.50, yt - h, 0.50, next_yt - 0.001, "", color=C_ARROW)

# Engine note
ax.text(0.50, 0.04,
        "Engine: Catalyst optimiser  ·  Tungsten whole-stage code generation  ·  AQE enabled  ·  dynamicAllocation=false",
        ha="center", va="center", fontsize=8, color="#555", style="italic", zorder=4)

plt.tight_layout(rect=[0, 0.02, 1, 0.98])
plt.savefig(os.path.join(OUT, "fig3_spark_pipeline.png"), dpi=DPI, bbox_inches="tight")
plt.close()
print("Figure 3 saved.")


# ═══════════════════════════════════════════════════════════════
# FIGURE 4 – Performance Comparison Bar Chart
# ═══════════════════════════════════════════════════════════════
fig, axes = plt.subplots(1, 2, figsize=(14, 6), facecolor=BG)
fig.suptitle("Figure 4 — Performance Comparison: Hadoop MapReduce vs Apache Spark\n"
             "Amazon US Automotive Reviews  |  top-N = 10  |  shuffle partitions = 10",
             fontsize=13, fontweight="bold", y=1.01, color=C_TEXT)

scenarios = ["Hadoop\n(1★ + 5★)", "Spark\n(1★ + 5★)", "Spark\n(all ★)"]
run1 = [133.2, 109.7, 134.4]
run2 = [132.3, 108.3, 136.9]
colors = [C_HADOOP, C_SPARK, C_SPARK]
hatches = ["", "", "//"]

x = np.arange(len(scenarios))
w = 0.32

for ax_i, (ax_cur, run_data, run_label) in enumerate(
        zip(axes, [run1, run2], ["Run 1  (bench_203439)", "Run 2  (bench_204426)"])):

    bars = ax_cur.bar(x - w/2, run_data, width=w*2,
                      color=colors, edgecolor="white", linewidth=1.2,
                      zorder=3)
    for bar, h_pat in zip(bars, hatches):
        bar.set_hatch(h_pat)
        bar.set_alpha(0.88)

    # Value labels on bars
    for bar, val in zip(bars, run_data):
        ax_cur.text(bar.get_x() + bar.get_width()/2, val + 1.5,
                    f"{val:.1f} s", ha="center", va="bottom",
                    fontsize=10.5, fontweight="bold", color=C_TEXT)

    # Spark win annotation
    y_hadoop = run_data[0]
    y_spark  = run_data[1]
    ax_cur.annotate("", xy=(x[1] - w/2, y_spark + 3),
                    xytext=(x[0] - w/2, y_spark + 3),
                    arrowprops=dict(arrowstyle="<->", color="#C62828", lw=1.8))
    ratio = y_hadoop / y_spark
    ax_cur.text((x[0] + x[1])/2 - w/2, y_spark + 7,
                f"Spark {ratio:.1f}× faster", ha="center", fontsize=9.5,
                color="#C62828", fontweight="bold")

    ax_cur.set_xticks(x - w/2)
    ax_cur.set_xticklabels(scenarios, fontsize=11)
    ax_cur.set_ylabel("Wall-clock time (seconds)", fontsize=11)
    ax_cur.set_ylim(0, 165)
    ax_cur.set_title(run_label, fontsize=12, fontweight="bold", pad=10)
    ax_cur.axhline(run_data[0], color=C_HADOOP, lw=1.1, ls="--", alpha=0.4,
                   label=f"Hadoop baseline ({run_data[0]:.1f} s)")
    ax_cur.grid(axis="y", linestyle="--", alpha=0.4, zorder=0)
    ax_cur.spines[["top", "right"]].set_visible(False)
    ax_cur.legend(fontsize=8.5, loc="upper right")

# Key insight panel below charts
fig.text(0.50, -0.04,
         "① Spark (1★+5★) is 1.2× faster than Hadoop on the identical workload  "
         "  ②  Spark (all ★) processes 100% of ratings in virtually the same time\n"
         "Hadoop needs for its filtered 1★+5★ subset — demonstrating superior in-memory scalability",
         ha="center", fontsize=10.5, style="italic", color="#333",
         bbox=dict(boxstyle="round,pad=0.5", facecolor="#F5F5F5", edgecolor="#BBB"))

plt.tight_layout()
plt.savefig(os.path.join(OUT, "fig4_performance_comparison.png"),
            dpi=DPI, bbox_inches="tight")
plt.close()
print("Figure 4 saved.")

print(f"\nAll figures saved to:  {OUT}")
print("Files:")
for f in sorted(os.listdir(OUT)):
    path = os.path.join(OUT, f)
    print(f"  {f}  ({os.path.getsize(path)//1024} KB)")
