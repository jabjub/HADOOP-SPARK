#!/usr/bin/env python3
"""
Simple plotting utility for benchmark results.
Usage:
  python3 plot_results.py results.csv perf_chart.png

Requires: pandas, seaborn, matplotlib
"""
import sys
import pandas as pd
import seaborn as sns
import matplotlib.pyplot as plt

if len(sys.argv) < 3:
    print("Usage: plot_results.py <results.csv> <out.png>")
    sys.exit(2)

infile = sys.argv[1]
outfile = sys.argv[2]

df = pd.read_csv(infile)
# Ensure elapsed is numeric
df['elapsed'] = pd.to_numeric(df.get('elapsed'), errors='coerce')

sns.set(style='whitegrid')
plt.figure(figsize=(10,6))
ax = sns.barplot(data=df, x='engine', y='elapsed')
ax.set_ylabel('Elapsed (s)')
ax.set_title('Benchmark: Wall-clock time by engine/config')
plt.tight_layout()
plt.savefig(outfile, dpi=150)
print(f'Wrote {outfile}')
