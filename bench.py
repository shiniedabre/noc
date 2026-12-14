#!/usr/bin/env python3
"""Measure rows/second with 1 and 4 workers (best of 3 runs each)."""
import json, os, sys
import pipeline


def main():
    data = sys.argv[1] if len(sys.argv) > 1 else "data"
    res = {}
    for w in (1, 4):
        best = 0
        for _ in range(3):
            cells, wins, results, n, el = pipeline.run_pipeline(
                os.path.join(data, "kpi_5min.csv"), os.path.join(data, "cells.csv"),
                os.path.join(data, "maintenance.csv"), w)
            best = max(best, n / el)
        res[w] = round(best)
        print(f"{w} worker(s): {res[w]:,} rows/sec  (cpu cores here: {os.cpu_count()})")
    os.makedirs("out", exist_ok=True)
    json.dump({"handover_ref": pipeline.HANDOVER_REF, "cpu_cores": os.cpu_count(),
               "rows_per_sec_by_workers": res}, open("out/benchmark.json", "w"))


if __name__ == "__main__":
    main()