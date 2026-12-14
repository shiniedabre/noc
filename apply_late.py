#!/usr/bin/env python3
"""Change request: apply late rows to the saved checkpoint and use the new
incident rule. Does NOT re-read kpi_5min.csv.

    python pipeline.py --workers 4        # once: builds out/state.pkl
    python apply_late.py --late data/kpi_late.csv
"""
import argparse, json, os, pickle, shutil, time
from collections import Counter
import pipeline as P


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--late", default="data/kpi_late.csv")
    ap.add_argument("--data", default="data")
    ap.add_argument("--out", default="out")
    ap.add_argument("--min-run", type=int, default=P.MIN_RUN)
    a = ap.parse_args()

    cells = P.load_cells(os.path.join(a.data, "cells.csv"))
    wins = P.load_windows(os.path.join(a.data, "maintenance.csv"))
    with open(os.path.join(a.out, "state.pkl"), "rb") as fh:
        state = pickle.load(fh)
    grids = {cid: P.CellState.from_tuple(t) for cid, t in state["grids"].items()}

    sf = os.path.join(a.out, "summary.json")
    before = json.load(open(sf)) if os.path.exists(sf) else None
    if before:
        shutil.copy(sf, os.path.join(a.out, "summary_before.json"))

    stats = Counter()
    t0 = time.perf_counter()
    with open(a.late, "r", newline="") as fh:                     # streamed too
        for line in fh:
            if not line.strip() or line.startswith("ingest_seq"):
                continue
            f = line.rstrip("\r\n").split(",")
            cid, seq, s = f[2], int(f[0]), P.slot_of(f[1])
            stats["late_rows_read"] += 1
            if cid not in cells:
                stats["unknown_cell_skipped"] += 1
                continue
            st = grids.get(cid)
            if st is None:
                st = grids[cid] = P.CellState()
            old = st.seq[s]
            if old >= 0:
                st.dups += 1
            if seq > old:                                         # R1 still applies
                st.seq[s] = seq
                st.dl[s] = int(f[3])
                st.prb[s] = float(f[4]) if f[4] != "" else -1.0
                st.rrc[s] = int(f[5]); st.att[s] = int(f[7]); st.avail[s] = int(f[8])
                stats["gap_filled" if old < 0 else "reading_replaced"] += 1
            else:
                stats["ignored_older_seq"] += 1
    # volume depends on the previous reading, so every cell is recomputed
    # from its 576-slot grid - cheap, and no need to touch the original feed.
    results = {cid: P.analyse_grid(st) for cid, st in grids.items()}
    el = time.perf_counter() - t0
    total_rows = state["n_lines"] + stats["late_rows_read"]

    extra = {"change_request": dict(stats), "late_file": os.path.basename(a.late),
             "late_rows_per_sec": round(stats["late_rows_read"] / el) if el else None}
    if before:
        extra["before_change"] = {k: before[k] for k in
            ("readings_kept", "total_traffic_gb", "incidents_total", "incidents_unplanned",
             "incidents_planned", "incident_min_intervals") if k in before}
    outs = P.build_outputs(cells, wins, results, total_rows, el, 1, min_run=a.min_run, extra=extra)
    outs["summary"]["perf"] = {"note": "late-row pass only", "seconds": round(el, 3), "workers": 1}
    for name, doc in outs.items():
        assert doc["handover_ref"] == P.HANDOVER_REF
        with open(os.path.join(a.out, name + ".json"), "w") as fh:
            json.dump(doc, fh, separators=(",", ":"))
    with open(os.path.join(a.out, "state.pkl"), "wb") as fh:
        pickle.dump({"grids": {c: g.to_tuple() for c, g in grids.items()}, "n_lines": total_rows}, fh)

    s = outs["summary"]
    print(json.dumps({"change_request": dict(stats), "before_change": extra.get("before_change")}, indent=2))
    print("\n=== AFTER THE CHANGE ===")
    print("Clean readings                :", s["readings_kept"])
    print("A6  Total traffic, GB         : %.2f" % s["total_traffic_gb"])
    print("A7  Unplanned incidents       :", s["incidents_unplanned"])
    print("    (planned %d, rule: %d+ intervals)" % (s["incidents_planned"], s["incident_min_intervals"]))
    print("    sleeping cells            :", ", ".join(s["sleeping_cells"]))


if __name__ == "__main__":
    main()
