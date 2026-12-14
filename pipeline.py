#!/usr/bin/env python3
"""Night-shift handover pipeline.

Streams kpi_5min.csv row by row, shards rows by cell across N worker
processes, and writes JSON results to out/.

    python pipeline.py --workers 4
"""
import argparse, csv, json, multiprocessing as mp, os, pickle, sys, time
from array import array
from datetime import datetime, timedelta, timezone

HANDOVER_REF = "NOC-4087"          # required in every JSON document
EPOCH = datetime(2026, 12, 7, tzinfo=timezone.utc)
SLOTS = 576                         # 48h / 5min
SLOTS_PER_DAY = 288
IST = timedelta(hours=5, minutes=30)

# ---- detection settings (all explained in README) ----
MIN_RUN = 3            # CHANGE REQUEST: incident needs this many down intervals in a row (was 2)
SLEEP_MIN_RUN = 24      # >= 2 hours of silence while "available"
SLEEP_BASELINE_MIN = 3  # yesterday's smoothed call attempts must be >= this
SLEEP_BASE_WIN = 6      # +/- 30 min smoothing window on yesterday
BATCH = 4000            # lines per message to a worker
QUEUE_DEPTH = 8         # bounded queues => bounded memory (back-pressure)

# status codes per (cell, slot) used by the heatmap
OK, PARTIAL, DOWN_BLIP, DOWN_UNPLANNED, DOWN_PLANNED, MISSING, DECOM, SLEEP = range(8)


def slot_of(ts):
    """'2026-12-07T00:05:00Z' -> slot number 1. Fast, no datetime parsing."""
    day = int(ts[8:10]) - 7
    return day * SLOTS_PER_DAY + int(ts[11:13]) * 12 + int(ts[14:16]) // 5


def slot_time(s):
    return EPOCH + timedelta(minutes=5 * s)


def iso(s):
    return slot_time(s).strftime("%Y-%m-%dT%H:%M:%SZ")


def ist(s):
    return (slot_time(s) + IST).strftime("%Y-%m-%d %H:%M")


# ------------------------------------------------------------------ worker
class CellState:
    """Fixed-size grid for one cell: one slot per 5 minutes. Keeps only the
    row with the highest ingest_seq for each slot (rule R1)."""
    __slots__ = ("seq", "dl", "prb", "rrc", "att", "avail", "dups")

    def __init__(self):
        self.seq = array("q", [-1]) * SLOTS
        self.dl = array("q", [0]) * SLOTS
        self.prb = array("d", [-1.0]) * SLOTS     # -1 = empty value
        self.rrc = array("i", [0]) * SLOTS
        self.att = array("i", [0]) * SLOTS
        self.avail = array("i", [-1]) * SLOTS     # -1 = no row (missing)
        self.dups = 0

    def to_tuple(self):
        return (self.seq, self.dl, self.prb, self.rrc, self.att, self.avail, self.dups)

    @classmethod
    def from_tuple(cls, t):
        st = cls.__new__(cls)
        st.seq, st.dl, st.prb, st.rrc, st.att, st.avail, st.dups = t
        return st


def analyse_cell(st):
    """Turn one cell's grid into per-slot volume + flags."""
    vol = [0] * SLOTS
    prev = None
    for s in range(SLOTS):
        if st.avail[s] < 0:
            continue
        cur = st.dl[s]
        if prev is not None:                       # first reading counts as 0 (R3)
            vol[s] = cur - prev if cur >= prev else cur   # lower => restart
        prev = cur
    down = [st.avail[s] == 0 for s in range(SLOTS)]       # R4 (missing != down)
    return vol, down


def find_sleep(st, down):
    """Available, but no users/attempts/bytes for >= 2h at a time when the
    same cell was busy the day before. Returns list of runs."""
    flagged = [False] * SLOTS
    for s in range(SLOTS_PER_DAY, SLOTS):
        if st.avail[s] <= 0 or st.rrc[s] != 0 or st.att[s] != 0:
            continue
        tot = n = 0                       # yesterday around the same time
        for k in range(s - SLOTS_PER_DAY - SLEEP_BASE_WIN, s - SLOTS_PER_DAY + SLEEP_BASE_WIN + 1):
            if 0 <= k < SLOTS and st.avail[k] > 0:    # ignore outage / missing slots
                tot += st.att[k]; n += 1
        if n and tot / n >= SLEEP_BASELINE_MIN:
            flagged[s] = True
    runs, s = [], 0
    while s < SLOTS:
        if flagged[s]:
            e = s
            while e + 1 < SLOTS and flagged[e + 1]:
                e += 1
            if e - s + 1 >= SLEEP_MIN_RUN:
                runs.append((s, e))
            s = e + 1
        else:
            s += 1
    return runs, flagged


def analyse_grid(st, with_grid=False):
    """Everything we derive from one cell's grid. Used by the workers on the
    first pass and again by apply_late.py on the saved checkpoint."""
    vol, down = analyse_cell(st)
    runs, flagged = find_sleep(st, down)
    prbs = [p for p in st.prb if p >= 0]
    r = {
        "vol": vol, "down": down, "att": list(st.att), "rrc": list(st.rrc),
        "avail": list(st.avail), "prb_sum": sum(prbs), "prb_n": len(prbs),
        "prb_max": max(prbs) if prbs else 0.0,
        "dups": st.dups, "sleep_runs": runs,
        "rows": sum(1 for a in st.avail if a >= 0),
    }
    if with_grid:
        r["grid"] = st.to_tuple()      # saved as a checkpoint so late rows need no re-read
    return r


def worker(wid, q, out_q):
    cells = {}
    rows = 0
    while True:
        batch = q.get()
        if batch is None:
            break
        for line in batch:
            f = line.rstrip("\r\n").split(",")
            seq = int(f[0]); cid = f[2]; s = slot_of(f[1])
            st = cells.get(cid)
            if st is None:
                st = cells[cid] = CellState()
            rows += 1
            if st.seq[s] >= 0:
                st.dups += 1
            if seq > st.seq[s]:                      # R1: highest ingest_seq wins
                st.seq[s] = seq
                st.dl[s] = int(f[3])
                st.prb[s] = float(f[4]) if f[4] != "" else -1.0
                st.rrc[s] = int(f[5]); st.att[s] = int(f[7])
                st.avail[s] = int(f[8])
    result = {cid: analyse_grid(st, with_grid=True) for cid, st in cells.items()}
    out_q.put((wid, rows, result))


# ------------------------------------------------------------------ main
def load_cells(path):
    with open(path, newline="") as fh:
        return {r["cell_id"]: r for r in csv.DictReader(fh)}


def load_windows(path):
    """Maintenance windows are written in IST; the feed is UTC."""
    wins = {}
    with open(path, newline="") as fh:
        for r in csv.DictReader(fh):
            def to_slot(t):
                dt = datetime.strptime(t, "%Y-%m-%d %H:%M") - IST
                return int((dt.replace(tzinfo=timezone.utc) - EPOCH).total_seconds() // 300)
            wins.setdefault(r["site_id"], []).append(
                (to_slot(r["start_ist"]), to_slot(r["end_ist"]), r["ticket"], r["activity"]))
    return wins


def run_pipeline(kpi, cells_csv, maint_csv, workers):
    cells = load_cells(cells_csv)
    wins = load_windows(maint_csv)
    ctx = mp.get_context("fork" if hasattr(os, "fork") else "spawn")
    qs = [ctx.Queue(QUEUE_DEPTH) for _ in range(workers)]
    out_q = ctx.Queue()
    procs = [ctx.Process(target=worker, args=(i, qs[i], out_q)) for i in range(workers)]
    for p in procs:
        p.start()

    shard_of = {cid: i % workers for i, cid in enumerate(sorted(cells))}
    bufs = [[] for _ in range(workers)]
    t0 = time.perf_counter()
    n_lines = 0
    with open(kpi, "r", newline="") as fh:          # streamed, never fully loaded
        next(fh)                                    # header
        for line in fh:
            n_lines += 1
            cid = line.split(",", 3)[2]
            w = shard_of[cid]
            b = bufs[w]
            b.append(line)
            if len(b) >= BATCH:
                qs[w].put(b)                        # blocks when worker is behind
                bufs[w] = []
    for w in range(workers):
        if bufs[w]:
            qs[w].put(bufs[w])
        qs[w].put(None)
    results, rows_total = {}, 0
    for _ in range(workers):
        wid, rows, res = out_q.get()
        rows_total += rows
        results.update(res)
    for p in procs:
        p.join()
    elapsed = time.perf_counter() - t0
    return cells, wins, results, n_lines, elapsed


def merge_intervals(iv):
    iv = sorted(iv)
    out = []
    for s, e, cs in iv:                             # [s, e) ; touching != overlapping
        if out and s < out[-1][1]:
            out[-1][1] = max(out[-1][1], e)
            out[-1][2] |= cs
        else:
            out.append([s, e, set(cs)])
    return out


def build_outputs(cells, wins, results, n_lines, elapsed, workers, min_run=MIN_RUN, extra=None):
    # ---- vendor PRB scale: the data decides, not the page -------------
    vmax, vsum, vn = {}, {}, {}
    for cid, r in results.items():
        v = cells[cid]["vendor"]
        vmax[v] = max(vmax.get(v, 0), r["prb_max"])
        vsum[v] = vsum.get(v, 0) + r["prb_sum"]
        vn[v] = vn.get(v, 0) + r["prb_n"]
    scale = {v: (100.0 if vmax[v] <= 1.0 else 1.0) for v in vmax}
    prb_by_vendor = {v: round(vsum[v] * scale[v] / vn[v], 2) for v in vsum}
    prb_all = round(sum(vsum[v] * scale[v] for v in vsum) / sum(vn.values()), 2)

    # ---- traffic -------------------------------------------------------
    net = [0] * SLOTS
    for r in results.values():
        for s, v in enumerate(r["vol"]):
            net[s] += v
    total = sum(net)
    day_tot = [sum(net[:SLOTS_PER_DAY]), sum(net[SLOTS_PER_DAY:])]
    hourly = [{"hour_utc": iso(h * 12), "hour_ist": ist(h * 12),
               "gb": round(sum(net[h * 12:(h + 1) * 12]) / 1e9, 3)} for h in range(48)]

    # ---- incidents (R5, R6) -------------------------------------------
    by_site = {}
    cell_runs = []
    for cid, r in results.items():
        d = r["down"]; s = 0
        while s < SLOTS:
            if d[s]:
                e = s
                while e + 1 < SLOTS and d[e + 1]:
                    e += 1
                if e - s + 1 >= min_run:
                    by_site.setdefault(cells[cid]["site_id"], []).append((s, e + 1, {cid}))
                    cell_runs.append((cid, s, e))
                s = e + 1
            else:
                s += 1
    incidents = []
    for site, iv in by_site.items():
        for s, e, cs in merge_intervals(iv):
            planned, ticket = False, None
            for ws, we, t, act in wins.get(site, []):
                if s >= ws and e <= we:             # fully inside the window
                    planned, ticket = True, t
            incidents.append({
                "site_id": site, "cells": sorted(cs), "n_cells": len(cs),
                "start_utc": iso(s), "end_utc": iso(e),          # end is exclusive
                "start_ist": ist(s), "end_ist": ist(e),
                "start_slot": s, "end_slot": e, "intervals": e - s,
                "minutes": (e - s) * 5, "planned": planned, "ticket": ticket,
                "vendor": cells[sorted(cs)[0]]["vendor"], "cluster": cells[sorted(cs)[0]]["cluster"]})
    incidents.sort(key=lambda i: (i["start_slot"], i["site_id"]))
    for n, i in enumerate(incidents, 1):
        i["id"] = f"INC-{n:03d}"
    unpl = [i for i in incidents if not i["planned"]]
    plan = [i for i in incidents if i["planned"]]
    # edge-case sensitivity: do touching incidents on a site change the count?
    touching = 0
    for site, iv in by_site.items():
        m = sorted((s, e) for s, e, _ in iv)
        touching += sum(1 for a, b in zip(m, m[1:]) if b[0] == a[1])

    # ---- sleeping cells -------------------------------------------------
    sleeping = []
    for cid, r in results.items():
        for s, e in r["sleep_runs"]:
            base = [r["att"][k - SLOTS_PER_DAY] for k in range(s, e + 1)
                    if r["avail"][k - SLOTS_PER_DAY] > 0]
            sleeping.append({
                "cell_id": cid, "site_id": cells[cid]["site_id"],
                "vendor": cells[cid]["vendor"], "band_mhz": cells[cid]["band_mhz"],
                "start_utc": iso(s), "end_utc": iso(e + 1),
                "start_ist": ist(s), "end_ist": ist(e + 1),
                "start_slot": s, "end_slot": e + 1, "minutes": (e - s + 1) * 5,
                "avg_attempts_yesterday": round(sum(base) / max(1, len(base)), 1),
                "avg_attempts_now": 0.0,
                "avail_pct_in_run": round(100 * sum(r["avail"][k] for k in range(s, e + 1)) /
                                          (300 * (e - s + 1)), 1),
                "bytes_in_run": sum(r["vol"][s:e + 1]),
                "att_day1": r["att"][:SLOTS_PER_DAY], "att_day2": r["att"][SLOTS_PER_DAY:]})
    sleeping.sort(key=lambda x: -x["minutes"])

    # ---- heatmap: one char per (cell, slot) ------------------------------
    inc_slot = {}
    for i in incidents:
        for c in i["cells"]:
            for s in range(i["start_slot"], i["end_slot"]):
                inc_slot[(c, s)] = DOWN_PLANNED if i["planned"] else DOWN_UNPLANNED
    sleep_slot = {(x["cell_id"], s) for x in sleeping for s in range(x["start_slot"], x["end_slot"])}
    order = sorted(cells, key=lambda c: (cells[c]["site_id"], c))
    rows = []
    for cid in order:
        r = results[cid]
        dec = cells[cid]["decommissioned_at"]
        dec_slot = (int((datetime.strptime(dec, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
                        - EPOCH).total_seconds() // 300) if dec else None)
        chars = []
        for s in range(SLOTS):
            a = r["avail"][s]
            if (cid, s) in sleep_slot: c = SLEEP
            elif a < 0: c = DECOM if dec_slot is not None and s >= dec_slot - 1 else MISSING
            elif a == 0: c = inc_slot.get((cid, s), DOWN_BLIP)
            elif a < 300: c = PARTIAL
            else: c = OK
            chars.append(str(c))
        rows.append({"cell_id": cid, "site_id": cells[cid]["site_id"],
                     "vendor": cells[cid]["vendor"], "s": "".join(chars)})

    dup_dropped = sum(r["dups"] for r in results.values())
    kept = sum(r["rows"] for r in results.values())
    decom_missing = sum(1 for row in rows for ch in row["s"] if ch == str(DECOM))
    missing = sum(1 for row in rows for ch in row["s"] if ch == str(MISSING))

    summary = {
        "handover_ref": HANDOVER_REF,
        "rows_read": n_lines, "duplicates_dropped": dup_dropped, "readings_kept": kept,
        "missing_readings": missing, "decommissioned_slots": decom_missing,
        "cells": len(cells),
        "total_traffic_gb": round(total / 1e9, 3),
        "traffic_gb_day1_utc": round(day_tot[0] / 1e9, 3),
        "traffic_gb_day2_utc": round(day_tot[1] / 1e9, 3),
        "incidents_total": len(incidents),
        "incidents_unplanned": len(unpl), "incidents_planned": len(plan),
        "unplanned_downtime_cell_minutes": sum(i["minutes"] * i["n_cells"] for i in unpl),
        "longest_unplanned": (max(unpl, key=lambda i: i["minutes"])["id"] if unpl else None),
        "sites_with_unplanned": len({i["site_id"] for i in unpl}),
        "sleeping_cells": [x["cell_id"] for x in sleeping],
        "avg_prb_pct": prb_all, "avg_prb_pct_by_vendor": prb_by_vendor,
        "prb_scale_applied": scale,
        "touching_incident_pairs": touching,
        "incident_min_intervals": min_run,
        "dictionary_findings": [
            "CHARLIE prb_util is a 0-1 fraction (max %.3f, mean %.3f) while ALPHA/BRAVO are 0-100 percent; "
            "scaled x100 so rule R7 (0-100) holds." % (vmax.get("CHARLIE", 0), vsum["CHARLIE"] / vn["CHARLIE"]),
            "Timestamps in the feed are UTC; maintenance windows are IST (UTC+5:30). Converted before matching "
            "- the converted windows line up with the outages in the data."],
        "perf": {"workers": workers, "seconds": round(elapsed, 3),
                 "rows_per_sec": round(n_lines / elapsed)},
    }
    if extra:
        summary.update(extra)
    return {
        "summary": summary,
        "incidents": {"handover_ref": HANDOVER_REF, "incidents": incidents},
        "sleeping": {"handover_ref": HANDOVER_REF, "suspects": sleeping},
        "traffic": {"handover_ref": HANDOVER_REF, "hourly": hourly,
                    "slot_gb": [round(v / 1e9, 4) for v in net]},
        "heatmap": {"handover_ref": HANDOVER_REF, "slots": SLOTS, "epoch_utc": iso(0),
                    "legend": ["ok", "partial", "brief down (too short to be an incident)", "unplanned incident",
                               "planned incident", "missing row", "decommissioned", "sleeping suspect"],
                    "rows": rows},
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="data")
    ap.add_argument("--out", default="out")
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--min-run", type=int, default=MIN_RUN, help="down intervals in a row that make an incident")
    a = ap.parse_args()
    cells, wins, results, n, el, = run_pipeline(
        os.path.join(a.data, "kpi_5min.csv"), os.path.join(a.data, "cells.csv"),
        os.path.join(a.data, "maintenance.csv"), a.workers)
    outs = build_outputs(cells, wins, results, n, el, a.workers, min_run=a.min_run)
    os.makedirs(a.out, exist_ok=True)
    with open(os.path.join(a.out, "state.pkl"), "wb") as fh:      # checkpoint for apply_late.py
        pickle.dump({"grids": {c: r["grid"] for c, r in results.items()}, "n_lines": n}, fh)
    os.makedirs(a.out, exist_ok=True)
    for name, doc in outs.items():
        assert doc.get("handover_ref") == HANDOVER_REF
        with open(os.path.join(a.out, name + ".json"), "w") as fh:
            json.dump(doc, fh, separators=(",", ":"))
    s = outs["summary"]
    print(json.dumps({k: v for k, v in s.items() if k != "dictionary_findings"}, indent=2))


if __name__ == "__main__":
    main()
