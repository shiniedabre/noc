RECEIPT: 241255
DGP1.eyJ2IjoxLCJyIjoiMjQxMjU1IiwibiI6IlNoaW5pZSBKb3NlcGggRGFicmUiLCJzIjoxNzk3MjI3MTg0MTE4LCJhIjp7ImExIjoiMjcxODE0IiwiYTIiOiI1ODY4MC4xNSIsImEzIjoiMjIiLCJhNCI6IjQyLjAwIiwiYTUiOiJNSDI1NTMtMSwgTUgzNTg5LTIsIE1INTUyMS0yLCBNSDY2MjAtMiwgTUg4MTU5LTIiLCJhNiI6IjU4Njg5LjgzIiwiYTciOiIyMCJ9LCJ0Ijp7ImExIjpbNDA3NTk5Miw0MDc1OTkyXSwiYTIiOls0MDkyNjg5LDQwOTI2ODldLCJhMyI6WzQxMDI5OTIsNDEwMzE4Ml0sImE0IjpbNDEwNzI3OCw0MTA4NzUzXSwiYTUiOls0MTM1NDE5LDQxMzU0MTldLCJhNiI6WzcyNjUzOTQsNzI2NTM5NF0sImE3IjpbNzI4NDY2Niw3Mjg0NjY2XX0sImNyIjo3MTAzOTAwLCJnIjo5MDI4ODQxfQ.167m57w

# Night shift handover (ref NOC-4087)

Streaming pipeline + detection + web console for the 480-cell network exercise.
Python 3.9+ standard library only - nothing to install.

## How to run
```
# put kpi_5min.csv, cells.csv, maintenance.csv in ./data
python pipeline.py --workers 4     # ~1 second; writes out/*.json
python apply_late.py --late data/kpi_late.csv  # apply late rows to that checkpoint
python server.py                   # open http://localhost:8000  (no login)
python bench.py                    # rows/sec with 1 and 4 workers
```

## What I found
| | |
|---|---|
| Rows read / duplicates dropped / readings kept | 277,349 / 5,457 / 271,892 (includes 102 late rows) |
| Missing readings (not outages) | 1,953 (+2,635 slots after decommissioning) |
| Total downlink traffic (48 h) | 58,689.833 GB (day 1: 29,538.764 / day 2: 29,151.069, UTC days) |
| Incidents | 26 = 20 unplanned + 6 planned |
| Unplanned downtime | 1,730 cell-minutes; longest INC-003 |
| Sleeping cells | MH6620-2, MH2553-1, MH3589-2, MH5521-2, MH8159-2 |
| Average PRB | 42.0 % (ALPHA 42.10, BRAVO 41.92, CHARLIE 41.83) |

BRAVO is 52 of 160 sites but has 14 of the 22 unplanned incidents - worth a look, I did not investigate the cause.
Four tickets (MH6725, MH3975, MH7521, MH3955) have no outage in the data at all.

## What is wrong in the data dictionary
- **CHARLIE `prb_util` is a 0-1 fraction** (max 0.995, mean 0.42), ALPHA/BRAVO are 0-100 %. Left alone, CHARLIE
  cells would look empty and the network average would be wrong (34 % instead of 42 %). The pipeline decides this
  from the data (vendor max <= 1.0 => multiply by 100) instead of hard-coding it.
- Time zones: the feed is UTC, maintenance windows are IST (UTC+5:30). Converted before matching; the converted
  windows line up with the outages (e.g. MH9989 down 03:35-04:25 IST inside 03:00-05:00).
- Honesty note: I worked from the brief and the CSVs, not the dictionary table itself. Check the two points above
  against the dictionary line that you see on the page.

## Method (short)
- R1 dedupe: per (cell, interval) keep the highest `ingest_seq` (2,189 duplicate pairs had different counters).
- R3 traffic: difference to the cell's previous *present* reading; lower value = restart, so volume = the reading;
  first reading = 0.
- R4/R5: down = `avail_sec == 0` only; a missing row breaks a run. Incident = >= 3 consecutive down intervals on a
  cell; cell incidents on the same site that overlap in time are merged (touching is not overlapping - checked, no
  such pairs exist, so it makes no difference here). End time shown is exclusive.
- R6: planned only if the whole incident lies inside a window of that site. (Counting "start inside" gives the same 6.)
- Sleeping cells (my own method): day-2 interval with `avail_sec > 0`, `rrc_conn = 0`, `call_attempts = 0`, where the
  same cell averaged >= 3 attempts +/-30 min around the same time yesterday (outage/missing slots ignored); runs of
  >= 24 intervals (2 h). Result separates cleanly: 5 runs of 36-56 intervals, everything else <= 13.
  Cells that are quiet at the same hours every day are not flagged.

## Pipeline design
The reader streams the CSV one line at a time and sends batches (4,000 lines) to N worker processes, routed by cell
so one cell always goes to the same worker. Queues are bounded, so the reader waits if workers fall behind. Each
worker keeps one fixed-size grid per cell (576 slots), not the file - memory is cells x intervals regardless of
file size or duplicates. Workers return per-cell results; the main process merges sites/incidents.

## What I cut
No true live mode (the file is replayed as fast as possible; a real feed would finalise a slot 2 h after its interval,
rule R2). No tests beyond a second, independent pandas implementation that I used to cross-check traffic, incident and
planned counts (all matched). No auth, no persistence - the API serves the JSON files in `out/`.

The late-row pass loads the saved `out/state.pkl`, applies `data/kpi_late.csv` using the same highest-`ingest_seq`
rule, then recomputes results from the updated grids without rereading the full KPI feed. Run it once after generating
the initial pipeline checkpoint.

## Throughput (this machine: 12 CPU cores, Python 3.11, Windows, best of 3)
| workers | rows/second |
|---|---|
| 1 | 145,881 |
| 4 | 320,969 |
4 workers is about 2.2x faster than 1, not 4x. A single reader process has to read every line and hand it to the workers, and passing data between processes costs time on Windows, so the reader becomes the limit before the workers do.

## API (every JSON document has `"handover_ref": "NOC-4087"`)
`/api/summary` `/api/incidents` `/api/sleeping` `/api/traffic` `/api/heatmap` `/api/health`


## Change request
- Late rows: the first run saves a checkpoint of each cell's 576-slot grid (out/state.pkl).
  `python apply_late.py --late data/kpi_late.csv` streams only the late rows into it,
  applies R1 (highest ingest_seq wins), and recomputes. kpi_5min.csv is not re-read.
  102 late rows: 78 gap fills, 24 replacements.
- New rule: an incident needs 3 down intervals in a row (MIN_RUN in pipeline.py, or --min-run).
- Result: clean readings 271,892; total traffic 58,689.83 GB; unplanned incidents 20
  (22 before the change: the late rows add one new outage at MH5611, and the 3-interval
  rule removes three short ones).
- Checked: the checkpoint method gives exactly the same output as a full re-run on the
  combined file, and an independent pandas calculation agrees.