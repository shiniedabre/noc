# Beginner guide - what to do, in order

## 0. The big picture (2 minutes)
480 antennas ("cells") each send one row of numbers every 5 minutes. 48 hours = 576 rows per cell. The file is messy
on purpose: some rows come twice, some never come. Your job: clean it, add up traffic, find outages, find cells that
say "I'm fine" but serve nobody. Then show it on a web page.

## 1. Set up (5 minutes)
1. Install Python 3.9+ (python.org). Check: `python --version`.
2. Make a folder, put these files in it: `pipeline.py server.py bench.py console/index.html` and a `data/` folder
   holding `kpi_5min.csv cells.csv maintenance.csv`.
3. `git init` then `git add .` then `git commit -m "first commit"`. The brief wants a commit at least every 30 minutes - set a phone alarm.

## 2. Run it (1 minute)
`python pipeline.py --workers 4` - prints the numbers and writes `out/*.json` plus the checkpoint in `out/state.pkl`.
`python apply_late.py --late data/kpi_late.csv` - applies late rows to that checkpoint and refreshes the output JSON.
Run the late-row pass once after generating a fresh checkpoint.
`python server.py` - open http://localhost:8000.

## 3. Understand each rule by hand (the interview will test this)
- **Duplicates (R1):** the same cell+time can appear twice. Keep the one with the bigger `ingest_seq`. Why a
  dictionary/grid keyed by time slot: the second arrival just overwrites the first if its seq is higher.
- **Traffic (R3):** `dl_bytes_total` is an odometer. Trip distance = this reading - last reading. If the number goes
  *down*, the odometer was reset: the new reading is the trip. Example: 100 -> 160 -> 30 gives 60, then 30.
- **Down (R4):** only `avail_sec == 0`. A row that is absent is *not* down.
- **Incident (R5):** three or more consecutive down rows on one cell. Cells of the same site whose down-times overlap
  are one incident (a tower power cut takes all 3 cells at once).
- **Planned (R6):** the incident must sit entirely inside that site's maintenance window.
- **Time zone trap:** data is UTC, windows are IST. IST = UTC + 5:30. Subtract 5:30 from the window to get UTC.
- **PRB:** CHARLIE reports 0-1 instead of 0-100, multiply by 100. Empty values are skipped in the average.

## 4. How the sleeping cells are found
Ask: "is the cell silent now, though it was busy at this same time yesterday?" Silent = available, 0 users, 0 call
attempts. Comparing with *yesterday* is what stops night-time lulls being flagged. Require 2 hours in a row so a
random quiet minute does not count.

## 5. How the pipeline "streams"
`for line in file` reads one line at a time (never `read()` the whole file). The reader hands batches to worker
processes through queues. Each worker only owns certain cells. That is the "more than one worker" requirement.

## 6. Before you submit
- Paste your receipt on README line 1. Fill in your own 1-worker / 4-worker numbers (`python bench.py`).
- Check README claims against the dictionary page (see "what is wrong in the data dictionary").
- Push to a **public** GitHub repo, then submit link + receipt in the form.
- Test it from a fresh folder by following only the README.

## 7. Practising for the interview
Be able to explain: why a missing row is not down; how a counter reset is detected; why queues are bounded; why
cells are sharded by id; why the sleeping-cell rule compares with yesterday. Try changing a threshold
(`SLEEP_MIN_RUN` at top of pipeline.py) and re-run - that is the kind of live change they ask for.

## 8. The locked "Change request"
The late-row pass updates the saved cell grids, retaining the row with the highest `ingest_seq` for each cell and
interval, then recomputes the outputs. The incident threshold is three consecutive down intervals (15 minutes).
Every JSON your API returns must still carry `"handover_ref": "NOC-4087"`.
