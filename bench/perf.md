# YogaDB vs TreeDB: rerun of the audit's million-key comparison

Date: 2026-12-10. This run uses the latest local YogaDB: `bench/go.mod` has
`replace github.com/glycerine/yogadb => ..`, so it includes commits `3456827`
(in-place Get on cache miss) and `bc882df` (buffered VLOG, no dedup read on
overwrites of flushed keys).

Harness: `bench/audit_compare_test.go`. It's opt-in:

    cd bench
    AUDIT_COMPARE=1 go test -run TestAuditCompare -v -timeout 60m
    # AUDIT_SETS=kk1m,json1m,kk2m picks datasets (default: all)
    AUDIT_COMPARE=1 go test -run TestAuditCompareIncompressibleRandomLargeValues -v -timeout 60m

These are single runs on this machine. The audit's own harness isn't in the
repo, so absolute numbers won't match its table, but every engine ran the
same workload.

How each column is measured:

- **Insert:** load all keys in 10k batches, then Sync (YogaDB) or Checkpoint (TreeDB).
- **Disk Pre → Post:** directory size before and after compaction.
- **Compact:** YogaDB runs `VacuumKV` + `VacuumVLOG`. TreeDB runs `CompactStorage`.
- **ScanCnt:** a full iteration that reads keys only.
- **ScanKV:** a full iteration that reads keys and values.
- **RandGet:** 100k Gets of existing keys in pseudo-random order.
- **OnlinePut:** 100k single-key overwrites with a new value of the same size.
- **TreeDB profiles:** `fast` and `wal_on_fast`, each with its default compression.

The tables in this first part are the original rerun, before `922e029` and
`7005d0d`. The update section after them has the current numbers.

## 1M keys × 21B/21B

| Engine / Mode | Insert | Disk Pre → Post | Compact | ScanCnt | ScanKV | RandGet | OnlinePut |
|---|---|---|---|---|---|---|---|
| YogaDB bulk-then-AllowReads | 645ms | 35.1M → 35.1M | 446ms | 166 ns | 146 ns | 3.64µs | 3.44µs |
| YogaDB online RW nofsync | 2.06s | 37.3M → 36.3M | 494ms | 188 ns | 225 ns | **2.24µs** | 3.26µs |
| TreeDB fast | 1.74s | 54.4M → 37.6M | 1.53s | 79 ns | 91 ns | 4.40µs | 847ns |
| TreeDB wal_on_fast | 1.35s | 54.4M → 42.3M | 1.34s | 65 ns | 108 ns | 2.80µs | 1.12µs |

## 1M keys × 21B/256B JSON

| Engine / Mode | Insert | Disk Pre → Post | Compact | ScanCnt | ScanKV | RandGet | OnlinePut |
|---|---|---|---|---|---|---|---|
| YogaDB bulk-then-AllowReads | 2.29s | 348.9M → 348.9M | 414ms | 170 ns | 1607 ns | 3.44µs | 3.76µs |
| YogaDB online RW nofsync | 3.73s | 378.0M → 349.7M | 534ms | 137 ns | 1589 ns | **3.31µs** | 3.46µs |
| TreeDB fast | 2.70s | 85.5M → 67.0M | 5.08s | 253 ns | 225 ns | 13.97µs | 800ns |
| TreeDB wal_on_fast | 2.05s | 85.4M → 81.2M | 4.82s | 340 ns | 370 ns | 7.21µs | 1.65µs |

## 2M keys × 21B/21B

| Engine / Mode | Insert | Disk Pre → Post | Compact | ScanCnt | ScanKV | RandGet | OnlinePut |
|---|---|---|---|---|---|---|---|
| YogaDB bulk-then-AllowReads | 1.17s | 70.2M → 70.2M | 701ms | 135 ns | 141 ns | 4.67µs | 4.25µs |
| YogaDB online RW nofsync | 5.35s | 145.5M → 73.2M | 936ms | 206 ns | 177 ns | **2.88µs** | 3.53µs |
| TreeDB fast | 3.19s | 95.5M → 69.9M | 3.48s | 88 ns | 105 ns | 8.81µs | 759ns |
| TreeDB wal_on_fast | 2.95s | 95.5M → 80.2M | 2.81s | 90 ns | 107 ns | 5.69µs | 1.35µs |

## Update: after `922e029` (deferred Put counters) and `7005d0d` (scan readahead)

Same harness and machine, still single runs. In this harness ScanKV runs
after Compact, and YogaDB's Compact (VacuumVLOG) now puts the values in key
order, so the scans below get readahead. A YogaDB that has never been
compacted after a random-order load still scans at about 1.6µs per key.

### 1M keys × 21B/21B

| Engine / Mode | Insert | Disk Pre → Post | Compact | ScanCnt | ScanKV | RandGet | OnlinePut |
|---|---|---|---|---|---|---|---|
| YogaDB bulk-then-AllowReads | 706ms | 35.1M → 35.1M | 437ms | 129 ns | 129 ns | 3.70µs | 1.27µs |
| YogaDB online RW nofsync | 2.10s | 42.5M → 36.4M | 543ms | 201 ns | 207 ns | **2.19µs** | 1.41µs |
| TreeDB fast | 1.70s | 54.4M → 37.6M | 1.45s | 72 ns | 95 ns | 4.34µs | 774ns |
| TreeDB wal_on_fast | 1.28s | 54.4M → 42.3M | 1.46s | 53 ns | 79 ns | 2.52µs | 947ns |

### 1M keys × 21B/256B JSON

| Engine / Mode | Insert | Disk Pre → Post | Compact | ScanCnt | ScanKV | RandGet | OnlinePut |
|---|---|---|---|---|---|---|---|
| YogaDB bulk-then-AllowReads | 2.10s | 348.9M → 354.9M | 2.73s | 206 ns | 731 ns | 3.43µs | 1.85µs |
| YogaDB online RW nofsync | 3.35s | 367.3M → 356.1M | 2.89s | 136 ns | 797 ns | **3.39µs** | 1.97µs |
| TreeDB fast | 2.68s | 85.5M → 67.0M | 5.01s | 236 ns | 347 ns | 15.31µs | 885ns |
| TreeDB wal_on_fast | 1.99s | 85.4M → 81.2M | 4.90s | 322 ns | 348 ns | 6.81µs | 1.39µs |

### 1M keys × 21B/256B incompressible random (new)

Values are uniformly random bytes (seeded ChaCha8), and the overwrites use
fresh random bytes. The raw data is 1M × (21 + 256) B ≈ 264 MiB.

| Engine / Mode | Insert | Disk Pre → Post | Compact | ScanCnt | ScanKV | RandGet | OnlinePut |
|---|---|---|---|---|---|---|---|
| YogaDB bulk-then-AllowReads | 2.04s | 348.9M → 354.9M | 2.93s | 164 ns | 786 ns | 5.12µs | 2.65µs |
| YogaDB online RW nofsync | 2.93s | 361.4M → 356.1M | 3.00s | 156 ns | 744 ns | **3.34µs** | 2.19µs |
| TreeDB fast | 2.45s | 305.8M → 286.0M | 3.35s | 166 ns | 199 ns | 7.77µs | 813ns |
| TreeDB wal_on_fast | 1.78s | 305.3M → 288.6M | 2.96s | 183 ns | 209 ns | 4.81µs | 1.41µs |

What the random set shows (this is not quite what we expected):

- **TreeDB's always-on compaction costs little here.** Its Compact time and
  Insert time on random values are close to YogaDB's (3.0–3.3s vs 2.9–3.0s;
  1.8–2.5s vs 2.0–2.9s), and lower than its own JSON numbers (about 5s), since
  there's nothing for the compressor to work on. Compressing incompressible
  data didn't show up as a visible penalty in this workload.
- **TreeDB is still about 20% smaller on disk without compression** (286–289M
  vs 355–356M). So compression explains most of the JSON size gap, but not
  all of it. YogaDB's extra ~70 MiB is mostly per-value overhead: each VLOG
  entry carries a 56-byte header (CRCs, HLC, length, blake3), which is about
  53 MiB for 1M values, plus the KV pages that hold the keys and VPtrs.
  TreeDB sits close to the raw 264 MiB.
- **Random Get stays YogaDB's** (3.3µs vs 4.8–7.8µs). Online Put and
  key+value scan stay TreeDB's.

## Where things stand now

| Area | Now |
|---|---|
| Online Put | **TreeDB still ahead, but the gap is much smaller.** 21B: 1.27–1.41µs (was 3.3–3.4µs) vs 0.77–0.95µs. 256B: 1.85–2.65µs (was 3.5–3.8µs) vs 0.81–1.41µs. |
| Key+value scan, 256B | **TreeDB still ahead, about 2–4×**: 731–797 ns (was 1.6µs) vs 199–348 ns. This needs a compacted, key-ordered VLOG. |
| Compaction speed | **Even on 256B values, YogaDB still ahead at 21B.** VacuumVLOG now rewrites a random-order VLOG once to put it in key order, so 256B Compact went from about 0.5s to 2.7–3.0s (TreeDB: 3.0–5.0s). A second Compact is a no-op. 21B: 0.44–0.54s vs 1.45s. |
| Random Get | **YogaDB ahead in every dataset.** |
| Disk, 21B values | **YogaDB ahead or equal.** |
| Disk, 256B JSON | **TreeDB about 4–5× smaller**, mostly from compression (skipped by design). |
| Disk, 256B random | **TreeDB about 20% smaller**, from YogaDB's per-value VLOG header and KV-page overhead. |
| Insert | Mixed, about the same as before. |

## What's behind the gaps TreeDB still has

- **Online Put (about 1.5–2.5× behind).** Put no longer reads FlexSpace. The
  remaining cost wasn't profiled in this round. Likely candidates are the
  MEMWAL append, the memtable insert, and, for large values, the VLOG append
  with its blake3 hash.
- **Key+value scan (2–4× behind on 256B).** Each value is still copied out of
  the readahead buffer and checked with CRCs plus blake3. That verification
  runs on every value of every scan.
- **Per-value VLOG overhead (56 B).** This dominates the disk gap on
  incompressible values.

## OnlinePut at 1M+ writes (harness change)

OnlinePut now does at least 1M single-key overwrites (2M on the 2M-key set),
so every key is overwritten once. The timing includes a final `Sync` (YogaDB)
or `Checkpoint` (TreeDB), so writes still buffered at the end are paid for.
"Disk after Puts" is the directory size after that phase, without compaction.

| OnlinePut / Disk after Puts | YogaDB bulk | YogaDB online | TreeDB fast | TreeDB wal_on_fast |
|---|---|---|---|---|
| 1M × 21B | 4.31µs / 70M | 4.34µs / 75M | 2.93µs / 100M | 2.47µs / 105M |
| 1M × 256B JSON | 5.08µs / 731M | 5.93µs / 721M | 5.51µs / 219M | 3.30µs / 233M |
| 2M × 21B | 5.42µs / 250M | 4.80µs / 148M | 2.75µs / 195M | 2.65µs / 206M |
| 1M × 256B random | 5.33µs / 730M | 5.00µs / 719M | 4.74µs / 726M | 3.50µs / 728M |

At this scale YogaDB is about 1.4–2× behind TreeDB `wal_on_fast`.

## Profile: 1M overwrites after a 1M-key load (wall time vs CPU time)

Scratch harness `bench/zz_put_profile_test.go` (`PUT_PROFILE=1 PUT_VSIZE=256|21`).

| Value size | Engine | Wall per Put (incl. sync) | CPU time | CPU use |
|---|---|---|---|---|
| 256B random | YogaDB | 4.87µs | 5.06s | 104% |
| 256B random | TreeDB fast | 5.05µs | 8.88s | 176% |
| 256B random | TreeDB wal_on_fast | 3.34µs | 7.20s | 216% |
| 21B | YogaDB | 3.64µs | 4.04s | 111% |
| 21B | TreeDB fast | 2.57µs | 4.06s | 158% |
| 21B | TreeDB wal_on_fast | 2.48µs | 4.21s | 170% |

TreeDB wins on wall time by running its flush/apply work on 1.6–2.2 cores
(`zipper.ApplyWorkerPool`, flush lanes). In CPU time YogaDB is equal at 21B
and uses 30–43% less at 256B. TreeDB spends 0.7–1.4s of CPU on lz4
compression of the incompressible values; that is the cost of always-on
compression, and it is hidden by the parallelism.

YogaDB's CPU, 256B / 21B:

- Deferred key-counter resolution (`resolvePendingKeyStatesLocked`, a
  `sort.Slice` of pending keys plus page lookups): 1.04s / 1.10s.
- Pending-list appends (`deferKeyState`, growslice of ~150-byte entries):
  0.35s / 0.41s.
- Memtable index sort at flush (`keyStable.ensureSorted`, `sort.Sort`
  through `sort.Interface`): 0.54s / 0.65s.
- blake3 of each large value on Put: 0.45s / none.
- Page encode and dirty-page flush: about 0.46s / 0.27s.

## After moving the counter correction into the flush merge and the faster memtable sort, vs TreeDB main

TreeDB is now gomap main `6c7a2ba21` (via the `replace` line in
`bench/go.mod`), not v0.6.1. YogaDB includes the deferred-count fold in
the flush merge and the prefix-keyed memtable sort. OnlinePut is 1M+
overwrites including the final sync. Single runs.

### 1M keys × 21B/21B

| Engine / Mode | Insert | Disk Pre → Post | Compact | ScanCnt | ScanKV | RandGet | OnlinePut | Disk after Puts |
|---|---|---|---|---|---|---|---|---|
| YogaDB bulk-then-AllowReads | 659ms | 35.1M → 35.1M | 459ms | 157 ns | 152 ns | 3.20µs | 2.04µs | 69.7M |
| YogaDB online RW nofsync | 1.50s | 37.6M → 36.3M | 533ms | 167 ns | 209 ns | **2.55µs** | **1.85µs** | 75.1M |
| TreeDB fast | 1.78s | 50.6M → 37.4M | 575ms | 117 ns | 150 ns | 9.67µs | 3.00µs | 98.5M |
| TreeDB wal_on_fast | 1.88s | 54.6M → 41.4M | 567ms | 138 ns | 122 ns | 9.83µs | 4.69µs | 102.5M |

### 1M keys × 21B/256B JSON

| Engine / Mode | Insert | Disk Pre → Post | Compact | ScanCnt | ScanKV | RandGet | OnlinePut | Disk after Puts |
|---|---|---|---|---|---|---|---|---|
| YogaDB bulk-then-AllowReads | 2.09s | 348.8M → 354.9M | 2.78s | 112 ns | 805 ns | **3.47µs** | 3.19µs | 712.1M |
| YogaDB online RW nofsync | 2.64s | 361.4M → 356.1M | 2.83s | 139 ns | 809 ns | 3.54µs | **2.64µs** | 708.0M |
| TreeDB fast | 2.59s | 78.4M → 73.7M | 937ms | 261 ns | 285 ns | 9.52µs | 4.08µs | 189.3M |
| TreeDB wal_on_fast | 3.20s | 82.4M → 77.7M | 794ms | 228 ns | 259 ns | 9.08µs | 6.86µs | 193.3M |

### 2M keys × 21B/21B

| Engine / Mode | Insert | Disk Pre → Post | Compact | ScanCnt | ScanKV | RandGet | OnlinePut | Disk after Puts |
|---|---|---|---|---|---|---|---|---|
| YogaDB bulk-then-AllowReads | 1.26s | 70.2M → 70.2M | 801ms | 137 ns | 138 ns | 4.96µs | 2.20µs | 131.4M |
| YogaDB online RW nofsync | 3.75s | 144.7M → 73.1M | 967ms | 180 ns | 193 ns | **2.62µs** | **1.95µs** | 148.1M |
| TreeDB fast | 3.86s | 88.5M → 76.7M | 625ms | 96 ns | 126 ns | 11.93µs | 3.10µs | 197.2M |
| TreeDB wal_on_fast | 4.36s | 92.6M → 80.5M | 455ms | 123 ns | 114 ns | 9.56µs | 5.05µs | 201.2M |

### 1M keys × 21B/256B incompressible random

| Engine / Mode | Insert | Disk Pre → Post | Compact | ScanCnt | ScanKV | RandGet | OnlinePut | Disk after Puts |
|---|---|---|---|---|---|---|---|---|
| YogaDB bulk-then-AllowReads | 1.72s | 348.7M → 354.9M | 2.73s | 161 ns | 718 ns | **3.50µs** | 3.20µs | 704.5M |
| YogaDB online RW nofsync | 3.09s | 380.5M → 356.1M | 3.08s | 139 ns | 835 ns | 4.15µs | **2.95µs** | 694.7M |
| TreeDB fast | 2.39s | 297.8M → 280.6M | 1.16s | 431 ns | 382 ns | 9.47µs | 4.39µs | 723.7M |
| TreeDB wal_on_fast | 3.06s | 301.8M → 284.6M | 901ms | 366 ns | 351 ns | 8.29µs | 7.01µs | 727.7M |

### Where things stand

| Area | Now |
|---|---|
| Online Put (1M+ overwrites incl. sync) | **YogaDB ahead in every dataset**: 1.85–3.20µs vs 3.00–7.01µs. |
| Random Get | **YogaDB ahead**, 2.5–5.0µs vs 8.3–11.9µs. TreeDB main is slower here than v0.6.1 was (2.4–15µs). |
| Disk after a full overwrite, 21B | **YogaDB smaller**: 70–148M vs 98–201M. |
| Insert | YogaDB's bulk load fastest everywhere; online load mixed. |
| Compaction | **TreeDB main ahead on 256B** (0.8–1.2s vs 2.7–3.1s). It got much faster since v0.6.1 (was 3–5s). YogaDB's 256B compaction includes the one-time rewrite into key order for scan readahead. 21B is close (0.46–0.97s vs 0.46–0.63s). |
| Key+value scan, 256B | **TreeDB ahead, about 2–3×** (259–382 ns vs 718–835 ns). |
| Keys-only scan | TreeDB slightly ahead at 21B; YogaDB ahead at 256B. |
| Disk, 256B | **TreeDB smaller**: about 4.7× on JSON (compression) and about 20% on random values (YogaDB's 56-byte VLOG header per value). |

## VacuumVLOG no longer rewrites a garbage-free VLOG just to put it in key order

VacuumVLOG on a garbage-free VLOG is a no-op again. Values go into key order
(for scan readahead) only when a rewrite is needed to reclaim garbage
anyway. The benchmark loads distinct keys with no overwrites before Compact,
so Compact is now a no-op for YogaDB, and ScanKV runs on the insertion-order
VLOG (one read per value). The 256B sets, vs TreeDB main `6c7a2ba21`:

### 1M keys × 21B/256B JSON

| Engine / Mode | Insert | Disk Pre → Post | Compact | ScanCnt | ScanKV | RandGet | OnlinePut | Disk after Puts |
|---|---|---|---|---|---|---|---|---|
| YogaDB bulk-then-AllowReads | 2.18s | 348.9M → 348.9M | **439ms** | 268 ns | 1556 ns | 3.46µs | 2.91µs | 668.1M |
| YogaDB online RW nofsync | 2.67s | 354.0M → 349.6M | 460ms | 257 ns | 1565 ns | 3.56µs | 2.99µs | 721.2M |
| TreeDB fast | 2.39s | 78.4M → 73.7M | 1.03s | 266 ns | 235 ns | 9.08µs | 4.00µs | 189.3M |
| TreeDB wal_on_fast | 3.54s | 133.8M → 54.3M | 2.82s | 442 ns | 422 ns | 39.15µs | 7.74µs | 175.6M |

### 1M keys × 21B/256B incompressible random

| Engine / Mode | Insert | Disk Pre → Post | Compact | ScanCnt | ScanKV | RandGet | OnlinePut | Disk after Puts |
|---|---|---|---|---|---|---|---|---|
| YogaDB bulk-then-AllowReads | 1.72s | 348.8M → 348.8M | **404ms** | 207 ns | 1491 ns | 3.50µs | 3.15µs | 693.5M |
| YogaDB online RW nofsync | 2.69s | 354.1M → 349.6M | 503ms | 168 ns | 1555 ns | 3.28µs | 2.65µs | 717.1M |
| TreeDB fast | 2.54s | 297.8M → 280.6M | 1.08s | 350 ns | 384 ns | 11.47µs | 3.92µs | 723.7M |
| TreeDB wal_on_fast | 3.10s | 301.8M → 284.6M | 783ms | 329 ns | 351 ns | 8.71µs | 6.74µs | 727.7M |

- **Compaction (256B):** YogaDB 0.40–0.50s (was 2.7–3.1s) vs TreeDB 0.78–2.82s.
  YogaDB is now ahead.
- **Key+value scan (256B):** back to about 1.5µs per key (was 0.72–0.84µs
  with the reorder), vs TreeDB 235–422 ns. This is the cost of the trade:
  readahead only helps after a VacuumVLOG that had garbage to reclaim.
- The TreeDB `wal_on_fast` JSON row (RandGet 39µs, Compact 2.8s, Disk Pre
  133.8M) is out of line with the earlier run (9.1µs, 0.79s, 82.4M). These
  are single runs; rerun before reading much into it.
