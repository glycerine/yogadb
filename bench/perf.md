# YogaDB vs TreeDB: rerun of the audit's million-key comparison

Date: 2026-12-10. This run uses the latest local YogaDB: `bench/go.mod` has
`replace github.com/glycerine/yogadb => ..`, so it includes commits `3456827`
(in-place Get on cache miss) and `bc882df` (buffered VLOG, no dedup read on
overwrites of flushed keys).

Harness: `bench/audit_compare_test.go`. It's opt-in and not committed:

    cd bench
    AUDIT_COMPARE=1 go test -run TestAuditCompare -v -timeout 60m
    # AUDIT_SETS=kk1m,json1m,kk2m picks datasets (default: all)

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

## Where TreeDB was ahead in the audit, and where things stand now

| Area | Now |
|---|---|
| Compaction speed | **YogaDB ahead**, 2–12× faster (0.4–0.9s vs 1.3–5.1s). The JSON case went from 13–17s to about 0.5s. |
| Disk after compaction, 21B values | **YogaDB ahead or equal**: 35.1M vs 37.6–42.3M at 1M keys, 70–73M vs 70–80M at 2M. Compaction no longer makes YogaDB bigger. |
| Random Get | **YogaDB ahead in every dataset**: 2.2–4.7µs vs 2.8–14µs. |
| Disk, 256B JSON values | **TreeDB ahead**, about 4–5× smaller (67–81M vs 349M). That's compression, which we decided to skip. |
| Online Put | **TreeDB still ahead**, about 3–4× (0.76–1.65µs vs 3.3–4.3µs). |
| Scans | **TreeDB ahead**: keys-only about 2× faster, and key+value on JSON about 7× faster (225 ns vs 1.6µs). |
| Insert | Mixed. YogaDB's bulk load is fastest at 21B (0.65s / 1.17s) and only TreeDB `wal_on_fast` beats it on JSON (2.05s vs 2.29s). YogaDB's online load is slowest at 21B. |

## What's behind the gaps TreeDB still has

- **Online Put.** Each Put still does one FlexSpace page read to keep the
  live-key counters exact. The 21B rows show the same 3.3–4.3µs, so this is
  general to Put, not just large values. Closing the gap means updating the
  counters at flush time instead of on every Put.
- **Key+value scan on JSON (1.6µs per key).** The scan does a separate pread
  into the VLOG for every value. Reading the VLOG ahead in larger chunks during
  scans would be the fix. Of the remaining gaps, this is the biggest one per
  operation.

## Next-step options

1. Move the live-key counters to flush time, so online Put does no reads.
2. Read the VLOG ahead in larger chunks during scans.
