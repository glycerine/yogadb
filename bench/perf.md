# YogaDB vs TreeDB: million-key comparison

Date: 2026-12-10.

- **YogaDB:** v0.22.5 (`0802d41`), through `replace github.com/glycerine/yogadb => ..` in `bench/go.mod`.
- **TreeDB:** gomap `af3da6642` (main), through `replace github.com/snissn/gomap => /home/jaten/go/src/github.com/snissn/gomap`.

These are single runs on one machine (48 CPUs), so differences of 10–20%
between rows can be noise. Every engine ran the same workload.

## How to run

    cd bench
    AUDIT_COMPARE=1 go test -run TestAuditCompare -v -timeout 90m
    # AUDIT_SETS=kk1m,json1m,kk2m picks datasets for TestAuditCompare (default: all).
    # TestAuditCompareIncompressibleRandomLargeValues (matched by the -run
    # pattern above) runs the random-value set.

Harness: `bench/audit_compare_test.go`.

How each column is measured:

- **Insert:** load all keys in 10k batches, then Sync (YogaDB) or Checkpoint (TreeDB).
- **Disk Pre → Post:** directory size before and after compaction.
- **Compact:** YogaDB runs `VacuumKV` + `VacuumVLOG`. TreeDB runs `CompactStorage`.
- **ScanCnt:** a full iteration that reads keys only.
- **ScanKV:** a full iteration that reads keys and values.
- **RandGet:** 100k Gets of existing keys in pseudo-random order.
- **OnlinePut:** max(1M, key count) single-key overwrites, each key once, with
  a new value of the same size, timed through a final Sync (YogaDB) or
  Checkpoint (TreeDB) so buffered work is paid for.
- **Disk after Puts:** directory size after the OnlinePut phase, without compaction.
- **YogaDB modes:** `bulk-then-AllowReads` loads before calling AllowReads.
  `online RW nofsync` calls AllowReads first. Both use `OmitMemWalFsync`.
- **TreeDB profiles:** `fast` (no WAL) and `wal_on_fast` (WAL on, relaxed
  durability), each with its default compression. `wal_on_fast` is the
  closer match to YogaDB, which writes its MEMWAL but doesn't fsync here.

## Results

### 1M keys × 21B keys / 21B values

OLD:

| Engine / Mode | Insert | Disk Pre → Post | Compact | ScanCnt | ScanKV | RandGet | OnlinePut | Disk after Puts |
|---|---|---|---|---|---|---|---|---|
| YogaDB bulk-then-AllowReads | **702ms** | 35.1M → 35.1M | **457ms** | 179 ns | 148 ns | 3.44µs | 2.13µs | **69.7M** |
| YogaDB online RW nofsync | 1.51s | 40.1M → 36.3M | 479ms | 178 ns | 164 ns | **2.50µs** | **1.84µs** | 74.9M |
| TreeDB fast | 1.81s | 50.6M → 37.4M | 581ms | **129 ns** | **122 ns** | 7.93µs | 2.86µs | 98.5M |
| TreeDB wal_on_fast | 2.10s | 54.6M → 41.4M | 545ms | 135 ns | **122 ns** | 10.30µs | 4.83µs | 102.5M |

AFTER LOCKING REDO: v0.22.10

| Engine / Mode | Insert | Disk Pre -> Post | Compact | ScanCnt | ScanKV | RandGet | OnlinePut | Disk after Puts |
|---|---|---|---|---|---|---|---|---|
| YogaDB bulk-then-AllowReads | 196ms | 35.06M -> 35.06M | 174ms | 49.9 ns | 53.4 ns | 1.553µs | 820ns | 66.13M |
| YogaDB online RW nofsync | 463ms | 36.43M -> 35.84M | 205ms | 61.5 ns | 62.2 ns | 1.081µs | 809ns | 74.07M |
| TreeDB fast | 1.196s | 54.40M -> 37.64M | 1.093s | 45.9 ns | 66.0 ns | 2.017µs | 1.182µs | 100.26M |
| TreeDB wal_on_fast | 389ms | 54.38M -> 42.32M | 615ms | 42.8 ns | 58.6 ns | 1.165µs | 780ns | 104.87M |


### 1M keys × 21B keys / 256B JSON values

OLD:

| Engine / Mode | Insert | Disk Pre → Post | Compact | ScanCnt | ScanKV | RandGet | OnlinePut | Disk after Puts |
|---|---|---|---|---|---|---|---|---|
| YogaDB bulk-then-AllowReads | **2.15s** | 348.9M → 348.9M | **429ms** | **122 ns** | 1519 ns | 3.49µs | 2.97µs | 681.5M |
| YogaDB online RW nofsync | 2.74s | 356.0M → 349.6M | 473ms | 187 ns | 1548 ns | **3.28µs** | **2.71µs** | 711.8M |
| TreeDB fast | 2.51s | 78.4M → 73.7M | 985ms | 245 ns | **236 ns** | 8.66µs | 4.11µs | 189.3M |
| TreeDB wal_on_fast | 3.64s | 142.8M → **55.0M** | 2.70s | 425 ns | 437 ns | 38.29µs | 7.36µs | **175.6M** |

AFTER LOCKING REDO: v0.22.10

| Engine / Mode | Insert | Disk Pre -> Post | Compact | ScanCnt | ScanKV | RandGet | OnlinePut | Disk after Puts |
|---|---|---|---|---|---|---|---|---|
| YogaDB bulk-then-AllowReads | 433ms | 357.58M -> 357.58M | 318ms | 44.0 ns | 538.7 ns | 1.897µs | 1.342µs | 672.44M |
| YogaDB online RW nofsync | 699ms | 409.99M -> 358.40M | 360ms | 66.3 ns | 550.3 ns | 1.841µs | 1.352µs | 716.66M |
| TreeDB fast | 1.032s | 85.46M -> 66.97M | 2.4s | 117.4 ns | 128.0 ns | 5.385µs | 1.263µs | 219.18M |
| TreeDB wal_on_fast | 537ms | 85.39M -> 81.15M | 2.098s | 172.4 ns | 185.9 ns | 3.2µs | 995ns | 232.58M |


### 2M keys × 21B keys / 21B values

OLD:

| Engine / Mode | Insert | Disk Pre → Post | Compact | ScanCnt | ScanKV | RandGet | OnlinePut | Disk after Puts |
|---|---|---|---|---|---|---|---|---|
| YogaDB bulk-then-AllowReads | **1.06s** | 70.2M → **70.2M** | 714ms | 142 ns | 143 ns | 4.64µs | 2.21µs | **131.4M** |
| YogaDB online RW nofsync | 3.24s | 141.7M → 73.1M | 911ms | 182 ns | 206 ns | **2.93µs** | **1.92µs** | 148.1M |
| TreeDB fast | 3.76s | 88.5M → 76.7M | 629ms | 118 ns | 113 ns | 9.25µs | 3.06µs | 197.2M |
| TreeDB wal_on_fast | 4.31s | 92.6M → 80.5M | **426ms** | **110 ns** | **112 ns** | 9.81µs | 4.91µs | 201.2M |

AFTER LOCKING REDO: v0.22.10

| Engine / Mode | Insert | Disk Pre -> Post | Compact | ScanCnt | ScanKV | RandGet | OnlinePut | Disk after Puts |
|---|---|---|---|---|---|---|---|---|
| YogaDB bulk-then-AllowReads | 406ms | 70.13M -> 70.13M | 296ms | 49.9 ns | 54.5 ns | 2.222µs | 878ns | 131.42M |
| YogaDB online RW nofsync | 970ms | 72.58M -> 71.65M | 383ms | 58.9 ns | 62.9 ns | 1.375µs | 871ns | 144.07M |
| TreeDB fast | 1.49s | 95.52M -> 69.85M | 1.653s | 45.7 ns | 69.2 ns | 4.011µs | 900ns | 195.49M |
| TreeDB wal_on_fast | 798ms | 95.50M -> 80.15M | 1.115s | 55.6 ns | 69.9 ns | 2.374µs | 838ns | 205.58M |


### 1M keys × 21B keys / 256B incompressible random values

Values are uniformly random bytes (seeded ChaCha8), and the overwrites use
fresh random bytes. Raw data is 1M × (21 + 256) B ≈ 264 MiB.

OLD:

| Engine / Mode | Insert | Disk Pre → Post | Compact | ScanCnt | ScanKV | RandGet | OnlinePut | Disk after Puts |
|---|---|---|---|---|---|---|---|---|
| YogaDB bulk-then-AllowReads | **1.75s** | 348.8M → 348.8M | **383ms** | **165 ns** | 1563 ns | 3.53µs | 2.87µs | **694.3M** |
| YogaDB online RW nofsync | 3.18s | 375.2M → 349.7M | 456ms | 195 ns | 1508 ns | **3.32µs** | **2.72µs** | 705.3M |
| TreeDB fast | 2.34s | 297.8M → **280.6M** | 1.22s | 383 ns | **327 ns** | 10.35µs | 4.35µs | 723.7M |
| TreeDB wal_on_fast | 3.21s | 301.8M → 284.6M | 884ms | 341 ns | 385 ns | 8.93µs | 6.39µs | 727.7M |

AFTER LOCKING REDO: v0.22.10

| Engine / Mode | Insert | Disk Pre -> Post | Compact | ScanCnt | ScanKV | RandGet | OnlinePut | Disk after Puts |
|---|---|---|---|---|---|---|---|---|
| YogaDB bulk-then-AllowReads | 408ms | 357.58M -> 357.58M | 311ms | 43.0 ns | 517.6 ns | 1.862µs | 1.306µs | 672.44M |
| YogaDB online RW nofsync | 650ms | 409.99M -> 358.40M | 361ms | 60.0 ns | 536.1 ns | 1.77µs | 1.302µs | 716.66M |
| TreeDB fast | 1.178s | 305.78M -> 285.96M | 2.163s | 82.1 ns | 95.8 ns | 2.76µs | 1.177µs | 726.23M |
| TreeDB wal_on_fast | 576ms | 305.30M -> 288.61M | 1.258s | 98.9 ns | 112.9 ns | 2.054µs | 1.005µs | 727.92M |


## Summary (OLD)

| Area | Leader |
|---|---|
| Online Put (1M+ overwrites, incl. final sync) | **YogaDB in every dataset**: 1.84–2.97µs vs TreeDB 2.86–7.36µs. Best YogaDB mode vs `fast`: about 1.5–1.6× faster; vs `wal_on_fast`: 2.3–2.7×. |
| Random Get | **YogaDB in every dataset**: 2.5–4.6µs vs 7.9–38µs. |
| Bulk insert | **YogaDB bulk-then-AllowReads** in every dataset. YogaDB's online load is faster than both TreeDB profiles at 21B, and between them at 256B. |
| Compaction | **YogaDB on 256B values** (0.38–0.47s vs 0.88–2.70s) and on 1M × 21B (0.46–0.48s vs 0.55–0.58s). **TreeDB at 2M × 21B** (0.43–0.63s vs 0.71–0.91s). |
| Disk after full overwrite | **YogaDB at 21B** (70–148M vs 98–201M) and on random 256B (694–705M vs 724–728M). **TreeDB on JSON** (176–189M vs 681–712M), from compression. |
| Disk after compaction | **TreeDB at 256B**: about 6× smaller on JSON (compression), about 20% smaller on random values. **YogaDB slightly smaller at 21B** (35–36M vs 37–41M; 70–73M vs 77–80M). |
| Key+value scan, 256B | **TreeDB, 3.5–6.5×**: 236–437 ns vs 1.5µs. See below. |
| Keys-only and key+value scan, 21B | **TreeDB, slightly**: 110–135 ns vs 142–206 ns. |
| Keys-only scan, 256B | **YogaDB**: 122–195 ns vs 245–425 ns. |

The TreeDB `wal_on_fast` JSON row is out of line with that profile's other
rows: RandGet 38µs vs 8–10µs elsewhere, Compact 2.7s, Disk Pre 142.8M vs
82–92M. It showed the same pattern in the previous run, so it doesn't look
like a one-off.

## Wall time vs CPU time for Put (OLD)

Profile harness: `bench/put_profile_test.go`, 1M single-key overwrites
after a 1M-key bulk load, timed through the final sync.

    cd bench
    PUT_PROFILE=1 PUT_VSIZE=256 PUT_OUT=/some/dir go test -run TestPutProfile -v
    # PUT_VSIZE=21 for 21-byte values; writes cpu.<engine>.prof and allocs.<engine>.prof

| Values | Engine | Per Put (incl. sync) | Put loop only | CPU time | Cores used | Allocs / Put |
|---|---|---|---|---|---|---|
| 256B random | YogaDB | **2.59µs** | 1.69µs | **2.54s** | 0.98 | 4 (703 B) |
| 256B random | TreeDB fast | 3.89µs | 3.37µs | 6.47s | 1.67 | 1 (1255 B) |
| 256B random | TreeDB wal_on_fast | 6.23µs | 4.68µs | 10.67s | 1.71 | 3 (1668 B) |
| 21B | YogaDB | **1.72µs** | 0.90µs | **1.71s** | 0.99 | 2 (492 B) |
| 21B | TreeDB fast | 2.79µs | 1.10µs | 4.61s | 1.65 | 0 (561 B) |
| 21B | TreeDB wal_on_fast | 4.47µs | 2.06µs | 7.62s | 1.71 | 2 (983 B) |

YogaDB is ahead on wall time while running on about one core. In CPU time it
uses 2.5–4.5× less than TreeDB. TreeDB runs its flush and apply work on
about 1.7 cores, and on 256B values spends 0.46–0.55s of CPU on lz4
compression of the incompressible values.

Where YogaDB's Put CPU goes now (256B / 21B; samples, of 2.54s / 1.71s):

- **Put call:** 1.43s / 0.57s. For 256B this is mostly the VLOG append
  (0.64s), and inside it the blake3 hash of each value (0.48s). For 21B it's
  mostly the memtable put and MEMWAL append.
- **Final Sync, which flushes the memtable:** 0.76s / 0.80s. Of that:
  - walking the memtable in order: 0.50s / 0.50s, including the memtable sort (0.11s at 21B);
  - encoding slotted pages: 0.28s / 0.30s;
  - writing dirty pages: 0.23s / 0.28s;
  - the deferred key-count correction (21B): 0.18s.
- **memmove:** 0.51s in both, spread across value and key copies in Put
  (0.15–0.22s), page encoding (0.12–0.18s), and string conversions
  (0.10–0.13s).

## Remaining gaps (OLD)

- **Key+value scan on 256B values (about 1.5µs per key).** Values sit in the
  VLOG in insertion order, so a scan does one read per value. VacuumVLOG
  lays values out in key order when it rewrites the VLOG to reclaim garbage,
  and scans then read the VLOG ahead in 16–256KB chunks (about 0.75µs per
  key in an earlier run). A garbage-free VLOG isn't rewritten just to reorder
  it, and this benchmark has no garbage before its scans.
- **Disk size on 256B values.** On compressible values this is compression,
  which YogaDB leaves to the user. On incompressible values the ~20% is
  YogaDB's 56-byte header per VLOG entry (about 53 MiB per 1M values) plus
  the KV pages.
- **Single-threaded write path.** YogaDB's Puts and its memtable flush don't
  overlap. Running the flush on other cores while Puts continue would cut
  wall time further.
