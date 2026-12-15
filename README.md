YogaDB: a flexible-address-space key-value store in Go (golang)
===========

project summary
---------------

Bottom line up front: with minor modifications, and some
sophisticated system design, B-trees can beat LSM-trees 
on both write throughput and latency. (And B-trees have always 
stomped LSM-trees on reads).

news
----

* 2026 Dec 15 News: Each goroutine client uses its own session handle to access
  YogaDB now, the dev/user/client calls NewSessionPerGoro to get a new session.
  Each client goroutine needs its own session, and sharing is not allowed. This
  let's us get cleaner MVCC (readers and writers not blocking each other) and
  prevents a bunch of deadlock/liveness issues. New lean proofs and TLC
  model checking verified the design. It is however a backwards incompatible API change
  as of the latest version, v0.27.0.

* 2026 Dec 14 News: we added MVCC, so writers and readers do not block each other.
Maintenance operations Vacuum, Clear, and DeleteRange do block Readers to avoid
ballooning disk use.

* 2026 Dec 12 News: performance tuning control knows are available if you
want to optimize speed or disk footprint. See this newly added section just below.

performance tuning notes
------------------------

- The vlog.go:44 constant vlogInlineThreshold controls what goes into the VLOG versus
inline in the B-tree nodes. Beware though: if you change this your data is no longer compatible
on disk. You must discard your previous on-disk data and start fresh.

- Config.VLOGMinCompressBytes can turn off compression below a certain threshold
of bytes. This takes up more disk space, but can double the read throughput; it
is a space/time trade-off.

- Config.VLOGCompression controls which compression codec is used. This is
another speed/space trade-off. See vlog_codec.go:64 for the available settings.

# benchmarks up front: 

Let's compare three embedded, persistent, ordered key-value stores in Go.
Each of these can support more data than can fit in main memory,
persists its data on disk to survive reboots,
and each supports range queries and reading keys back in sorted order.

* random writes
~~~
Pebble (github.com/cockroachdb/pebble): Log Structured Merge (LSM) tree
-------------------------
1.2 seconds to write 100K random 21 byte keys and values.

BoltDB (go.etcd.io/bbolt): LMDB based memory-mapped B-tree
-------------------------
9 seconds to write 100K random 21 byte keys and values.

YogaDB: FlexSpace architecture
-----------------
400 msec to write 100K random 21 byte keys and values.
~~~

Here YogaDB is 3x faster than Pebble and 20x faster than BoltDB at random writes.

* read (iterate sequentially through all keys)

~~~
Pebble      114.9 iter_ns/key
Bolt         16.7 iter_ns/key
YogaDB        7.6 iter_ns/key
~~~

Here YogaDB is 2x faster than BoltDB for a full-table-scan, and 15x faster than Pebble.

Update: 2026 Sept 9 update to compare versus the github.com/facebook/RocksDB LSM tree:

~~~
Results from rocksdb_bench_test.go micro benchmark, averaged from the 3 reported 10x samples:
  
DB         avg load time    write ns/key    read full (4MB) table ns/key
━━━━━━━━━  ━━━━━━━━━━━━━━━  ━━━━━━━━━━━━━━  ━━━━━━━━━━
YogaDB          23.84 ms       238 ns/key      4 ns/key
─────────  ───────────────  ──────────────  ──────────
Pebble          85.36 ms       854 ns/key     121 ns/key
─────────  ───────────────  ──────────────  ──────────
RocksDB        169.01 ms     1,690 ns/key     201 ns/key
─────────  ───────────────  ──────────────  ──────────
BoltDB        9877.29 ms    98,772 ns/key    15.6 ns/key

Here:

- YogaDB is about 7.1x faster than Facebook's RocksDB at writing. 
- YogaDB is about 3.6x faster than CockroachDB's Pebble at writing.
- YogaDB is about 400x faster than BoltDB at writing.
- YogaDB is about 3.9x faster than BoltDB at reading.

See 'make rocks' for the benchmark. Requires linux and having built the rocksdb library
from source in ~/go/src/github.com/facebook/rocksdb ; see also rocksdb_cgo.go.
~~~

# what is YogaDB?

YogaDB is a Go port of the https://github.com/flexible-address-space/flexspace FlexSpace C project. YogaDB is an embedded key-value engine-as-a-library, similar in form to BoltDB(bbolt), Sqlite3, RocksDB, and LevelDB. YogaDB offers sorted-order key-range iteration methods Ascend/Descend alongside simple Put, Get, and Delete. Write batching and transactions are available. Large values are stored in a separate VLOG. Small values are stored inline with their keys.

Originally called FlexSpaceKV, we changed the name to YogaDB because 
(a) yoga keeps you flexible, and (b) there were too many other 
things with "flex" in the name[4]. Below you may see both terms; YogaDB
in Go is the port of FlexDB in C. In the architecture, in both
cases, the name FlexDB refers to the top layer. FlexDB calls 
down into the FlexSpace, which in turn calls down to the FlexTree.

Personally, I find it charming that a "back to basics" design
is competitive with the latest "fractured", "splintered"[2], 
or "turtled" write-optimized research[3] that the $\beta^{\epsilon}$-tree 
folks have been pursuing. These could be worth reviewing,
but to my thinking are overly baroque (and difficult to build;
their C/C++ dependencies are a nightmare).

<img width="1230" height="373" alt="image" src="https://github.com/user-attachments/assets/9519abbb-b1fe-4c82-9064-859591b0d341" />

Figure 2: the fundamentally new data structure is the FlexTree.

The FlexSpace architecture is heavily inspired by Log-structured File Systems (LFS),
and how filesystems in general handle extents (contiguous spans of
disk space). In addition, FlexSpace introduces a new data structure
called the FlexTree; a B-tree variant that has asymptotically better
big-O performance for Insert-Range extent operations. The third
idea is to separate logical from physical address space, and to sort
in logical space to minimize physical data movement.

* Why YogaDB: faster reads and writes than LSM trees. About 2x faster writes.

Part of the speed is due to deferring compaction and on-disk garbage
collection (often called vacuuming, cf PostgreSQL). So YogaDB
becomes a space-time tradeoff. You can (temporarily) use more disk space to go faster.
Then call VacuumKV() and VacuumVLOG() only when you are ready.

~~~
Quick benchmark loading the lines in assets/ as both key and value:

I. Pebble (LSM-tree based engine under CockroachDB; in Go): 6.45 seconds.

jaten@jbook ~/yogadb/load_pebble (master) $ make
rm -rf bench_pebble.db
rm -f load_pebble
go build
./load_pebble ~/all
2026/03/05 20:56:02 Found 0 WALs

pebble.go:75 [goID 1] 2026-03-05 20:56:02.667426000 +0000 UTC note: duplicating key as value too to see VLOG fill. This will double our logical write!
Starting Batched Pebble ingestion to dbPath: bench_pebble.db ...
Starting Batched Pebble ingestion...
Pebble ingestion finished in: 6.447456109s
--------------------------------------------------
Total Bytes Ingested (Logical):  24129150 bytes
Total Bytes Flushed (Physical):  34065912 bytes
Total Bytes Compacted:           21021586 bytes
Total Write Amplification (WA):  2.28
du -sh bench_pebble.db
 14M	bench_pebble.db
jaten@jbook ~/yogadb/load_pebble (master) $ 

II. YogaDB (herein; the Flexspace design in Go): 3.57 seconds.

jaten@jbook ~/yogadb/load_yogadb (master) $ make
rm -rf bench.db
rm -f load_yogadb
go build
./load_yogadb ~/all
using REDO.LOG: true

yoga.go:120 [goID 1] 2026-03-05 20:55:44.415275000 +0000 UTC note: duplicating key as value too to see VLOG fill. This will double our logical write!
Starting Batched YogaDB ingestion to dbPath: bench.db ...
YogaDB ingestion finished in: 3.565796103s
--------------------------------------------------
finMetrics = Metrics{
      (just this) Session: true
        KV128 BytesWritten: 92434432
       MemWAL BytesWritten: 27422057
      REDOLog BytesWritten: 1354032
FlexTreePages BytesWritten: 823472
   LARGE.VLOG BytesWritten: 2910390
      Logical BytesWritten: 22816132
        Total BytesWritten: 124944383
                 WriteAmp: 5.476

   -------- lifetime totals over all sessions  --------  
    TotalLogical BytesWrit: 22816132
   TotalPhysical BytesWrit: 124944383
       CumulativeWriteAmp: 5.476

   -------- free space / block utilization --------  
            TotalLiveBytes: 46217216 (44.08 MB)
    TotalFreeBytesInBlocks: 4114432 (3.92 MB)
      FLEXSPACE_BLOCK_SIZE: 4.00 MB
               BlocksInUse: 12  (48.00 MB)
  BlocksWithLowUtilization: 1

   -------- based on parameters used --------  
    LowBlockUtilizationPct: 50.0 %
}

du -sh bench.db
 49M	bench.db
 
III. Run the batch_bench_test.go random write benchmarks
(versus the assets/ which are kind of sorted already)

YogaDB   no redo log: 3427 ns/random write
YogaDB with redo log: 2955 ns/random write
Pebble:               6011 ns/random write

These benchmarks write in batches, and defer the one fsync
until the end of all writes for maximum performance.

YogaDB is 2x faster if the Redo log is used, a tiny bit
slower without the redo log (omitting the redo log
has the advantage of reducing the write amplification
a little; again it is a space-time trade-off).

go test -v -run=xxx -bench BigRandomRWBatch
goos: darwin
goarch: amd64
pkg: github.com/glycerine/yogadb
cpu: Intel(R) Core(TM) i7-1068NG7 CPU @ 2.30GHz

BenchmarkYogaDB_BigRandomRWBatch
BenchmarkYogaDB_BigRandomRWBatch/batch_1000/redo=0/write=1_
BenchmarkYogaDB_BigRandomRWBatch/batch_1000/redo=0/write=1_-8         	  313790	      3427 ns/op	      1000 batch_size	  41277492 disk_bytes	  17572240 logical_bytes	      3427 our_PUT_ns/op	         2.349 write_amp	 103005932 yoga_total_physical_bytes_written	         5.862 yoga_write_amp

BenchmarkYogaDB_BigRandomRWBatch/batch_1000/redo=1/write=1_
BenchmarkYogaDB_BigRandomRWBatch/batch_1000/redo=1/write=1_-8         	  369402	      2955 ns/op	      1000 batch_size	  48995128 disk_bytes	  20686512 logical_bytes	      2955 our_PUT_ns/op	         2.368 write_amp	 121808896 yoga_total_physical_bytes_written	         5.888 yoga_write_amp

BenchmarkPebble_BigRandomRWBatch
BenchmarkPebble_BigRandomRWBatch/batch_1000_write=1
BenchmarkPebble_BigRandomRWBatch/batch_1000_write=1-8                 	  168066	      6011 ns/op	      1000 batch_size	  14579319 disk_bytes	   9411696 logical_bytes	      6011 our_PUT_ns/op	         1.926 pebble_write_amp	         1.549 write_amp

finished at Thu Mar  5 17:43:01
~~~

* How: Data is write-ahead-log appended Bitcask/Haystack 
style to disk once, and then (almost) never re-written
until manual vacuuming is invoked for on-disk GC.
Keys are sorted in memory in a FlexSpace, which is 
optimized for logical sorting. Persistence of the sorted structure is 
done with Copy-on-write. YogaDB's FlexSpace can 
handle more keys than can fit in RAM.

* The result: the C version gets 2x the throughput of RocksDB (on both writes and reads). See pages 10-14 of the paper. Also, much better latency.

* Bottom line: Your SSD and NVMe drives are your friends. They want to 
help you write quickly while not sacrificing
read performance. Let them! (This design is somewhat optimized for them
rather than traditional spinning platters).

<img width="1258" height="785" alt="image" src="https://github.com/user-attachments/assets/0b467c28-4dbc-463b-94f7-53baaa6fd620" />

A note about Table 2: the Write-Amplification circa 1.03 only applies 
to the middle layer, FlexSpace, alone. Write Amplification is 
much greater (3-6x, not atypical for comparable systems) once 
the entire system is assembled.

[2] https://arxiv.org/abs/2510.05518 https://splinterdb.org/

[3] https://arxiv.org/abs/2509.10714

[4] The FlexSpace paper should not be confused with "Flex-KV: Enabling High-performance and Flexible KV Systems" 2012 by Phanishayee et al. https://www.microsoft.com/en-us/research/wp-content/uploads/2016/10/flexkv_mbds12.pdf which is from a completely different research group.

# more thorough (YCSB) benchmarks (these are ports in progress)

external; from PingCap: https://github.com/glycerine/go-ycsb/tree/yogadb

internal: https://github.com/glycerine/yogadb/tree/master/cmd/yogabench 

# Reference C code repository

[5] https://github.com/flexible-address-space/flexspace

# theory of operation (the paper)

[6] "Building an Efficient Key-Value Store in a Flexible Address Space", 
by C. Chen, W. Zhong, X. Wu, EuroSys ’22, April 5–8, 2022, RENNES, France.

[[ACM DL](https://dl.acm.org/doi/10.1145/3492321.3519555)]
[[Paper PDF](https://www.roychan.org/assets/publications/eurosys22chen.pdf)]
[[Slides](https://www.roychan.org/assets/publications/eurosys22chen-slides.pdf)]

# design summary

In his Recap slide #56, Dr. Chen says,

> "FlexDB manages sorted data without using extra persistent indirections."

The approach is to map keys to physical locations on disk without 
maintaining a massive, constantly updating on-disk index.

The strategy is to split the problem into two in-memory structures.

The Logical Illusion (FlexDB): FlexDB uses the insert-range API to shift logical addresses. The keys then appear perfectly sorted in a contiguous logical space. FlexDB only needs a tiny, lightweight, sparse index (e.g., "Keys A through M are in Logical Block 1"), which easily fits entirely in RAM.

The Extent Map (FlexSpace/FlexTree): The FlexTree maps those logical blocks to physical SSD blocks. Because it tracks large extents (megabytes of data at a time) rather than individual keys, it is also highly compressed and also fits entirely in RAM.

# comment on the API / goroutine safety

* API notes: every read, write, transaction and maintenance call is a
method on a `*SessionPerGoro`, one goroutine's handle on the database.
Each goroutine makes its own with `db.NewSessionPerGoro()`, which is
cheap, and never shares it: the session is how the database knows what
its goroutine already has open (a View, a WriteTx, a Merge callback),
and so can refuse, with `ErrNestedTx`, a call that would wait for it for
ever, instead of deadlocking. Many goroutines, each with its own
session, read and write the database at once: Views read at an MVCC
snapshot and do not hold writers off (MVCC.md).

~~~
ses := db.NewSessionPerGoro() // this goroutine's
_, err := ses.Put("k", []byte("v"), 0)
err = ses.View(func(ro *yogadb.ReadOnlyTx) error {
	v, found, _, _, err := ro.Get("k")
	_ = ses.View(helper)          // Views nest to any depth
	_, err = ses.Put("k2", v, 0)  // writes work in a View
	err = ses.Sync()              // ErrNestedTx: would wait for this View
	...
})
err = ses.Update(func(rw *yogadb.WriteTx) error {
	_, err := ses.Put("k3", nil, 0) // part of rw, like rw.Put
	...
})
~~~

The rules, in short (SESSIONS.md has them in full):
- Inside a View: reads, writes, ordered Finds and nested Views work; a
  call that waits for Views (Update, Sync, vacuums, CheckIntegrity, the
  metrics, DeleteRange, Clear, snapshots, MergeFrom) returns ErrNestedTx.
- Inside a WriteTx: the session's calls go to the WriteTx, as on a
  connection with an open transaction; a View is a read-only face of it.
- Inside a Merge callback: every call returns ErrNestedTx.
- Inside any transaction, do not wait for another goroutine's database
  call. The database cannot see that wait.
- A View, or a KVcloser found through it, used after the View ended
  returns ErrTxClosed. A session whose database is closed returns
  ErrClosed.

Set `YOGADB_SESSION_DEBUG=1` (or `yogadb.SessionDebug = true`) to check
the rules at run time: a session used from a goroutine other than its
own panics, a second session of one goroutine cannot get around the
rules, ErrNestedTx says where the open transaction began, and a double
ReadOnlyTx.Close panics. It costs about a microsecond a call: for tests.

The in-memory `ramflextree` package has the same API, so code can move
between the two unchanged.

db, err := OpenFlexDB(...) opens or creates a FlexDB at the given directory path.

Every opened handle starts in a read-disabled load phase where only
Batch.Set(), Batch.SetBytes(), Batch.Delete(), Batch.Commit(), and db.Sync()
are supported. On an empty database these batches use the optimized initial
bulk builder. On a database reopened with existing data, the same
read-disabled load phase is still available and enforced. Again the first batch of writes
is special and fast: it is kept aside and uses the fast-path-full-database merge to
integrate keys into the existing database when db.AllowReads() or db.Sync() is called. Overlapping keys
are resolved by HLC; the highest-HLC record wins. Tombstones are just
timestamped records, so a tombstone deletes a value only when the tombstone has
the winning HLC timetamp.

The user must call db.AllowReads() to end the load phase and enable reading
Get/Find, singleton Put/Delete, transactions, range deletes, Clear, Merge,
vacuum, and integrity checks. Violations of this contract will panic
immediately to teach the expected use pattern. db.AllowReads() does a full fsync
of all data to disk (the equivalent of db.Sync()) so all data is durable afterwards.
Range APIs use an empty string bound as open-ended: for example
DeleteRange(true, "", "", false, false) covers the full keyspace.

## ymerge_into

Use `ymerge_into [-ties-to-dest] <destination-db> <source-db>` to merge the source
complete YogaDB database into the destination db from the command line. The destination is
mutated. The highest HLC-timestamped record wins for colliding keys. Equal keys with equal-HLC 
default to the source database (the dest value is replaced by the source's value), but 
the ymerge_into flag `-ties-to-dest` can reverse this default
and keep the destination value instead when the colliding key's HLC is also identical.

## automatic vacuuming

For simple use cases that don't want to worry about vacuuming manually, 
there are two Config flags. See db.go:

~~~
	// AutoVacuumPct enables background vacuum when > 0. The value is the
	// fraction of deleted logical bytes over resident+deleted bytes that
	// should trigger automatic VacuumVLOG and VacuumKV. Values above 1 are
	// clamped to 1. The default of 0 means off (no auto-vacuuming).
	AutoVacuumPct float64

	// AutoVacuumDeletedAboveKB is the minimum deleted logical data threshold
	// before AutoVacuumPct can trigger. If AutoVacuumPct > 0 and this is zero
	// or negative, the default is 100 MB.
	AutoVacuumDeletedAboveKB int64
~~~

The trade-off for using AutoVacuumPct and AutoVacuumDeletedAboveKB is that
when a vacuum occurs becomes data dependent. It is not under your full 
control. Almost all operations will be fast, but some few reads and/or writes will
get blocked on a vacuum. You should expect to see this in
your P999 latency percentages if you take advantage of automatic vacuuming.
Since we only allow a single writer at a time (vacuuming is a writer), and that writer blocks
other readers to maintain linearizability, the vacuum process will block
all reads and writes. 

Automatic vacuuming is piggy-backed on the
write that crosses the established threshold. We borrow the database sync.RWMutex from
that last write, start the vacuuming in the background, and then 
return to the writer (or deleter). So the write that we are piggy-backing
on is not itself slow to return, but the next read or write will block until
the vacuum finishes and releases the RWMutex. We auto-vacuum both key space and VLOG space. 
Notice this means that if you never write during a period after the last vacuum finishes, 
you will never auto-vacuum in that same period.

To take finer grain conrol (maybe you only want to vacuum the VLOG, or only the inline key-value space),
use the manual vacuuming API calls instead. Call db.VacuumVLOG() and/or db.VacuumKV()
when you wish. Batch.CommitGetMetrics() returns alot of metrics regarding
the status of the database. The command line yvac can be used to vacuum
a database that is offline.

# advisory directory locking

Q: how does the yogadb file lock work? which mechanism does it use?

A: It is a POSIX fcntl advisory lock on a lock file, plus a table inside the process. 

YogaDB itself only calls fs.Lock(<dir>/FLEXDB.LOCK) at open and closes 
it in Close; the mechanism is in glycerine/vfs v0.4.2, file_lock_unix.go 
(Linux, macOS, the BSDs, Solaris).

What Lock(name) does, in order:

  1. In-process table. A mutex-guarded map keyed by the path string. If the path is already in it, it returns "lock held by current process". This is the error you saw.
  2. Create the file. os.Create(name), so FLEXDB.LOCK exists from the first open on and stays on disk afterwards. Its presence means nothing; only a held lock does.
  3. Kernel lock. fcntl(fd, F_SETLK, {F_WRLCK, whole file}): an exclusive write lock over the whole file, non-blocking. If another process holds it, the call fails at once and the raw errno is returned.
  4. Release. Close removes the path from the table and closes the descriptor, which drops the kernel lock.

What follows from that mechanism:

  - Advisory only. It excludes other openers that also take the lock. cp, cat and jsync can still read and write the files.
  - No stale locks. The kernel drops an fcntl lock when the process dies, so a crash leaves nothing to clean up.
  - The table exists because fcntl locks are per process. A second fcntl lock from the same process would simply succeed, so same-process exclusion has to be done by hand.
  - The table is keyed by the string. YogaDB makes its directory absolute first, but a symlinked spelling of the same directory in the same process would pass both checks.
  - Closing any descriptor on the file drops the lock. That is standard POSIX behaviour: if anything in the process opens and closes the lock file, the kernel lock is gone, while the table still says it is held.

  That last point touches your system in one place I noticed but have not tested. Hermes and ZeusDB keep their own hermes.lock / zeusdb.lock with this same call, and hold it while a giver pushes its store directory
  at a view change. jsync reads every file in that directory, including the lock file, in the same process, so the giver's kernel lock on it should be dropped by the first such push. YogaDB's own FLEXDB.LOCK is
  retaken when the giver reopens its database, so a second process is still stopped there.


# getting started

go get github.com/glycerine/yogadb

import "github.com/glycerine/yogadb"

The small example programs that have a single aim are probably the easiest way
to understand how to embed yogadb. See cmd/yload to load a bunch of key/value
pairs. See cmd/yview to dump them back out. See cmd/yvac to vacuum your
database. load_yogadb does all of the above and was used for running
some benchmarks; it is another example.

# api documentation

https://pkg.go.dev/github.com/glycerine/yogadb


# grab bag of implementation notes 

in no particular order -- and mostly for my reference. Users/casual readers can
ignore the rest of this file(!)


~~~
Current Architecture

FlexDB has three layers:
1. FlexTree (flextree.go, pages.go) - B-tree extent index with CoW page persistence
2. FlexSpace (flexspace.go) - Log-structured file layer, stores data in 4MB blocks
3. FlexDB (db.go) - Full KV store with memtable, sparse index, interval cache

Current read path (FlexDB.Get):

1. Check memtables (in-memory btree) - no disk I/O
2. Check FlexSpace via sparse index -> getPassthrough() -> loadInterval():
  - Allocates itvbuf := make([]byte, anchor.psize)
  - Calls db.ff.ReadFragmentation(itvbuf, ...) which does fd.ReadAt() (pread)
  - Calls kv128Decode(src) which allocates new slices for key and value (make([]byte, klen), copy)
  - Cache entries hold the decoded KVs (heap-allocated copies)
  - Get() then copies the value again before returning to caller

Current write path:

- FlexSpace.fd is opened O_RDWR
- Block manager has a 4MB in-memory write buffer
- Writes go to buffer first, then fd.WriteAt() when buffer is full or on sync
- Reads check buffer first, fall back to fd.ReadAt() for committed data

File layout:

FlexDB dir/
├── FLEXSPACE.KV.SLOT_BLOCKS <- All KV data (random pread/pwrite, grows)
├── FLEXSPACE.REDO.LOG     <- Redo log (append-only)
├── FLEXTREE.COMMIT        <- CoW commit records (append-only, 64KB)
├── FLEXTREE.PAGES         <- CoW pages (random read/write, 1024-byte pages)
├── FLEXDB.MEMWAL1         <- WAL for memtable 0
├── FLEXDB.MEMWAL2         <- WAL for memtable 1
└── LARGE.VLOG             <- values > 64 bytes are stored separately here.

notes:

- kv128Decode already copies keys and values into new allocations - NOT zero-copy
- FlexTree nodes are decoded from 1024-byte pages into Go structs - NOT zero-copy
- Get() copies the value before returning - caller always gets an independent copy
- The block manager buffer handles recent writes; pread handles committed data
~~~

# VLOG: the Value Log (big values (those > 64 bytes) are kept here).

~~~
VLOG Properties

Not all values go to VLOG. Only values > vlogInlineThreshold (64 bytes) 
are stored in VLOG. Smaller values are stored inline in 
the kv128-encoded entry within FlexSpace. The split is:

┌──────────────┬─────────────────────────────────┬───────────────────────────────────────────────┐
│  Value size  │            Stored in            │                 WAL contains                  │
├──────────────┼─────────────────────────────────┼───────────────────────────────────────────────┤
│nil(tombstone)│ nothing                         │ kv128 tombstone marker                        │
├──────────────┼─────────────────────────────────┼───────────────────────────────────────────────┤
│<= 64 bytes   │ inline in FlexSpace kv128 entry │ full inline kv128 entry                       │
├──────────────┼─────────────────────────────────┼───────────────────────────────────────────────┤
│> 64 bytes    │ VLOG file                       │ kv128 entry with 12-byte VPtr (offset+length) │
└──────────────┴─────────────────────────────────┴───────────────────────────────────────────────┘

VLOG can be disabled entirely with Config{DisableVLOG: true}, in 
which case all values are inline regardless of size.

VLOG entry format (post-HLC) has 5 fields (HLC = hybrid logical/physical clock; BE = big endian)

field 1: [header CRC: 4-byte CRC32C]  bytes [0:4)
field 2: [8-byte HLC BE]              bytes [4:12)
field 3: [8-byte length: N]           bytes [12:20)
field 4: [value CRC: 4-byte CRC32C]   bytes [20:24)
field 5: [N-byte value]               bytes [24:Z) where Z=24+N

legend:
[header CRC: 4-byte CRC32C] = covering bytes [4:24) also known as fields 2, 3, and 4: 
from the HLC through the value CRC inclusive.

[ value CRC: 4-byte CRC32C] = covering only the N-byte value that follows it.

The length field N stores only the value length (not including HLC). 
So the total on-disk entry size is 4 + 8 + 8 + 4 + len(value) == 24 + len(value).

VLOG's role in crash recovery

The VLOG plays no active role in the recovery procedure. 
Recovery (db.go:2282) does two things:

1. Rebuilds the sparse index by scanning FlexSpace tags
2. Replays WAL logs - decoding kv128 entries and 
applying them via putPassthrough/deletePassthrough

The WAL entries for large values contain VPtrs (not the actual values). 
The actual values already reside durably in the VLOG file because 
the VLOG is always fsynced before the WAL entry referencing it is
written:

- Put(): calls vlog.appendAndSync() (fsync), then writes VPtr to WAL
- Batch.Commit(): calls vlog.appendBatchAndSync() (single fsync 
for all large values), then writes VPtr kv128 entries to WAL

So after a crash, the WAL replay reconstructs VPtrs in FlexSpace 
that point to already-durable VLOG entries. The VLOG file itself 
is never scanned or replayed - it's just a passive store that
resolveVPtr() reads from at query time.

About VLOG garbage collection:

Dead VLOG entries (from overwrites/deletes) accumulate until 
VacuumVLOG() is called explicitly. 
VacuumVLOG() walks all live intervals, copies live VPtr values
to a new VLOG file (preserving HLCs), rewrites VPtrs
in FlexSpace, then atomically renames new -> old.
~~~

# Transactions (Tx)

Read-only (View) and read-write (Update) transactions are methods on a
session (see the API notes above).

- `ses.View(fn)` / `ses.BeginView()`: a read-only transaction at a
  snapshot. Writers, point reads and the flusher go on while it is open;
  maintenance waits for it. Views nest to any depth.
- `ses.Update(fn)` / `ses.BeginUpdate()`: a serializable read-write
  transaction. Readers go on during it; other writers wait. Update
  commits when fn returns nil and rolls back when it returns an error;
  with BeginUpdate, call `Commit` or `Rollback`, which are terminal and
  idempotent.

Inside a write transaction, `Clear(true)` and `DeleteRange` calls that return
`allGone=true` are applied immediately and become the new rollback baseline for
that same transaction. Later write operations are allowed and behave like a
fresh write transaction: commit keeps them, while rollback discards only those
later writes. The all-gone clear/delete itself is not rolled back.

The lock protocol behind this is in NEW_LOCKING.md and MVCC.md, and is
model-checked in formal/ (ViewGate.tla among others).

# Q and A

Q1: What is the system architecture? I see
mention of FlexTree, FlexSpace, and FlexDB. How are they related?

A1: 

## System Architecture (Three Layers)

Note that these three layers are the same in the Go version
and the C version. The C/paper calls the top layer FlexDB.
For ease of comprehension and better continuity, we keep 
the name FlexDB for the top level Go data struct in db.go.
To make the Go versus C distinction clear, we gave the
Go project as a whole its own distinct name (YogaDB).
The architecture is fundamentally the same, although
the Go version has added features above and beyond
the C. The slotted page design supporting updates in
place; the hybrid logical clock timestamps to give
each pair a last written timestamp; the iterator
design; and the transaction design: these are original
and specific to the Go project.

~~~

FlexDB (kv store)               <- db.go
    └── FlexSpace (file layer)  <- flexspace.go
            └── FlexTree (B-tree extent index)  <- flextree.go
                    └── CoW persistence         <- pages.go

~~~

### (bottom) Layer 1: FlexTree (`flextree.h/.c` -> `flextree.go`)

A B-tree that maps **logical offsets** (loff) to **physical offsets** (poff). Each entry is an **Extent**. Gentle reader, this is largely a metaphor, inspired by the filesystem extent idea. It is not actually referring to actual filesystem extents. Sublimely, however, the physical offset, the poff,  _is actually_ pointing to **an actual file/offset on disk**. Insertions shift all subsequent logical offsets, so the tree supports true insert-range semantics (not just overwrite).

**Key insight:** Each internal node child carries a `shift` accumulator. When data is inserted at a logical offset, only the path from root to that leaf is updated; other subtrees lazily absorb the shift when traversed. This gives ~O(log n) insert cost and write amplification near 1.

### (middle) Layer 2: FlexSpace (`flexfile.h/.c` -> `flexspace.go`)

A log-structured file abstraction on top of FlexTree providing:
- Log-structured writes with 8 MB in-memory buffer, 2 GB max on-disk log
- 4 MB blocks with a block manager
- Garbage collection (GC threshold: 64 blocks)
- Crash recovery by replaying the logical log
- Operations: `Read`, `Write`, `Insert`, `Collapse` (delete range), `Sync`
- Handler API (`FlexSpaceHandler`) for stateful cursors with sequential reads

**C vs Go I/O:** The C version uses `io_uring` for async I/O. The Go port uses synchronous `pread`/`pwrite` via `os.File.ReadAt`/`WriteAt`. This is a known difference; Go's goroutine scheduler provides concurrency at a different level.

### (top) Layer 3: FlexDB (`flexdb.h/.c` -> `db.go`) a.k.a YogaDB

A full persistent ordered key-value store on top of FlexSpace providing:
- **MemTable:** `tidwall/btree` B-tree (replaces C's Wormhole skip list); 1 GB cap, dual-memtable for concurrent flush
- **Sparse KV Index:** Separate B-tree of anchors with configurable interval (default 32 KV pairs per anchor)
- **Interval Cache:** 1024-partition LRU cache of decoded KV intervals from FlexSpace
- **WAL:** Write-ahead log for crash recovery with CRC32 checksums
- **Flush Worker:** Background goroutine that flushes MemTable to FlexSpace + updates sparse index
- Operations: `Put`, `Get`, `Del`, `Scan`



Q2: We use the very fast in-memory B-tree https://github.com/tidwall/btree as the 
top level memtable for the top YogaDB layer. This is nice since it has Copy-on-Write snapshots. But why are there two memtables?

A2: The dual-memtable design enables non-blocking writes during flush.

With a single memtable, when it's time to flush to FlexSpace, there are two (bad) options:

a) Block all writes while the flush completes (the memtable is being 
read by the flush worker and can't accept new writes simultaneously)

b) Copy the entire memtable before flushing. This is expensive for a 1 GB 
memtable

With two memtables, the flush is just a pointer _swap_.

The active memtable (say `mt[0]`) fills up or a timer fires

`doFlush()` atomically swaps: `mt[1]` becomes the new active 
(accepting writes immediately), `mt[0]` becomes inactive. 

The flush worker drains `mt[0]` to FlexSpace in the background. Writes to `mt[1]` proceed concurrently with zero blocking. When the flush finishes, `mt[0]` is cleared and ready for the next swap. The `mtMu.Lock()` is held only for the swap itself (a pointer swap - nanoseconds), not for the entire flush duration. This is the same pattern used by LSM-tree stores like LevelDB/RocksDB (they call it the "immutable memtable").

# write-amplification measurement 

We note when bytes are written to disk along the write path, to
accurately measure write amplification.

A. planning:

~~~
File: flexspace.go
  --------------------------------------------------------

  | Line | Operation | File Desc | Size | Type | Context |
  |------|-----------|-----------|------|------|---------|
  | 198  | WriteAt   | fd (KV.SLOT_BLOCKS) | VAR  | KV.SLOT_BLOCKS | nextBlock() flush 4MB block |
  | 207  | Sync      | fd (KV.SLOT_BLOCKS) | -    | SYNC | blockMgr.flush() |
  | 313  | WriteAt   | logFD     | VAR  | KV.SLOT_BLOCKS | logSync() append log buffer |
  | 317  | Sync      | logFD     | -    | SYNC | logSync() fsync log |
  | 322  | Truncate  | logFD     | 0    | TRUNC| logTruncate() reset |
  | 329  | WriteAt   | logFD     | 8B   | FLEXTREE.COMMIT | writeLogVersion() header |

  Key Constants (flexspace.go):
  - FLEXSPACE_BLOCK_SIZE = 4 MB (1 << 22)
  - FLEXSPACE_LOG_MEM_CAP = 8 MB
  - FLEXSPACE_LOG_MAX_SIZE = 2 GB
  - flexLogVersionSize = 8 bytes

  File: db.go
  --------------------------------------------------------

  | Line | Operation | File Desc | Size | Type | Context |
  |------|-----------|-----------|------|------|---------|
  | 1095 | Write     | logFD     | VAR  | KV.SLOT_BLOCKS | logFlushLocked() WAL append |
  | 1108 | Truncate  | logFD     | 0    | TRUNC| logTruncate() reset WAL |
  | 1111 | WriteAt   | logFD     | 8B   | FLEXTREE.COMMIT | logTruncate() timestamp |

  Key Constants (db.go):
  - flexdbMemtableLogBufCap = 4 MB
  - flexdbSparseInterval = 32 KVs
  - KV128 encoded: varint(klen) + varint(vlen) + key + value

  File: saver.go
  -------------------------------------------

  | Line | Operation | File Desc | Size | Type | Context |
  |------|-----------|-----------|------|------|---------|
  | 95   | Sync      | f (TREE)  | -    | SYNC | saveFlexTree() fsync checkpoint |

  Note: Actual data writes are in msgp.Writer.Write/Flush
  - Full FlexTree serialization (greenpack msgpack format)
  - Variable size, potentially 100s of MB for large trees

  File: fdatasync_linux.go
  -------------------------------------------

  | Line | Function | Syscall | Notes |
  |------|----------|---------|-------|
  | 21   | fdatasync| Fdatasync| Linux-specific, data-only flush |
  | 30   | fallocate| Fallocate| Pre-allocate blocks |

  | Line | Function | Syscall | Notes |
  |------|----------|---------|-------|
  | 21   | fdatasync| Fdatasync| Linux-specific, data-only flush |
  | 30   | fallocate| Fallocate| Pre-allocate blocks |

  File: fdatasync_other.go
  -------------------------------------------

  | Line | Function | Fallback | Notes |
  |------|----------|----------|-------|
  | 18   | fdatasync| f.Sync() | macOS uses F_FULLFSYNC |

  ================================================================
  WRITE CALL GRAPH
  ================================================================

  User Operation: Put(key, value)
    └─> FlexDB.Put()
        └─> dbMemtable.put()
            └─> [memtable btree operation - no disk write]
        └─> dbMemtable.logAppend() [OPTIONAL: only if logBufSize full]
            └─> db.go:1095 Write(logFD) [WAL WRITE 1]
                └─> [appends to memtable WAL: MEMWAL1 or MEMWAL2]

  Periodic: Flush worker detects memtable full
    └─> FlexDB.flush()
        └─> FlexSpace.Write(flattened_memtable_kvs)
            └─> flexspace.go:719 blockManager.write()
                └─> flexspace.go:198 WriteAt(fd, KV.SLOT_BLOCKS) [KV.SLOT_BLOCKS WRITE 2]
            └─> flexspace.go:721 logWrite(flexOpTreeInsert)
                └─> [appends 16-byte entry to logBuf]
        └─> FlexSpace.Sync() [if logFull]
            └─> flexspace.go:313 WriteAt(logFD, REDO.LOG) [REDO.LOG WRITE 3]
            └─> flexspace.go:207 Sync(fd, KV.SLOT_BLOCKS) [SYNC 1]
            └─> flexspace.go:317 Sync(logFD) [SYNC 2]

  Checkpoint: FlexSpace.Sync() when log exceeds 2 GB
    └─> saveFlexTree(tree, FLEXTREE)
        └─> msgp.Writer.Write() [TREE WRITE 4]
        └─> saver.go:95 Sync(f) [SYNC 3]
        OR
    └─> FlexTree.SyncCoW()
        └─> pages.go:373 WriteAt(nodeFD, FLEXTREE.PAGES) [NODE WRITE 4]
        └─> pages.go:411 WriteAt(nodeFD, FLEXTREE.PAGES) [NODE WRITE 4]
        └─> pages.go:306 fdatasync(nodeFD) [SYNC 3]
        └─> pages.go:332 WriteAt(metaFD, FLEXTREE.COMMIT) [FLEXTREE.COMMIT WRITE 5]
        └─> pages.go:335 fdatasync(metaFD) [SYNC 4]

  Growth events:
    └─> pages.go:274 fallocateFile(nodeFD) [PRE-ALLOC]
    └─> pages.go:278 Sync(nodeFD) [GROWTH SYNC]

  ================================================================
  WRITE AMPLIFICATION ANALYSIS
  ================================================================

  Example: Insert 1 KB of KV data

  Path 1: Memtable -> FlexSpace -> Greenpack checkpoint
  -------------------------------------------------
  1. Memtable WAL (MEMWAL1):
     - KV128 encode: ~20 bytes (varint headers) + 1000 bytes = ~1020 bytes
     - Buffered; flushed when buffer >= 4 MB
     - WRITE COUNT: ~1020 bytes (amortized across batch)

  2. FlexSpace -> KV.SLOT_BLOCKS block:
     - Data write: 1024 bytes (to 4 MB block)
     - LogOp entry: 16 bytes
     - WRITE COUNT: 1024 bytes data + 16 bytes log

  3. FlexSpace REDO.LOG:
     - Flush when >= 8 MB or explicit Sync
     - Contains 16-byte entries per operation
     - WRITE COUNT: amortized 16 bytes per operation

  4. FlexTree Checkpoint (greenpack):
     - Full tree serialization when log exceeds 2 GB
     - Variable size; compressed msgpack
     - Estimate: ~30-50 bytes per leaf extent node state
     - WRITE COUNT: depends on tree size (sparse data structure)

  Total for one 1 KB operation:
  - WAL: 1020 bytes
  - KV.SLOT_BLOCKS: 1024 bytes
  - REDO.LOG: 16 bytes
  - Checkpoint: amortized 30-50 bytes (infrequent)
  - ≈ 2060+ bytes per 1000 bytes data = 2x+ amplification minimum

  Path 2: Memtable -> FlexSpace -> CoW checkpoint
  -------------------------------------------------
  Same as Path 1, but checkpoint is:

  4. FlexTree Checkpoint (CoW):
     - Write dirty nodes only: 1024 bytes per node
     - Memtable write affects leaf node (holds extents)
     - FLEXTREE.COMMIT record: 64 bytes per checkpoint
     - WRITE COUNT: 1024 bytes (node) + 64 bytes (FLEXTREE.COMMIT)

  Total for one 1 KB operation:
  - WAL: 1020 bytes
  - KV.SLOT_BLOCKS: 1024 bytes
  - REDO.LOG: 16 bytes
  - CoW: 1024 bytes (node) + 64 bytes (FLEXTREE.COMMIT) if dirty
  - ≈ 3148+ bytes per 1000 bytes data = 3x+ amplification

  ================================================================
  INSTRUMENTATION OPPORTUNITIES
  ================================================================

  Current Write Sites:

  1. pages.go:373 - Leaf page write
     Counter: bytes += 1024 (or len(pageBuf[:]))

  2. pages.go:411 - Internal page write
     Counter: bytes += 1024

  3. flexspace.go:198 - KV.SLOT_BLOCKS block write
     Counter: bytes += bm.blkoff

  4. flexspace.go:313 - REDO.LOG buffer write
     Counter: bytes += ff.logBufSize

  5. db.go:1095 - Memtable WAL write
     Counter: bytes += len(m.logBuf[:m.logBufSize])

  6. saver.go - Greenpack write (via msgp.Writer)
     Counter: Wrap msgp.Writer to count bytes

  7. pages.go:332 - FLEXTREE.COMMIT record write
     Counter: bytes += 64

  Total formula:
  WA = (CoW_pages + REDO.LOG_buffer + KV.SLOT_BLOCKS + WAL_buffer) / original_kv_size

  ================================================================

summary document with the complete mapping:

Summary

I have completed a thorough inventory of every disk write operation in the yogadb codebase. Here are the findings:

Complete Write Operations Inventory

Total Unique Write Sites: 20 operations across 6 files

Layer 1: FlexTree CoW Persistence (pages.go)

┌──────┬───────────┬───────────────┬─────────────┬───────────┬─────────────────────┐
│ Line │ Operation │       FD      │    Size     │   Type    │       Context       │
├──────┼───────────┼───────────────┼─────────────┼───────────┼─────────────────────┤
│ 373  │ WriteAt   │FLEXTREE.PAGES │ 1024B       │ Data      │ Leaf page write     │
├──────┼───────────┼───────────────┼─────────────┼───────────┼─────────────────────┤
│ 411  │ WriteAt   │FLEXTREE.PAGES │ 1024B       │ Data      │ Internal page write │
├──────┼───────────┼───────────────┼─────────────┼───────────┼─────────────────────┤
│ 332  │ WriteAt   │FLEXTREE.COMMIT│ 64B         │ Meta      │ Commit record       │
├──────┼───────────┼───────────────┼─────────────┼───────────┼─────────────────────┤
│ 306  │ fdatasync │FLEXTREE.PAGES │ -           │ Sync      │ Data flush          │
├──────┼───────────┼───────────────┼─────────────┼───────────┼─────────────────────┤
│ 335  │ fdatasync │FLEXTREE.COMMIT│ -           │ Sync      │ Data flush          │
├──────┼───────────┼───────────────┼─────────────┼───────────┼─────────────────────┤
│ 274  │ fallocate │FLEXTREE.PAGES │ 2x previous │ Pre-alloc │ Doubling growth     │
├──────┼───────────┼───────────────┼─────────────┼───────────┼─────────────────────┤
│ 278  │ Sync      │FLEXTREE.PAGES │ -           │ Sync      │ Growth fsync        │
└──────┴───────────┴───────────────┴─────────────┴───────────┴─────────────────────┘

Layer 2: FlexSpace Log-Structured (flexspace.go)

┌──────┬───────────┬─────────────┬──────────┬───────┬───────────────────┐
│ Line │ Operation │     FD      │   Size   │ Type  │      Context      │
├──────┼───────────┼─────────────┼──────────┼───────┼───────────────────┤
│ 198  │ WriteAt   │ fd (KV.SLOT_BLOCKS)   │ variable │ Data  │ 4MB block flush   │
├──────┼───────────┼─────────────┼──────────┼───────┼───────────────────┤
│ 313  │ WriteAt   │ logFD (REDO.LOG) │ variable │ Data  │ Log buffer append │
├──────┼───────────┼─────────────┼──────────┼───────┼───────────────────┤
│ 329  │ WriteAt   │ logFD (REDO.LOG) │ 8B       │ Meta  │ Version header    │
├──────┼───────────┼─────────────┼──────────┼───────┼───────────────────┤
│ 207  │ Sync      │ fd (KV.SLOT_BLOCKS)   │ -        │ Sync  │ Block flush sync  │
├──────┼───────────┼─────────────┼──────────┼───────┼───────────────────┤
│ 317  │ Sync      │ logFD (REDO.LOG) │ -        │ Sync  │ Log flush sync    │
├──────┼───────────┼─────────────┼──────────┼───────┼───────────────────┤
│ 322  │ Truncate  │ logFD (REDO.LOG) │ 0        │ Reset │ Log reset         │
└──────┴───────────┴─────────────┴──────────┴───────┴───────────────────┘

Layer 3: FlexDB Memtable (db.go)

┌──────┬───────────┬────────────────┬──────────┬───────┬──────────────────┐
│ Line │ Operation │       FD       │   Size   │ Type  │     Context      │
├──────┼───────────┼────────────────┼──────────┼───────┼──────────────────┤
│ 1095 │ Write     │ logFD (MEMWAL1/2) │ variable │ Data  │ WAL append       │
├──────┼───────────┼────────────────┼──────────┼───────┼──────────────────┤
│ 1111 │ WriteAt   │ logFD (MEMWAL1/2) │ 8B       │ Meta  │ Timestamp header │
├──────┼───────────┼────────────────┼──────────┼───────┼──────────────────┤
│ 1108 │ Truncate  │ logFD (MEMWAL1/2) │ 0        │ Reset │ WAL reset        │
└──────┴───────────┴────────────────┴──────────┴───────┴──────────────────┘

Files Created on Disk

CoW Mode:
- FLEXTREE.PAGES - 1024-byte pages (one per tree node)
- FLEXTREE.COMMIT - 64-byte commit records (append-only)
- REDO.LOG - 8-byte header + 16-byte redo entries
- KV.SLOT_BLOCKS - 4 MB blocks

FlexDB:
- MEMWAL1, MEMWAL2 - memtable WALs (one per memtable)
- FLEXSPACE/ - complete FlexSpace directory

Write Amplification Paths

For a single 1 KB write:

Put(key, value)
  ├─ Memtable WAL write: ~1020 bytes (KV128 encoded)
  ├─ FlexSpace KV.SLOT_BLOCKS block: 1024 bytes (to 4 MB block)
  ├─ FlexSpace REDO.LOG entry: 16 bytes
  ├─ Tree checkpoint (CoW): 1024 bytes (node) + 64 bytes (FLEXTREE.COMMIT)
  └─ Tree checkpoint (greenpack): 30-50 bytes (amortized)

Total: 2.5x-3.2x write amplification minimum

Key Files and Line Numbers

Complete mapping for instrumentation:

1. /Users/me/go/src/github.com/glycerine/yogadb/pages.go:373 - CoW leaf write
2. /Users/me/go/src/github.com/glycerine/yogadb/pages.go:411 - CoW internal write
3. /Users/me/go/src/github.com/glycerine/yogadb/pages.go:332 - FLEXTREE.COMMIT commit
4. /Users/me/go/src/github.com/glycerine/yogadb/flexspace.go:198 - KV.SLOT_BLOCKS block write
5. /Users/me/go/src/github.com/glycerine/yogadb/flexspace.go:313 - REDO.LOG buffer write
6. /Users/me/go/src/github.com/glycerine/yogadb/db.go:1095 - Memtable WAL write

These 6 sites account for all data writes; wrapping with 
atomic counters at these points will give complete write 
amplification visibility.
~~~
B. final write amplification work, summary of changes

~~~
  Changes Summary

  flextree.go

  - Added TreeBytesWritten int64 counter field to FlexTree struct

  pages.go

  - Added sync/atomic import
  - Instrumented 3 write sites with atomic.AddInt64(&t.TreeBytesWritten, ...):
    - Leaf page write (cowPageSize = 1024 bytes)
    - Internal page write (cowPageSize = 1024 bytes)
    - FLEXTREE.COMMIT record write (cowMetaSize = 64 bytes)

  flexspace.go

  - Added sync/atomic import
  - Added DataBytesWritten int64 and LogBytesWritten int64 counter fields to FlexSpace struct
  - Instrumented 3 write sites:
    - KV.SLOT_BLOCKS block flush (variable size up to 4MB)
    - Redo REDO.LOG write (variable size)
    - Log version header write (8 bytes)

  db.go

  - Added WALBytesWritten int64 and LogicalBytesWritten int64 counter fields to FlexDB struct
  - Added walCounter *int64 field to dbMemtable struct (pointer back to FlexDB.WALBytesWritten)
  - Wired up walCounter in OpenFlexDB
  - Instrumented 2 WAL write sites via the walCounter pointer
  - Added logical byte tracking in Put() and Batch.Commit()
  - Added Metrics struct with WriteAmp() method
  - Added FlexDB.Metrics() method that aggregates counters from all three layers

  batch_bench_test.go

  - Updated BenchmarkBatchYogaDB and BenchmarkPutYogaDB to report yoga_write_amp from db.Metrics().WriteAmp()
  
~~~

# Plan for more aggressive Garbage Collection: Piggyback GC on Sync/Flush for YogaDB

The flush-worker goroutine already tries to flush every 5 seconds in the background.
The user can choose to have that flush also do GC at the end of its flush, or
to manually run Sync themselves with the Config flags set to indicate that a GC
should be done at the end of a Sync; or as a third very manual option, simply
call VacuumKV and/or VacuumVLOG when they wish.

~~~
## Context

YogaDB's FlexSpace GC is currently synchronous and demand-driven: it only runs when a write needs a new block and free blocks < 64. For workloads with heavy overwrites/deletes, fragmentation accumulates in `FLEXSPACE.KV.SLOT_BLOCKS` without being reclaimed until critically low on blocks. Adding a simple opt-in flag to run GC at every Sync/flush boundary when garbage exceeds a threshold.

## Approach: Piggyback on Sync/Flush (Mode A only)

Run GC at the end of `writeLockHeldSync()` and `doFlush()` when the write lock is already held. No new goroutines. No timer/cooldown — just check garbage fraction on every sync.

## Config Fields (db.go ~line 533)

```go
// PiggybackGC_on_SyncOrFlush enables automatic GC at the end of
// every Sync() and flush operation. GC runs only if the garbage
// fraction (wasted bytes / total bytes in used blocks) exceeds
// GCGarbagePct. Default false (disabled).
PiggybackGC_on_SyncOrFlush bool

// GCGarbagePct is the minimum fraction of wasted bytes in used
// blocks (garbage / (garbage + live)) required to trigger piggyback GC.
// Value between 0.0 and 1.0. Default 0.50 (50%) when zero and
// PiggybackGC_on_SyncOrFlush is true.
GCGarbagePct float64
```

## FlexDB Fields (db.go ~line 541)

```go
piggyGCStats PiggybackGCStats
```

## New Types

```go
type PiggybackGCStats struct {
    LastGCTime     time.Time
    LastGCDuration time.Duration
    TotalGCRuns    int64
}
```

## New Method: `maybePiggybackGC()` (db.go)

```go
func (db *FlexDB) maybePiggybackGC() {
    if !db.cfg.PiggybackGC_on_SyncOrFlush {
        return
    }
    threshold := db.cfg.GCGarbagePct
    if threshold <= 0 {
        threshold = 0.50
    }
    live, garbage, _, _ := db.ff.garbageMetrics(db.cfg.LowBlockUtilizationPct)
    total := live + garbage
    if total == 0 || float64(garbage)/float64(total) < threshold {
        return
    }
    start := time.Now()
    db.ff.GC()
    db.piggyGCStats.LastGCTime = time.Now()
    db.piggyGCStats.LastGCDuration = time.Since(start)
    db.piggyGCStats.TotalGCRuns++
}
```

## Call Sites

1. `writeLockHeldSync()` (db.go:1881) — after `db.ff.Sync()`:
   ```go
   db.ff.Sync()
   db.maybePiggybackGC()  // <-- insert here
   db.verifyAnchorTags()
   ```

2. `doFlush()` (db.go:3461) — after `db.ff.Sync()`:
   ```go
   db.ff.Sync()
   db.maybePiggybackGC()  // <-- insert here
   ```

## Metrics (db.go Metrics struct ~line 945)

Add to `Metrics`:
```go
PiggybackGCRuns      int64
PiggybackGCLastDurMs int64
```

Populate in `SessionMetrics()`, `CumulativeMetrics()`, `finalMetrics()`.

## Defaults
- `PiggybackGC_on_SyncOrFlush = false` → disabled (opt-in)
- `GCGarbagePct = 0` → default 0.50 when PiggybackGC_on_SyncOrFlush is true

## Files to Modify

| File | Changes |
|------|---------|
| `db.go` | Config fields, FlexDB field, `maybePiggybackGC()`, `PiggybackGCStats` type, Metrics fields, call sites in `writeLockHeldSync` and `doFlush` |
| `gc_test.go` | Add piggyback GC tests |

## Verification

1. Unit tests in `gc_test.go`:
   - `TestPiggybackGC_TriggersOnSync` — enable flag, create fragmentation, Sync, verify `TotalGCRuns > 0`
   - `TestPiggybackGC_RespectsGarbageThreshold` — set threshold=0.99, verify GC does NOT run
   - `TestPiggybackGC_DisabledByDefault` — default config, verify no piggyback GC
   - `TestPiggybackGC_ReclaimsSpace` — write, delete half, enable, Sync, check free blocks increased

2. Run full test suite: `go test ./...` — ensure no regressions

## Critical Files

- `db.go` — Config (line 498), FlexDB struct (line 541), `writeLockHeldSync` (line 1857), `doFlush` (line 3440), Metrics (line 945)
- `flexspace.go` — `FlexSpace.GC()` (line 1272), `garbageMetrics()` (line 1081)
- `gc_test.go` — existing GC test patterns, test helpers (`openTestDB`, etc.)


  db.go

  1. Config fields (after line 533): Added PiggybackGC_on_SyncOrFlush bool and GCGarbagePct float64
  2. PiggybackGCStats type (before FlexDB struct): Tracks LastGCTime, LastGCDuration, TotalGCRuns
  3. FlexDB field: Added piggyGCStats PiggybackGCStats
  4. maybePiggybackGC() method: Checks if piggyback GC is enabled, computes garbage fraction via garbageMetrics(), runs
   ff.GC() if above threshold (default 50%)
  5. Call sites: Inserted db.maybePiggybackGC() after db.ff.Sync() in both writeLockHeldSync() and doFlush()
  6. Metrics fields: Added PiggybackGCRuns int64 and PiggybackGCLastDurMs int64
  7. Metrics population: Added piggyback stats to writeLockHeldSessionMetrics(), finalMetrics(), and
  CumulativeMetrics()
  8. String(): Conditionally prints piggyback GC section when PiggybackGCRuns > 0

  gc_test.go

  Added 4 tests:
  - TestPiggybackGC_TriggersOnSync — enables flag, creates fragmentation, verifies GC runs
  - TestPiggybackGC_RespectsGarbageThreshold — threshold=1.0, verifies GC does NOT run
  - TestPiggybackGC_DisabledByDefault — default config, verifies no piggyback GC
  - TestPiggybackGC_ReclaimsSpace — write, delete half, sync, verify data correctness

~~~

# recent benchmarks of YogaDB versus RocksDB, Pebble, BoltDB

~~~
(goivy-venv) jaten@rog ~/yogadb (master) $ make rocks
# benchmark versus RocksDB and CockroachDB/Pebble. Requires rocksdb source installed locally on linux.
# note that the benchmem allocations will be off for rocksdb since most are in opqaque C/C++.
CGO_ENABLED=1 go test -tags rocksdb -run '^$' \
-bench 'Benchmark_LoadOnly_RocksDB|Benchmark_Iter_RocksDB_Ascend' \
-benchtime=10x -count=3

rocksdb_bench_test.go:31 [pid 298689] 2026-09-12 03:27:18.428507044 +0000 UTC rocksdb insert 167.509204ms
goos: linux
goarch: amd64
pkg: github.com/glycerine/yogadb
cpu: AMD Ryzen Threadripper 3960X 24-Core Processor 
Benchmark_Iter_RocksDB_Ascend-48    	
rocksdb_bench_test.go:31 [pid 298689] 2026-09-12 03:27:18.665111971 +0000 UTC rocksdb insert 156.991495ms
      10	  21915138 ns/op	       207.8 iter_ns/key
Benchmark_Iter_RocksDB_Ascend-48    	
rocksdb_bench_test.go:31 [pid 298689] 2026-09-12 03:27:19.068001703 +0000 UTC rocksdb insert 146.817619ms

rocksdb_bench_test.go:31 [pid 298689] 2026-09-12 03:27:19.309364427 +0000 UTC rocksdb insert 158.676178ms
      10	  21692266 ns/op	       199.5 iter_ns/key
Benchmark_Iter_RocksDB_Ascend-48    	
rocksdb_bench_test.go:31 [pid 298689] 2026-09-12 03:27:19.719896340 +0000 UTC rocksdb insert 149.669231ms

rocksdb_bench_test.go:31 [pid 298689] 2026-09-12 03:27:19.950344320 +0000 UTC rocksdb insert 144.861139ms
      10	  21613064 ns/op	       199.5 iter_ns/key
Benchmark_LoadOnly_RocksDB-48       	      10	 147895029 ns/op	      88 B/op	      11 allocs/op
Benchmark_LoadOnly_RocksDB-48       	      10	 153793083 ns/op	      88 B/op	      11 allocs/op
Benchmark_LoadOnly_RocksDB-48       	      10	 155381193 ns/op	      88 B/op	      11 allocs/op
PASS
ok  	github.com/glycerine/yogadb	7.671s
go test -v -run=xxx -bench=Iter
goos: linux
goarch: amd64
pkg: github.com/glycerine/yogadb
cpu: AMD Ryzen Threadripper 3960X 24-Core Processor 
Benchmark_Iter_YogaDB_Ascend

iter_bench_test.go:60 [pid 299644] 2026-09-12 03:27:29.433308921 +0000 UTC yogadb insert 35.850167ms

iter_bench_test.go:60 [pid 299644] 2026-09-12 03:27:29.574110589 +0000 UTC yogadb insert 25.497722ms

iter_bench_test.go:60 [pid 299644] 2026-09-12 03:27:29.684827953 +0000 UTC yogadb insert 24.784286ms
Benchmark_Iter_YogaDB_Ascend-48     	    3110	    386167 ns/op	         3.757 iter_ns/key
Benchmark_Iter_YogaDB_Descend

iter_bench_test.go:116 [pid 299644] 2026-09-12 03:27:30.977870621 +0000 UTC yogadb insert 29.855278ms

iter_bench_test.go:116 [pid 299644] 2026-09-12 03:27:31.068394427 +0000 UTC yogadb insert 34.311942ms

iter_bench_test.go:116 [pid 299644] 2026-09-12 03:27:31.193806642 +0000 UTC yogadb insert 24.639782ms
Benchmark_Iter_YogaDB_Descend-48    	    2912	    394721 ns/op	         3.999 iter_ns/key
Benchmark_Iter_Pebble
2026/09/12 03:27:32 Found 0 WALs

iter_bench_test.go:162 [pid 299644] 2026-09-12 03:27:32.464978231 +0000 UTC pebble insert 80.849891ms
2026/09/12 03:27:32 Found 0 WALs

iter_bench_test.go:162 [pid 299644] 2026-09-12 03:27:32.626968918 +0000 UTC pebble insert 80.220585ms
2026/09/12 03:27:33 Found 0 WALs

iter_bench_test.go:162 [pid 299644] 2026-09-12 03:27:33.216699820 +0000 UTC pebble insert 79.579106ms
Benchmark_Iter_Pebble-48            	      93	  12573197 ns/op	       117.7 iter_ns/key
Benchmark_Iter_Bolt

iter_bench_test.go:273 [pid 299644] 2026-09-12 03:27:44.137819525 +0000 UTC bbolt insert 9.701307227s

iter_bench_test.go:273 [pid 299644] 2026-09-12 03:27:53.870988233 +0000 UTC bbolt insert 9.703124552s

iter_bench_test.go:273 [pid 299644] 2026-09-12 03:28:03.759599262 +0000 UTC bbolt insert 9.724223099s
Benchmark_Iter_Bolt-48              	     956	   1566003 ns/op	        12.48 iter_ns/key
PASS
ok  	github.com/glycerine/yogadb	35.946s

Sat Sep 12 03:30:02 AM UTC 2026
~~~

---------
Author: Jason E. Aten, Ph.D.

YogaDB is Copyright (C) 2026, Jason E. Aten, Ph.D. All rights reserved.

LICENSE: MIT. See LICENSE file.
