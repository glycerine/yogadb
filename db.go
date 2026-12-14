package yogadb

// yogadb/db.go - Go port of flexspace/flexdb.c
// FlexDB: a persistent ordered key-value store backed by FlexSpace.
// Uses a configurable ordered in-memory table for the write buffer (memtable).
//
// Architecture:
//   Active Memtable (ordered table + WAL) -> (flush) -> FlexSpace
//   Reads: check active memtable -> check FlexSpace via sparse index
//   Crash recovery: rebuild sparse index from FlexSpace tags, replay WAL logs.

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math/bits"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/glycerine/idem"
	"github.com/glycerine/vfs"
)

// ====================== Constants ======================

const (
	// MaxKeySize is the maximum accepted user key length in bytes.
	// It is derived from slotted-page capacity so a single key can always fit
	// in a FlexSpace interval with zero-length, small inline, or VLOG values.
	MaxKeySize                        = MAX_KEY_BYTES
	flexMemSparseIndexTreeLeafCap     = 100                   // 100                   // (5s benchtime) 122=>5.888; 100=>5.477; 80=>8.557; 90=>5.165,6.598,7.288; 95=>5.675; 85=>8.322; 110=>6.070; 120=>5.308; 150=>5.582; 100=>5.638
	flexMemSparseIndexTreeInternalCap = 40                    // was 40;
	flexdbSparseIntervalCount         = 2000                  //2000(6.3); 100(8.974); 1000(5.894, 5.6) ; 1500(7.993), 4000(10.35), 500(7.142);                  // with flexdbUnsortedWriteQuota=6;              // old:500=>15.77 ; 2000=>14.64 ; 3000=>14.53; 1000=>16.4; 200=>16.68; 4000(2000 flexdbUnsortedWriteQuota)=>
	flexdbSparseIntervalSize          = SLOTTED_PAGE_KB << 10 // 64 KB
	memtableCap                       = 1 << 30               // 1 GB
	// memtableHardCap: while a View is open, a writer that finds the
	// active memtable full does not wait for room (the room may wait for
	// that View); the memtable grows past memtableCap up to this, and
	// then the write fails with ErrMemoryFull (MVCC.md, section 9).
	memtableHardCap    = 2 * memtableCap
	memtableWalBufCap  = 8 << 20 // 8 MB log buffer (must be at least 2x than MaxKeySize + space for a KV struct) so we don't deadlock trying to flush the memtable and write a new large key.
	memtableFlushBatch = 1024
	// flushGroupMax caps a flush group. A View waiting for flushMu
	// waits for at most the group being installed; a whole interval
	// (up to flexdbSparseIntervalCount keys) takes a millisecond or more.
	flushGroupMax            = 256
	flexdbUnsortedWriteQuota = 6 // 8 // 15 // 200 // was 200 ; limited to 127 anyway in flexdbTagUnsorted(tag uint16) uint8 { return uint8((tag >> 1) & 0x7f) }; 2=>6.261; 4=>5.553; 8=>5.662, 9.699; 15=>6.037; 3=>6.753; 6=>6.819,6.312,6.329; 5=>7.3; 4=> 9.401, 7.485;
	// sparseInterval = sortedCount + unsortedQuota + 1 = 32
	flexdbSparseInterval        = flexdbSparseIntervalCount + flexdbUnsortedWriteQuota + 1
	intervalCachePartitionCount = 1024 // 1024=>7.288; 512=>7.840; 2048=>7.505
	intervalCachePartitionMask  = intervalCachePartitionCount - 1

	// see intervalcache.go for intervalCacheEntry
	intervalCacheEntryChance = 2

	// see memtable.go for memtable
	defaultBackgroundFlushInterval = 5 * time.Second
)

var sep = string(os.PathSeparator)

var testHookVacuumVLOGAfterFlexSpaceSyncBeforeRename func(*FlexDB) error

// Batch submits a set of writes all together at once for load efficiency.
// It writes standalone MEMWAL_KV records; use Update for BEGIN/COMMIT grouped
// crash recovery of multiple key writes.
type Batch struct {
	db           *FlexDB
	puts         []KV
	aliasKeys    []string
	aliasSorted  bool
	aliasLastKey string
	keyArena     []byte
	valueArena   []byte
	// valueBlocks are the blocks valueArena has used, and valuesKept is
	// set when a value in them may still be referenced after the commit
	// (an inline value, which the memtable holds). Otherwise a commit
	// whose values all went to the VLOG gives the blocks back to the
	// database for the next batch (reuseValueBlocks).
	valueBlocks           [][]byte
	valuesKept            bool
	keyBytes, valueBytes  int // copied into the arenas
	logicalBytes          int64
	recordsNeedValidation bool
	allValuesAliasKeys    bool
	err                   error
}

const (
	batchInitialPutCap        = 64
	batchInitialKeyArenaCap   = 4 << 10
	batchInitialValueArenaCap = 4 << 10

	// A new batch starts as large as the last one committed, up to these:
	// a small batch after a large one allocates at most this much more
	// than it needs, once.
	batchMaxHintPuts  = 1 << 15
	batchMaxHintBytes = 4 << 20
	// An arena block is at most this, unless one value is larger.
	batchMaxArenaBlock = 4 << 20
)

// batchArenaCopy copies b into *arena and returns the copy. When the arena
// is full it starts a new block, twice the size of the last, and leaves the
// old one as it is: the copies already made point into it. So each byte is
// copied once. (append would copy the whole arena each time it grew, and
// past 256 bytes it grows by a quarter at a time: a bulk load allocated
// five times what it held.)
func batchArenaCopy(arena *[]byte, b []byte, initCap int) []byte {
	a := *arena
	if cap(a)-len(a) < len(b) {
		c := max(initCap, min(2*cap(a), batchMaxArenaBlock), len(b))
		a = make([]byte, 0, c)
	}
	start := len(a)
	a = append(a, b...)
	*arena = a
	return a[start:len(a):len(a)]
}

// copyValue copies value into the batch's value arena and returns the
// copy. A block it starts comes from the database's free blocks when one
// is large enough: values that went to the VLOG are referenced by nothing
// once their batch has committed, and refilling a block that is already
// mapped costs much less than a new one (no page faults, no zeroing).
func (s *Batch) copyValue(value []byte) []byte {
	if len(value) <= vlogInlineThreshold {
		s.valuesKept = true
	}
	a := s.valueArena
	if cap(a)-len(a) < len(value) {
		c := max(batchHintCap(s.db.batchHintValueBytes.Load(), batchInitialValueArenaCap, batchMaxHintBytes),
			min(2*cap(a), batchMaxArenaBlock), len(value))
		a = s.db.takeValueBlock(c)
		s.valueBlocks = append(s.valueBlocks, a)
	}
	start := len(a)
	a = append(a, value...)
	s.valueArena = a
	return a[start:len(a):len(a)]
}

// batchKeepValueBlocks is how many value blocks a database keeps for its
// next batches.
const batchKeepValueBlocks = 4

// takeValueBlock returns an empty block of at least c bytes: a free one,
// or a new one.
func (db *FlexDB) takeValueBlock(c int) []byte {
	db.valueBlocksMu.Lock()
	for i, b := range db.freeValueBlocks {
		if cap(b) >= c {
			last := len(db.freeValueBlocks) - 1
			db.freeValueBlocks[i] = db.freeValueBlocks[last]
			db.freeValueBlocks[last] = nil
			db.freeValueBlocks = db.freeValueBlocks[:last]
			db.valueBlocksMu.Unlock()
			return b[:0]
		}
	}
	db.valueBlocksMu.Unlock()
	return make([]byte, 0, c)
}

// reuseValueBlocks gives a committed batch's value blocks back to the
// database, when nothing can reference them any more: every value went
// to the VLOG, which has written it, and the memtable holds only
// pointers to it.
func (s *Batch) reuseValueBlocks() {
	if s.db.vlog != nil && !s.valuesKept {
		db := s.db
		db.valueBlocksMu.Lock()
		for _, b := range s.valueBlocks {
			// Keep the largest: a batch's first blocks are small, and a
			// small block is no use to the large batches after it.
			if len(db.freeValueBlocks) < batchKeepValueBlocks {
				db.freeValueBlocks = append(db.freeValueBlocks, b)
				continue
			}
			least := 0
			for i, f := range db.freeValueBlocks {
				if cap(f) < cap(db.freeValueBlocks[least]) {
					least = i
				}
			}
			if cap(b) > cap(db.freeValueBlocks[least]) {
				db.freeValueBlocks[least] = b
			}
		}
		db.valueBlocksMu.Unlock()
	}
	clear(s.valueBlocks)
	s.valueBlocks = s.valueBlocks[:0]
	s.valuesKept = false
}

// batchHintCap is a size remembered from the last batch, bounded.
func batchHintCap(hint int64, def, most int) int {
	if hint <= int64(def) {
		return def
	}
	return int(min(hint, int64(most)))
}

// NewBatch returns an empty new Batch.
//
// Before AllowReads is called, the only supported data-loading operations are:
// create a Batch, call Batch.Set, SetBytes, and/or Delete, and Commit it.
// db.Sync is also allowed. On a newly-created empty database these batches use
// the optimized initial bulk builder. On a database reopened with existing data,
// the pre-AllowReads batch data is kept as a sorted reload run and merged into
// the existing database when AllowReads or Sync is called. The general-purpose
// DB/transaction write APIs require AllowReads first.
func (db *FlexDB) NewBatch() (b *Batch) {
	b = &Batch{
		db:                 db,
		aliasSorted:        true,
		allValuesAliasKeys: true,
	}
	return
}

// ensurePutsCap makes room for one more put. The first allocation is as
// large as the last committed batch; after that the slice doubles.
func (s *Batch) ensurePutsCap() {
	if s.puts == nil {
		s.puts = make([]KV, 0, batchHintCap(s.db.batchHintPuts.Load(), batchInitialPutCap, batchMaxHintPuts))
		return
	}
	if len(s.puts) == cap(s.puts) {
		grown := make([]KV, len(s.puts), 2*cap(s.puts))
		copy(grown, s.puts)
		s.puts = grown
	}
}

// rememberSize records this batch's size, so the next one starts at it.
func (s *Batch) rememberSize() {
	db := s.db
	db.batchHintPuts.Store(int64(len(s.puts) + len(s.aliasKeys)))
	db.batchHintKeyBytes.Store(int64(s.keyBytes))
	db.batchHintValueBytes.Store(int64(s.valueBytes))
}

func (s *Batch) ensureAliasKeysCap() {
	if s.aliasKeys == nil {
		s.aliasKeys = make([]string, 0, batchInitialPutCap)
	}
}

func (s *Batch) materializeAliasKeys() {
	if len(s.aliasKeys) == 0 {
		return
	}
	if s.puts == nil {
		s.puts = make([]KV, 0, len(s.aliasKeys))
	}
	for _, key := range s.aliasKeys {
		s.puts = append(s.puts, valueIsKeyKV(key, 0))
	}
	s.aliasKeys = nil
	s.aliasSorted = true
	s.aliasLastKey = ""
}

// Set copies key and value internally, so the
// original memory is safe to be re-used by the
// caller immediately after Set returns.
//
// During the read-disabled load phase before AllowReads, Batch.Set is the only
// supported data mutation, along with its byte-slice form SetBytes.
func (s *Batch) Set(key string, value []byte, vtyp uint64) (err error) {
	return s.set(key, value, vtyp, false)
}

// SetOwned is Set for a value the caller gives up: the batch keeps value
// itself rather than a copy, so the caller must not change it afterwards.
func (s *Batch) SetOwned(key string, value []byte, vtyp uint64) (err error) {
	return s.set(key, value, vtyp, true)
}

// batchArenaMaxValue: a value larger than this is not copied into the
// value arena (growing it would copy everything already there) but gets
// its own allocation.
const batchArenaMaxValue = 64 << 10

func (s *Batch) set(key string, value []byte, vtyp uint64, owned bool) (err error) {
	if err := validateUserKey(key); err != nil {
		if s.err == nil {
			s.err = err
		}
		return err
	}

	// String keys are immutable - no copy needed.
	// Nil and empty values are the same zero-length live value.
	var valueCopy []byte
	s.materializeAliasKeys()
	s.allValuesAliasKeys = false
	if len(value) > 0 {
		if len(value) > vlogInlineThreshold {
			s.recordsNeedValidation = true
		}
		switch {
		case owned:
			valueCopy = value
		case len(value) > batchArenaMaxValue:
			valueCopy = bytes.Clone(value)
		default:
			valueCopy = s.copyValue(value)
		}
	}
	kv := KV{
		Key:   key,
		Value: valueCopy,
	}
	// Note the strangeness! We
	// store vtyp type information in Offset even for large values, before
	// we have written to the VLOG at all(!)
	kv.Vptr.Offset = vtyp
	kv.Vptr.Length = uint64(len(value))
	s.ensurePutsCap()
	s.puts = append(s.puts, kv)
	s.logicalBytes += int64(len(key) + len(value))
	return nil
}

// SetBytes is the byte-slice form of Set. It is also allowed during the
// read-disabled load phase before AllowReads.
func (s *Batch) SetBytes(key []byte, value []byte, vtyp uint64) (err error) {
	return s.setBytes(key, value, vtyp, false)
}

// SetBytesView is SetBytes without copying a large value (one that goes
// to the VLOG): the batch refers to the caller's value until Commit
// returns, so the caller must not change it before then. Once Commit (or
// Reset) returns nothing refers to it. The key, and a value small enough
// to be kept inline, are copied as by SetBytes.
func (s *Batch) SetBytesView(key []byte, value []byte, vtyp uint64) (err error) {
	return s.setBytes(key, value, vtyp, true)
}

func (s *Batch) setBytes(key []byte, value []byte, vtyp uint64, view bool) (err error) {
	if len(key) == 0 {
		err = ErrKeyEmpty
		if s.err == nil {
			s.err = err
		}
		return err
	}
	if len(key) > MaxKeySize {
		err = fmt.Errorf("flexdb: key too large (max %d bytes)", MaxKeySize)
		if s.err == nil {
			s.err = err
		}
		return err
	}
	keyCopy := batchArenaCopy(&s.keyArena, key,
		batchHintCap(s.db.batchHintKeyBytes.Load(), batchInitialKeyArenaCap, batchMaxHintBytes))
	s.keyBytes += len(key)
	keyString := unsafe.String(unsafe.SliceData(keyCopy), len(keyCopy))

	var valueCopy []byte
	if len(value) > 0 {
		if len(value) > vlogInlineThreshold {
			s.recordsNeedValidation = true
		}
		if len(value) == len(key) && unsafe.SliceData(value) == unsafe.SliceData(key) {
			if vtyp == 0 && len(value) <= vlogInlineThreshold && len(s.puts) == 0 && s.allValuesAliasKeys {
				s.ensureAliasKeysCap()
				if s.aliasSorted && len(s.aliasKeys) > 0 && s.aliasLastKey > keyString {
					s.aliasSorted = false
				}
				s.aliasLastKey = keyString
				s.aliasKeys = append(s.aliasKeys, keyString)
				s.logicalBytes += int64(len(key) + len(value))
				return nil
			}
			s.materializeAliasKeys()
			s.allValuesAliasKeys = false
			valueCopy = keyCopy
		} else {
			s.materializeAliasKeys()
			s.allValuesAliasKeys = false
			if view && len(value) > vlogInlineThreshold && s.db.vlog != nil {
				// Commit writes it to the VLOG, and the memtable
				// holds only a VPtr to it.
				valueCopy = value[:len(value):len(value)]
			} else {
				valueCopy = s.copyValue(value)
				s.valueBytes += len(value)
			}
		}
	} else {
		s.materializeAliasKeys()
		s.allValuesAliasKeys = false
	}
	kv := KV{
		Key:   keyString,
		Value: valueCopy,
	}
	kv.Vptr.Offset = vtyp
	kv.Vptr.Length = uint64(len(value))
	s.ensurePutsCap()
	s.puts = append(s.puts, kv)
	s.logicalBytes += int64(len(key) + len(value))
	return nil
}

// Delete marks key for deletion in this batch. During the read-disabled load
// phase before AllowReads, Batch.Delete is treated as a reload tombstone and is
// merged with any existing database contents when AllowReads is called.
func (s *Batch) Delete(key string) {
	if err := validateUserKey(key); err != nil {
		if s.err == nil {
			s.err = err
		}
		return
	}
	s.materializeAliasKeys()
	s.ensurePutsCap()
	s.puts = append(s.puts, KV{
		Key:  key,
		Vptr: VPtr{Length: rawVlenTombstone},
	})
	s.allValuesAliasKeys = false
	s.logicalBytes += int64(len(key))
}

// Commit applies the batch as a grouped write path for load efficiency.
// It does not fsync unless set doFsync true.
//
// After Commit the batch is empty and can be re-used immediately.
//
// Returns the half-open HLC interval [Begin, Endx) assigned to this batch.
//
// Again, with doFsync false, we do not wait for the data
// to be fdatasynced to disk. Set doFsync true to fsync into
// a MEMWAL log, or do multiple batches and then db.Sync()
// if you need durability across power restarts. Usually if performance
// is required this is done once after all your batches are loaded.
//
// Metrics are useful, but relatively expensive as we must
// scan all of the FlexSpace blocks linearly; use CommitGetMetrics()
// to view them. Commit() itself now skips them for speed.
func (s *Batch) Commit(doFsync bool) (interv HLCInterval, err error) {
	interv, _, err = s.commitMaybeMetrics(doFsync, false)
	return
}

// CommitGetMetrics does Commit, and then returns metrics on the
// flex space for garbage collection and write-amplification study purposes;
// hence it is slower. It does a linear scan through all the
// FLEXSPACE.KV.SLOT_BLOCKS to see how much free space could be reclaimed.
func (s *Batch) CommitGetMetrics(doFsync bool) (HLCInterval, *Metrics, error) {
	return s.commitMaybeMetrics(doFsync, true)
}

// testHookBetweenChunks, if set, is called by the flusher between two
// install chunks, holding flushMu only.
var testHookBetweenChunks func()

// testHookSyncBeforeFlush, if set, is called by a Sync that runs with
// readers going on, holding nothing, each time it is about to flush.
var testHookSyncBeforeFlush func()

// testHookVacuumKV, if set, is called at each step of VacuumKV at which
// a crash leaves a different set of files (recovery_vacuum_test.go).
var testHookVacuumKV func(step string)

// testHookBatchApplied, if set, is called by a Batch commit once its
// keys are in the memtable, before it lets the writers and readers go on.
var testHookBatchApplied func()

func (s *Batch) commitMaybeMetrics(doFsync bool, wantMetrics bool) (interv HLCInterval, metrics *Metrics, err error) {
	db := s.db
	s.rememberSize()

	// A batch that needs no one but the writers held out commits with the
	// writers stopped and readers running (MVCC.md, section 4.2): its
	// versions carry one HLC above the watermark, which goes up to it only
	// when the batch is all in. Anything else takes the database to itself.
	shared, rstripe, err := s.lockShared(wantMetrics)
	if err != nil {
		return HLCInterval{}, nil, err
	}
	x := !shared
	if !shared {
		db.lockSnapshotWriter()
	}

	autoVacuumHandoff := false
	defer func() {
		if shared {
			db.mvcc.clear(0)
			// unsweepW raises the watermark to the clock
			// (beforeWritersResume): the batch is visible before
			// Commit returns.
			db.topMutRW.unlockStopWriters(rstripe)
			if err == nil {
				db.maybeKickAutoVacuum()
			}
			return
		}
		if err == nil {
			autoVacuumHandoff = db.maybeStartAutoVacuumXLocked()
		}
		if !autoVacuumHandoff {
			x = false
			db.topMutRW.Unlock()
		}
	}()

	if s.err != nil {
		err := s.err
		s.puts = nil
		s.aliasKeys = nil
		s.aliasSorted = true
		s.aliasLastKey = ""
		s.keyArena = nil
		s.valueArena = nil
		s.valueBlocks, s.valuesKept = nil, false
		s.keyBytes, s.valueBytes = 0, 0
		s.logicalBytes = 0
		s.recordsNeedValidation = false
		s.allValuesAliasKeys = true
		s.err = nil
		return HLCInterval{}, nil, err
	}

	if len(s.puts) == 0 && len(s.aliasKeys) == 0 {
		if wantMetrics {
			return HLCInterval{}, db.writeLockHeldSessionMetrics(), nil
		}
		return HLCInterval{}, nil, nil
	}
	if doFsync && db.cfg.OmitMemWalFsync {
		return HLCInterval{}, nil, fmt.Errorf("cannot request doFsync on a database opened with Config.OmitMemWalFsync")
	}

	if err := db.prepareSnapshotMutation(); err != nil {
		return HLCInterval{}, nil, err
	}
	if db.snap != nil {
		return s.snapshotCommit(doFsync, wantMetrics)
	}
	// Track logical bytes for write amplification metrics.
	atomic.AddInt64(&db.LogicalBytesWritten, s.logicalBytes)

	// One HLC identifies the whole batch. Duplicate keys within the same batch
	// are resolved by normal last-write-wins replacement in the memtable.
	// With readers running, reserve first (rule V1), on stripe 0's slot:
	// the batch holds every write stripe.
	if shared {
		db.mvcc.reserve(0, db.hlc.Aload())
	}
	curHLC := db.hlc.CreateSendOrLocalEvent()
	for i := range s.puts {
		s.puts[i].Hlc = curHLC
	}
	mt := db.mt
	useBulkInitial := db.bulkInitialFastPathEligibleLocked(mt)
	autoVacuumEnabled := db.cfg.AutoVacuumPct > 0

	// Write large values to VLOG with a single batch fsync. The WAL then
	// stores VPtrs (not full values), so large values are written exactly once.
	var largeIndices []int
	var largeOldStates []keyState
	var lookupOrder []int // of largeIndices, in key order, to look up
	if db.vlog != nil {
		// Collect large values for batch append. Old FlexSpace probes are done
		// in key order below so random-key batches do not thrash the interval
		// cache. Results stay indexed by the original batch order.
		var largeValues [][]byte
		for i, kv := range s.puts {
			if kv.Value != nil && len(kv.Value) > vlogInlineThreshold {
				largeIndices = append(largeIndices, i)
				largeValues = append(largeValues, kv.Value)
			}
		}
		// The old state of each key (for the live counts): which keys
		// need a lookup is settled here, and the lookups are done after
		// the memtable insert, if the batch goes in in one step, or else
		// before any insert (runOldLookups); a bulk initial load does
		// not need them.
		if len(largeIndices) > 0 && !useBulkInitial {
			largeOldStates = make([]keyState, len(largeIndices))
			lookupOrder = make([]int, 0, len(largeIndices))
			if db.keyBloomComplete && db.keyBloom != nil {
				// A key the bloom filter has not seen is new: add
				// it now. The probes miss the cache, so a large
				// batch spreads them over the cores, as it does its
				// checksums; the filter takes concurrent adds. A key
				// twice in the batch may then look new both times;
				// either way its lookup, done before any insert,
				// would find nothing, and the memtable insert of the
				// second copy reports the first as replaced.
				forValueChunks(largeValues, batchWorkers(largeValues), func(_, lo, hi int) {
					add := keyBloomAdder{b: db.keyBloom}
					for j := lo; j < hi; j++ {
						h1, h2 := keyBloomHashes(s.puts[largeIndices[j]].Key)
						if !db.keyBloom.mayContainHashes(h1, h2) {
							add.add(h1, h2)
							largeOldStates[j] = ksNotExistsKeyBloomAdded
						}
					}
					add.done()
				})
				for j := range largeIndices {
					if largeOldStates[j] != ksNotExistsKeyBloomAdded {
						lookupOrder = append(lookupOrder, j)
					}
				}
			} else {
				for j, idx := range largeIndices {
					if db.keyBloomMayExistLocked(s.puts[idx].Key, x) {
						lookupOrder = append(lookupOrder, j)
					} else {
						largeOldStates[j] = ksNotExists
					}
				}
			}
			sort.Slice(lookupOrder, func(i, j int) bool {
				return s.puts[largeIndices[lookupOrder[i]]].Key < s.puts[largeIndices[lookupOrder[j]]].Key
			})
		}
		if len(largeValues) > 0 {
			s.allValuesAliasKeys = false
			// The batch's VLOG write and fsync run while the commit goes
			// on with the memtable and the MEMWAL record, which need no
			// I/O: the MEMWAL write waits for them (flushVLOGBuf), and so
			// does the commit before it returns and lets readers in.
			ptrs, err := db.vlog.appendBatchOneHLCAsync(largeValues, curHLC, !db.cfg.OmitMemWalFsync, x)
			defer func() {
				if werr := db.vlog.waitSync(); werr != nil && err == nil {
					err = werr
				}
			}()
			if err != nil {
				return HLCInterval{}, nil, fmt.Errorf("flexdb: vlog batch append: %w", err)
			}
			for j, idx := range largeIndices {
				e := &s.puts[idx]
				vtyp := e.Vptr.Offset
				// Key stays same.
				e.Value = nil
				e.Vptr = ptrs[j]
				if vtyp != 0 {
					e.Value = mt.vtypBytes(vtyp)
				}
				// Hlc stays same.
			}
		}
	}

	if s.recordsNeedValidation {
		for i := range s.puts {
			if err := validateKV128RecordSizeAfterUserKey(s.puts[i]); err != nil {
				s.puts = nil
				s.aliasKeys = nil
				s.aliasSorted = true
				s.aliasLastKey = ""
				s.keyArena = nil
				s.valueArena = nil
				s.valueBlocks, s.valuesKept = nil, false
				s.keyBytes, s.valueBytes = 0, 0
				s.recordsNeedValidation = false
				s.allValuesAliasKeys = true
				return HLCInterval{}, nil, err
			}
		}
	}

	// Bypass the transaction system entirely - no COW snapshots, no ffMu.RLock,
	// no write buffer tree. Instead, insert directly into the memtable and
	// batch WAL writes under a single mt.memWalMut hold.
	// This amortizes both mutex acquisitions across the entire batch.

	mt.memWalMut.Lock()
	defer mt.memWalMut.Unlock()
	batchWalAppended := false
	if useBulkInitial {
		if len(s.puts) == 0 && len(s.aliasKeys) > 0 {
			if doFsync || s.aliasSorted {
				s.materializeAliasKeys()
				for i := range s.puts {
					s.puts[i].Hlc = curHLC
				}
			} else {
				mt.appendBulkValueIsKeyBatch(s.aliasKeys, curHLC)
				mt.empty.Store(false)
				for _, key := range s.aliasKeys {
					db.rememberKeyBloomLocked(key)
				}
				if wantMetrics {
					if mt.bulk.dirty {
						db.reconcileBulkInitialCountsLocked(mt)
					}
					metrics = db.writeLockHeldSessionMetrics()
				}
				s.puts = nil
				s.aliasKeys = nil
				s.aliasSorted = true
				s.aliasLastKey = ""
				s.keyArena = nil
				s.valueArena = nil
				s.valueBlocks, s.valuesKept = nil, false
				s.keyBytes, s.valueBytes = 0, 0
				s.logicalBytes = 0
				s.recordsNeedValidation = false
				s.allValuesAliasKeys = true
				interv = HLCInterval{Begin: curHLC, Endx: curHLC + 1}
				return
			}
		}
		if doFsync {
			var ok bool
			ok, err = mt.logAppendBatchLocked(s.puts, s.allValuesAliasKeys)
			if err != nil {
				return HLCInterval{}, nil, fmt.Errorf("flexdb: batch append compact memwal: %w", err)
			}
			batchWalAppended = ok
		} else {
			batchWalAppended = true
		}
		if batchWalAppended {
			mt.appendBulkBatch(s.puts, s.allValuesAliasKeys)
			mt.empty.Store(false)
			for i := range s.puts {
				db.rememberKeyBloomLocked(s.puts[i].Key)
			}
			if doFsync && !db.cfg.OmitMemWalFsync {
				if err := mt.logSyncLocked(); err != nil {
					return HLCInterval{}, nil, fmt.Errorf("flexdb: batch sync memwal: %w", err)
				}
			}
			if wantMetrics {
				if mt.bulk.dirty {
					db.reconcileBulkInitialCountsLocked(mt)
				}
				metrics = db.writeLockHeldSessionMetrics()
			}
			s.reuseValueBlocks()
			s.puts = nil
			s.aliasKeys = nil
			s.aliasSorted = true
			s.aliasLastKey = ""
			s.keyArena = nil
			s.valueArena = nil
			s.valueBlocks, s.valuesKept = nil, false
			s.keyBytes, s.valueBytes = 0, 0
			s.logicalBytes = 0
			s.recordsNeedValidation = false
			s.allValuesAliasKeys = true
			interv = HLCInterval{Begin: curHLC, Endx: curHLC + 1}
			return
		}
	}

	s.materializeAliasKeys()
	for i := range s.puts {
		if s.puts[i].Hlc == 0 {
			s.puts[i].Hlc = curHLC
		}
	}

	// flushFull writes the full memtable to FlexSpace and empties it.
	flushFull := func() error {
		if err := mt.logFlushLocked(); err != nil {
			return fmt.Errorf("flexdb: batch flush memwal: %w", err)
		}
		if db.ff.omitRedoLog {
			if err := mt.markInlineReplay(); err != nil {
				return err
			}
		}
		if err := db.flushMemtable(x); err != nil {
			return fmt.Errorf("flexdb: batch flush memtable: %w", err)
		}
		if err := db.cache.flushDirtyPages(); err != nil {
			return fmt.Errorf("flexdb: batch flush dirty pages: %w", err)
		}
		db.persistCounters()
		db.ff.Sync()

		mt.clearData(x)
		db.flushSeq++
		return nil
	}

	if !batchWalAppended && len(s.puts) > 0 {
		batchMemSize := int64(0)
		for i := range s.puts {
			batchMemSize += int64(kvSizeApprox(&s.puts[i]))
		}
		// Shared (x false), the batch fits, or a View is open and the
		// memtable grows past its target (lockShared): no inline flush.
		if x && mt.size.Load()+batchMemSize >= memtableCap && batchMemSize < memtableCap && !mt.empty.Load() {
			// The batch fits an empty memtable: empty this one first,
			// rather than flush it partway through the batch, which
			// would make the batch's first part durable on its own.
			if err := flushFull(); err != nil {
				return HLCInterval{}, nil, err
			}
		}
		if !x || mt.size.Load()+batchMemSize < memtableCap {
			var ok bool
			ok, err = mt.logAppendBatchLocked(s.puts, s.allValuesAliasKeys)
			if err != nil {
				return HLCInterval{}, nil, fmt.Errorf("flexdb: batch append compact memwal: %w", err)
			}
			batchWalAppended = ok
		}
	}

	// A batch that fits in the memtable, whose MEMWAL records are already
	// appended, goes into the memtable in one step, on several cores; the
	// loop below then does the rest for each entry with what its put
	// returned.
	var batchRes []memPutResult
	if batchWalAppended && !useBulkInitial {
		batchRes = mt.putBatchX(s.puts, x)
		defer mt.releaseBatchResults(batchRes)
	}

	// The old states. A key's is used only if its put replaces nothing
	// in the active memtable (a put that replaces a version takes the
	// old state from it). After the one-step insert, so, a key whose put
	// replaced one needs none, and the rest are looked up below the
	// active memtable, which the batch's puts do not change. Otherwise
	// the lookups come before any insert, through every layer. In key
	// order, so random-key batches do not thrash the interval cache.
	if len(lookupOrder) > 0 {
		var nh memSparseIndexTreeHandler
		for _, j := range lookupOrder {
			idx := largeIndices[j]
			var oldKV KV
			var oldFound bool
			if batchRes != nil {
				if batchRes[idx].replaced {
					continue
				}
				oldKV, oldFound = db.lookupOldBelowActive(s.puts[idx].Key, &nh, x)
			} else {
				oldKV, oldFound, _, _ = db.lookupOldKVAndVPtrWithHintNoBloom(s.puts[idx].Key, &nh, x)
			}
			if oldFound {
				largeOldStates[j] = kvToState(oldKV)
			} else {
				largeOldStates[j] = ksNotExists
			}
		}
	}

	// A batch whose records do not fit one MEMWAL record is written one
	// record a key, and the buffer goes to the file each time it fills:
	// the records are bracketed as a transaction, which recovery replays
	// whole or not at all. Only a batch larger than a whole memtable is
	// flushed partway through, and so made durable in parts.
	walTxn := false
	if !batchWalAppended && len(s.puts) > 1 {
		if err := mt.logAppendWalRecordTypeLocked(MEMWAL_BEGIN_TXN); err != nil {
			return HLCInterval{}, nil, fmt.Errorf("flexdb: batch begin memwal txn: %w", err)
		}
		walTxn = true
		defer func() {
			// on an error partway, close the bracket over what the
			// memtable has, so the MEMWAL stays well formed
			if walTxn {
				mt.logAppendWalRecordTypeLocked(MEMWAL_COMMIT_TXN)
			}
		}()
	}

	largeLookupIdx := 0
	// Set by a flush partway through the batch: the old states looked
	// up before it say nothing of what the flush wrote below.
	largeLookupsStale := false
	for idx := 0; idx < len(s.puts); idx++ {

		if x && mt.size.Load() >= memtableCap {
			// Memtable full - flush inline: the batch is larger than a
			// memtable, and its transaction ends with this part.
			if walTxn {
				if err := mt.logAppendWalRecordTypeLocked(MEMWAL_COMMIT_TXN); err != nil {
					return HLCInterval{}, nil, fmt.Errorf("flexdb: batch commit memwal txn: %w", err)
				}
				walTxn = false
			}
			if err := flushFull(); err != nil {
				return HLCInterval{}, nil, err
			}
			largeLookupsStale = true
			if err := mt.logAppendWalRecordTypeLocked(MEMWAL_BEGIN_TXN); err != nil {
				return HLCInterval{}, nil, fmt.Errorf("flexdb: batch begin memwal txn: %w", err)
			}
			walTxn = true
		}
		putKV := s.puts[idx]
		newState := kvToState(putKV)
		largeOldLookupDone := false
		largeOldState := ksNotExists
		largeOldKeyBloomAdded := false
		if !useBulkInitial && largeLookupIdx < len(largeIndices) && largeIndices[largeLookupIdx] == idx {
			// After a flush partway through, the key may have a
			// version below that its lookup did not see (the same
			// key earlier in this batch): it goes the way of a key
			// with no lookup, by the bloom filter, which has every
			// key the batch has put, to be counted at the next flush.
			if !largeLookupsStale {
				largeOldState = largeOldStates[largeLookupIdx]
				if largeOldState == ksNotExistsKeyBloomAdded {
					largeOldState = ksNotExists
					largeOldKeyBloomAdded = true
				}
				largeOldLookupDone = true
			}
			largeLookupIdx++
		}

		if !batchWalAppended {
			if err := mt.logAppendKVLocked(putKV); err != nil {
				return HLCInterval{}, nil, fmt.Errorf("flexdb: batch append memwal key=%q: %w", putKV.Key, err)
			}
		}
		var old KV
		var replaced bool
		switch {
		case batchRes != nil:
			old, replaced = batchRes[idx].old, batchRes[idx].replaced
		case useBulkInitial:
			old, replaced = mt.putBulk(putKV)
		default:
			old, replaced = mt.put(putKV, x)
		}
		mt.empty.Store(false)
		oldState := ksNotExists
		oldKV := old
		oldKVFound := replaced
		if replaced {
			oldState = kvToState(old)
		} else if !useBulkInitial {
			if largeOldLookupDone && largeOldState != ksNotExists {
				// The key has a FlexSpace version: count optimistically and
				// correct at flush, like every write (pending_keystate.go).
				db.deferKeyState(putKV)
				continue
			} else if !largeOldLookupDone && db.belowMayExist() && db.keyBloomMayExistLocked(putKV.Key, x) {
				db.deferKeyState(putKV)
				continue
			}
		}
		if autoVacuumEnabled {
			db.noteAutoVacuumObsoleteKV(oldKV, oldKVFound, putKV)
		}
		if !useBulkInitial {
			db.adjustKeyCounters(oldState, newState)
		}
		if oldState == ksNotExists && !largeOldKeyBloomAdded {
			db.rememberNewKeyBloomLocked(putKV.Key)
		}
	}

	mt.empty.Store(false)

	if walTxn {
		walTxn = false
		if err := mt.logAppendWalRecordTypeLocked(MEMWAL_COMMIT_TXN); err != nil {
			return HLCInterval{}, nil, fmt.Errorf("flexdb: batch commit memwal txn: %w", err)
		}
	}

	if testHookBatchApplied != nil {
		testHookBatchApplied()
	}

	// Batch WAL writes for this chunk under a single logMu hold.

	// WAL stores VPtrs for large values (VLOG was fsynced above).

	if doFsync && !db.cfg.OmitMemWalFsync {
		if err := mt.logSyncLocked(); err != nil { // here in Batch.Commit(doFsync=true)
			return HLCInterval{}, nil, fmt.Errorf("flexdb: batch sync memwal: %w", err)
		}
	}

	// make ready for immediate reuse after a Commit.
	s.reuseValueBlocks()
	s.puts = nil
	s.aliasKeys = nil
	s.aliasSorted = true
	s.aliasLastKey = ""
	s.keyArena = nil
	s.valueArena = nil
	s.valueBlocks, s.valuesKept = nil, false
	s.keyBytes, s.valueBytes = 0, 0
	s.logicalBytes = 0
	s.recordsNeedValidation = false
	s.allValuesAliasKeys = true

	if wantMetrics {
		if useBulkInitial && mt.bulk.dirty {
			db.reconcileBulkInitialCountsLocked(mt)
		}
		metrics = db.writeLockHeldSessionMetrics()
	}
	interv = HLCInterval{Begin: curHLC, Endx: curHLC + 1}
	return
}

// lockShared stops the writers and takes a read stripe, if the batch can
// commit that way: it reports whether it did. It cannot when the commit
// needs the database to itself: an inline flush (the batch does not fit
// the memtable), the bulk initial load, a snapshot, auto-vacuum, a
// database closed or faulted, metrics, or a memtable that keeps one
// version of a key (wormhole). But while a View is open a batch that does
// not fit is not flushed inline, as that would wait for the View, perhaps
// the caller's own: it commits past the target, and the flusher is asked
// for room; at the hard cap it fails with ErrMemoryFull (as beginWrite).
func (s *Batch) lockShared(wantMetrics bool) (bool, uint32, error) {
	db := s.db
	l := &db.topMutRW
	if wantMetrics || l.viewStopsWriters || !db.allowReads.Load() ||
		s.err != nil {
		return false, 0, nil
	}
	size := int64(0)
	for i := range s.puts {
		size += int64(kvSizeApprox(&s.puts[i]))
	}
	for _, k := range s.aliasKeys {
		size += int64(kvSizeApprox(&KV{Key: k, Value: []byte(k)}))
	}
	r := l.lockStopWriters()
	mt := db.mt
	if db.closed || db.snapshotFault != nil || db.restoreID != "" || db.snap != nil ||
		mt == nil || db.bulkInitialFastPathEligibleLocked(mt) {
		l.unlockStopWriters(r)
		return false, 0, nil
	}
	if sz := mt.size.Load() + size; sz >= memtableCap {
		if !db.viewsOpen() {
			l.unlockStopWriters(r)
			return false, 0, nil
		}
		if sz >= memtableHardCap {
			l.unlockStopWriters(r)
			return false, 0, ErrMemoryFull
		}
		db.kickFlush()
	}
	return true, r, nil
}

// Reset forgets any existing queued up puts.
func (s *Batch) Reset() {
	s.puts = nil
	s.aliasKeys = nil
	s.aliasSorted = true
	s.aliasLastKey = ""
	s.keyArena = nil
	s.valueArena = nil
	s.valueBlocks, s.valuesKept = nil, false
	s.keyBytes, s.valueBytes = 0, 0
	s.logicalBytes = 0
	s.recordsNeedValidation = false
	s.allValuesAliasKeys = true
	s.err = nil
}

// Close forgets any existing queued up puts, and
// frees any other resources associated with the Batch.
func (s *Batch) Close() {
	s.puts = nil
	s.aliasKeys = nil
	s.aliasSorted = true
	s.aliasLastKey = ""
	s.keyArena = nil
	s.valueArena = nil
	s.valueBlocks, s.valuesKept = nil, false
	s.keyBytes, s.valueBytes = 0, 0
	s.logicalBytes = 0
	s.recordsNeedValidation = false
	s.allValuesAliasKeys = true
	s.err = nil
}

// ====================== KV type ======================

// KV is a key-value pair. Tombstones are marked by Vptr.Length == rawVlenTombstone.
// A zero-length Value with Vptr.Length == 0 is a live key with no value bytes.
// Nil and empty value slices are intentionally equivalent; only Delete writes
// the tombstone sentinel.
//
// When Vptr.Length > vlogInlineThreshold (== 64), the value is stored in the VLOG file
// and Vptr contains the location. Use kv.HasVPtr() to test this.
//
// KV is currently 64 bytes, a cache line on most systems. Be very wary of
// making it any bigger, as this could really slow things down.
//
// The Key is just a string. There is no loss of generality over []byte,
// just advantages: a) being immutable, we can avoid slow copies;
// and being smaller (2 words, not 3) than a []byte our KV now
// fits in one 64B cache line. Moreover users cannot corrupt
// the Key, so it is safe to return from our internal caches.
// The technical reason memory-mapped systems must use []byte
// keys is that they are read straight from a read-only
// memory map. Since we do not use a memory-mapped design
// we can get compile time safety, cache speed, and the benefits of
// immutability by making Key a string.
type KV struct {
	Key string

	// Important encoding INVARIANTS for the uint64 Vtyp: to avoid
	// going over the cache-line friendly 64-byte size of struct KV,
	// the Vtype information is encoded in two different ways,
	// depending on the size of the Value.
	//
	// When Vptr.Length <= vlogInlineThreshold(64), then the .Value field holds the inline
	// value, and Vptr.Offset holds the Vtyp, and Vptr.Length == len(KV.Value).
	//
	// When vlogInlineThreshold(64) < Vptr.Length < rawVlenTombstone(^0),
	// then KV.Value holds the 8 bytes of the uint64 Vtyp (value type).
	//
	// The important new rule is that you must key off the Vptr.Length before you know
	// how to interpret the Value field at all.
	Value []byte

	// Vptr.Length <= vlogInlineThreshold(64) means inline Value. In this case,
	//                  Vptr.Offset is re-purposed used for Vtyp (value type uint64 information)
	// Vptr.Length >  vlogInlineThreshold(64) and < rawVlenTombstone: means real VLOG pointer.
	// Vptr.Length == rawVlenTombstone(^0, all bits set uint64) means tombstone.
	Vptr VPtr

	Hlc HLC // hybrid logical clock timestamp. LSN like per mini batch, but has big gaps.
}

// HasVPtr returns true if the value is stored in the VLOG file.
// Real VLOG entries always have Length > vlogInlineThreshold(64) and < rawVlenTombstone
func (kv *KV) HasVPtr() bool {
	return kv.Vptr.Length > vlogInlineThreshold && kv.Vptr.Length < rawVlenTombstone
}

// Vtyp extracts value-type information from the KV. Due to the
// 64B size restriction on KV, we encode the vtyp in two different
// ways depending on whether the value is inline (vtyp is in kv.Vptr.Offset)
// or a large VLOG value (vtyp is in kv.Value which is exactly 8 bytes).
// Tombstones always have a vtyp of 0.
func (kv *KV) Vtyp() uint64 {
	if kv.Vptr.Length == rawVlenTombstone {
		return 0
	}
	if kv.Vptr.Length > vlogInlineThreshold {
		if len(kv.Value) != 8 {
			// allow typ 0 to not be skipped on disk.
			return 0
		}
		return getUint64(kv.Value)
	}
	return kv.Vptr.Offset
}

func (z *KV) String() (r string) {
	r = "&KV{\n"
	r += fmt.Sprintf("    Key: %v,\n", z.Key)
	r += fmt.Sprintf("  Value: %v,\n", string(z.Value))
	r += fmt.Sprintf("   Vptr: %v,\n", z.Vptr)
	r += fmt.Sprintf("HasVPtr: %v,\n", z.HasVPtr())
	r += fmt.Sprintf("    Hlc: %v,\n", z.Hlc.String())
	r += "}\n"
	return
}

// HLCInterval represents a half-open interval [Begin, Endx) of HLC timestamps
// assigned during a Batch.Commit.
type HLCInterval struct {
	Begin HLC // first HLC assigned
	Endx  HLC // exclusive upper bound (one past last)
}

func kvLess(a, b KV) bool { return a.Key < b.Key }

// kvSizeApprox returns the approximate in-memory size of a KV (matches C kv_size).
func kvSizeApprox(kv *KV) int {
	size := 24 + len(kv.Key) + len(kv.Value)
	if len(kv.Value) > 0 &&
		len(kv.Value) == len(kv.Key) &&
		unsafe.StringData(kv.Key) == unsafe.SliceData(kv.Value) {
		size -= len(kv.Value)
	}
	return size
}

// isTombstone returns true if this KV is a deletion marker.
// A tombstone is marked by the sentinel VPtr.Length == rawVlenTombstone.
func (kv *KV) isTombstone() bool {
	return kv.Vptr.Length == rawVlenTombstone
}

// Large returns true if this KV's value is stored in the VLOG
// (too large for inline storage). Use db.FetchLarge(kv) to
// retrieve the value bytes.
func (kv *KV) Large() bool {
	x := kv.Vptr.Length
	return vlogInlineThreshold < x && x < rawVlenTombstone
}

// ====================== KV128 encoding ======================
// Format: Vptr.Offset (8 bytes) ||
//         Vptr.Length (8 bytes) ||
//         varint(klen) (up to 10 bytes) ||
//            key_bytes (klen bytes) ||
//         inline value_bytes if Vptr.Length <= vlogInlineThreshold(64) [0-64 bytes] ||
//         HLC ||
//         CRC32c
// Standard LEB128 (same as Go's encoding/binary.PutUvarint).
//
// The high sentinel rawVlenTombstone is unlikely to collide with
// a real value since that would require a value of length of about 2^64 - 1.

// rawVlenTombstone is the sentinel value stored in VPtr.Length
// to mark a KV as a tombstone. The value is
// 0xFFFF FFFF FFFF FFFF - sentinel for tombstone
const rawVlenTombstone uint64 = ^uint64(0)

func kv128Encode(buf []byte, kv KV) []byte {

	recordStart := len(buf)

	var vptrBuf [vptrSize]byte
	kv.Vptr.encode(vptrBuf[:])
	buf = append(buf, vptrBuf[:]...)

	var hdr [20]byte
	n := binary.PutUvarint(hdr[:], uint64(len(kv.Key)))
	buf = append(buf, hdr[:n]...)
	buf = append(buf, kv.Key...)
	if kv.Vptr.Length <= vlogInlineThreshold {
		buf = append(buf, kv.Value...)
	}
	// Append 8-byte HLC (big-endian)
	var hlcBuf [8]byte
	binary.BigEndian.PutUint64(hlcBuf[:], uint64(kv.Hlc))
	buf = append(buf, hlcBuf[:]...)
	// Append 4-byte CRC32C of all preceding record bytes
	var crcBuf [4]byte
	binary.LittleEndian.PutUint32(crcBuf[:], crc32.Checksum(buf[recordStart:], crc32cTable))
	buf = append(buf, crcBuf[:]...)
	return buf
}

func kv128EncodedSize(kv KV) int {

	const hlc_plus_crc = 12
	if kv.isTombstone() || kv.HasVPtr() {
		// no inline value bytes
		return vptrSize + varintSize(uint64(len(kv.Key))) + len(kv.Key) + hlc_plus_crc
	}

	// size if VLOG entry VPtr
	sz := vptrSize + varintSize(uint64(len(kv.Key))) + len(kv.Key) + hlc_plus_crc

	vn := len(kv.Value)
	if vn <= vlogInlineThreshold {
		// inline value
		sz += vn
	}
	return sz
}

func kv128Decode(src []byte) (kv KV, n int, ok bool) {
	if len(src) < vptrSize {
		return
	}
	kv.Vptr = decodeVPtr(src[:vptrSize])

	klen64, kn := binary.Uvarint(src[vptrSize:])
	if kn <= 0 {
		return
	}
	maxInt := int(^uint(0) >> 1)
	if klen64 > uint64(maxInt-vptrSize-kn-8-4) {
		return
	}
	klen := int(klen64)
	hdr := vptrSize + kn // header includes the Vptr bytes and the key length.

	vn := kv.Vptr.Length
	if vn == rawVlenTombstone || vn == 0 || vn > vlogInlineThreshold {
		// tombstone, zero-length value, or VLOG pointer
		total := hdr + klen + 8
		if len(src) < total+4 {
			return
		}
		if crc32.Checksum(src[:total], crc32cTable) != binary.LittleEndian.Uint32(src[total:total+4]) {
			return
		}
		kv.Key = string(src[hdr : hdr+klen])
		kv.Hlc = HLC(binary.BigEndian.Uint64(src[total-8 : total]))
		return kv, total + 4, true
	}
	// INVAR: we have inline value bytes of length vn
	vlen := int(vn)
	total := hdr + klen + vlen + 8
	if len(src) < total+4 {
		return
	}
	if crc32.Checksum(src[:total], crc32cTable) != binary.LittleEndian.Uint32(src[total:total+4]) {
		return
	}
	kv.Key = string(src[hdr : hdr+klen])
	kv.Value = make([]byte, vlen)
	copy(kv.Value, src[hdr+klen:hdr+klen+vlen])
	kv.Hlc = HLC(binary.BigEndian.Uint64(src[total-8 : total]))
	return kv, total + 4, true
}

// kv128SizePrefix reads just the varint header to determine the total encoded size
// (including the trailing 4-byte CRC32C).
func kv128SizePrefix(src []byte) (int, bool) {
	if len(src) < vptrSize+1 {
		return 0, false
	}
	vptr := decodeVPtr(src[:vptrSize])

	klen64, kn := binary.Uvarint(src[vptrSize:])
	if kn <= 0 {
		return 0, false
	}
	maxInt := int(^uint(0) >> 1)
	base := vptrSize + kn + 8 + 4
	if klen64 > uint64(maxInt-base) {
		return 0, false
	}
	klen := int(klen64)
	vn := vptr.Length

	if vn == rawVlenTombstone || vn == 0 || vn > vlogInlineThreshold {
		// no inline value bytes
		return base + klen, true
	}
	if vn > uint64(maxInt-base-klen) {
		return 0, false
	}
	return base + klen + int(vn), true
}

func varintSize(v uint64) int {
	if v == 0 {
		return 1
	}
	return (bits.Len64(v) + 6) / 7
}

// ====================== File tag helpers ======================
// Tag format (16-bit): bit 0 = is_anchor, bits 1-7 = unsorted write count

func flexdbTagGenerate(isAnchor bool, unsorted uint8) uint16 {
	t := uint16(unsorted&0x7f) << 1
	if isAnchor {
		t |= 1
	}
	return t
}

func flexdbTagIsAnchor(tag uint16) bool  { return tag&1 != 0 }
func flexdbTagUnsorted(tag uint16) uint8 { return uint8((tag >> 1) & 0x7f) }

func (db *FlexDB) clearInteriorAnchorTags(anchorLoff uint64, psize uint64) error {
	if psize <= 1 || db == nil || db.ff == nil || db.ff.tree == nil {
		return nil
	}
	fp := db.ff.tree.PosGet(anchorLoff)
	if !fp.Valid() {
		return nil
	}
	end := anchorLoff + psize
	var loffs []uint64
	fp.ForwardExtent()
	for fp.Valid() {
		loff := fp.GetLoff()
		if loff >= end {
			break
		}
		if tag, ok := fp.GetTag(); ok && flexdbTagIsAnchor(tag) {
			loffs = append(loffs, loff)
		}
		fp.ForwardExtent()
	}
	for _, loff := range loffs {
		if err := db.ff.setTagR(loff, 0, false); err != nil {
			return err
		}
	}
	return nil
}

func (db *FlexDB) updateAnchorPage(anchor *dbAnchor, anchorLoff uint64, buf []byte, oldPSize uint32) (int, error) {
	if anchor == nil {
		return -1, fmt.Errorf("flexdb: cannot update nil anchor at loff=%d", anchorLoff)
	}
	anchor.pageWrite()
	tag := flexdbTagGenerate(true, anchor.unsorted)
	n, err := db.ff.updateR(buf, anchorLoff, uint64(len(buf)), uint64(oldPSize), tag)
	if err != nil {
		return -1, fmt.Errorf("flexdb: update anchor page key=%q loff=%d oldPSize=%d newPSize=%d tag=0x%04x: %w",
			anchor.key, anchorLoff, oldPSize, len(buf), tag, err)
	}
	if err := db.clearInteriorAnchorTags(anchorLoff, uint64(len(buf))); err != nil {
		return -1, fmt.Errorf("flexdb: clear interior anchor tags key=%q loff=%d psize=%d: %w",
			anchor.key, anchorLoff, len(buf), err)
	}
	return n, nil
}

// ====================== CRC32C / fingerprint ======================

var crc32cTable = crc32.MakeTable(crc32.Castagnoli)

func kvCRC32(key string) uint32 {
	if len(key) == 0 {
		return crc32.Checksum(nil, crc32cTable)
	}
	b := unsafe.Slice(unsafe.StringData(key), len(key))
	return crc32.Checksum(b, crc32cTable)
}

func (db *FlexDB) rememberKeyBloomLocked(key string) {
	if db.keyBloom != nil {
		db.keyBloom.addString(key)
	}
}

func (db *FlexDB) rememberNewKeyBloomLocked(key string) {
	if db.keyBloom != nil && db.keyBloomComplete {
		db.keyBloom.addStringKnownAbsent(key)
	}
}

func (db *FlexDB) keyBloomMayExistLocked(key string, x bool) bool {
	if !db.keyBloomComplete || db.keyBloom == nil {
		return true
	}
	return db.keyBloom.mayContainString(key)
}

func cachePartitionID(key string) int {
	return int(kvCRC32(key) & uint32(intervalCachePartitionMask))
}

func dupBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	dup := make([]byte, len(b))
	copy(dup, b)
	return dup
}

// note: DisableVLOG bool is not supported any longer. This options was
// removed from the Config.

// MemtableKind selects the in-memory table used for post-AllowReads writes.
// Initial read-disabled bulk loading continues to use the bulk ingest builder
// and is unaffected by this setting.
type MemtableKind int

const (
	// the 0 will be the default:

	// MemtableKeyStable uses the keyStable ordered table.
	MemtableKeyStable MemtableKind = 0

	// MemtableWormhole uses the wormhole ordered table.
	//
	// For tightly mixed reads and writes instead of batches of writes
	// and batches of reads, wormhole will likely be better. But
	// most other workloads, the keyStable will be faster.
	// See the top of keystable.go for benchmark summary.
	MemtableWormhole MemtableKind = 1
)

func (k MemtableKind) valid() bool {
	return k == MemtableWormhole || k == MemtableKeyStable
}

func (k MemtableKind) String() string {
	switch k {
	case MemtableWormhole:
		return "wormhole"
	case MemtableKeyStable:
		return "keystable"
	default:
		return fmt.Sprintf("unknown(%d)", int(k))
	}
}

// Config allows configuration of a FlexDB.
type Config struct {
	CacheMB uint64 // default 32 (for 32 MB)

	// VLOGMinCompressBytes: values in the VLOG shorter than this are
	// stored uncompressed. A read of a compressed value decompresses it
	// and checks a second CRC each time, so a scan of small compressible
	// values runs faster uncompressed (about 1.5x for 256-byte values),
	// at the cost of their room on disk (about 2x for such values).
	// 0: compress every value the VLOG holds that compression shrinks.
	VLOGMinCompressBytes int

	// VLOGCompression is how new VLOG values are compressed: the codec
	// and its level (VLOGCompressionNone, VLOGCompressionMinLZFastest
	// ... VLOGCompressionS2Best). The zero value is the default, minlz
	// at its fastest level. Values already written keep their codec and
	// read back whatever this says.
	VLOGCompression VLOGCompression

	// NoDisk runs the entire database in-memory using MemVFS.
	// No files are created on disk. Useful for testing.
	NoDisk bool

	// FS overrides the filesystem implementation. When nil, RealVFS{}
	// is used (or MemVFS if NoDisk is true). Allows injecting a
	// custom VFS for testing (e.g. fault injection).
	FS vfs.FS

	// OmitFlexSpaceOpsRedoLog skips FlexSpace redo-log writes and instead
	// calls SyncCoW() on every Sync(). This eliminates ~0.86x write
	// amplification from the redo log at the cost of slightly more CoW
	// tree page writes. The net effect is lower total write amp (~3.2x
	// vs ~4.1x).
	OmitFlexSpaceOpsRedoLog bool

	// LowBlockUtilizationPct sets the threshold (0.0–1.0) for counting
	// blocks as "low utilization" in Metrics.BlocksWithLowUtilization.
	// A block whose live bytes / FLEXSPACE_BLOCK_SIZE is below this
	// fraction is counted. Default 0.25 (25%) when zero.
	LowBlockUtilizationPct float64

	// OmitMemWalFsync true means we do not durably fdatasync FLEXDB.MEMWAL.
	// This is useful for batch loading a lot of data quickly, and then doing
	// one fsync at the end for durability. The proviso of course is that
	// if your process crashes you have no intermediate state and have to
	// start again at the beginning; which may be fine. True also disables
	// the LARGE.VLOG fsyncs until db.Sync() is called.
	OmitMemWalFsync bool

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

	// DisableBackgroundFlush disables the background flush worker goroutine.
	// When true, memtable flushes only happen on explicit Sync() or Close() calls.
	// This is useful for fuzz testing where background goroutines can crash
	// the entire fuzz worker subprocess if they panic (the test's recover()
	// only catches panics on the test goroutine, not background goroutines).
	DisableBackgroundFlush bool

	// BackgroundFlushInterval controls how often the background flush worker
	// wakes up to flush the memtable. If zero or negative, the default is 5s.
	// DisableBackgroundFlush still disables the worker entirely.
	BackgroundFlushInterval time.Duration

	// MemtableKind selects the in-memory table used for ordinary writes after
	// AllowReads. The zero value is MemtableWormhole. Set MemtableKeyStable
	// to compare against the older keyStable implementation.
	MemtableKind MemtableKind

	// PaddedSplits controls whether treeInsertAnchor pads both split
	// halves to slottedPageMaxSize. Default false uses tight encoding,
	// which cuts space amplification substantially. When true, the old
	// padded behavior is used (useful for A/B comparison).
	// Padding allows in-place additions to a slotted page to
	// occur, making key updates more efficient. The trade-off
	// is pre-allocating space for new additions.
	PaddedSplits bool

	// AutoVacuumPct enables background vacuum when > 0. The value is the
	// fraction of deleted logical bytes over resident+deleted bytes that
	// should trigger automatic VacuumVLOG and VacuumKV. Values above 1 are
	// clamped to 1. The default of 0 means off (no auto-vacuuming).
	AutoVacuumPct float64

	// AutoVacuumDeletedAboveKB is the minimum deleted logical data threshold
	// before AutoVacuumPct can trigger. If AutoVacuumPct > 0 and this is zero
	// or negative, the default is 100 MB.
	AutoVacuumDeletedAboveKB int64
}

// PiggybackGCStats tracks statistics for piggyback GC runs.
type PiggybackGCStats struct {
	LastGCTime     time.Time
	LastGCDuration time.Duration
	TotalGCRuns    int64
}

// ====================== FlexDB ======================

// FlexDB is a persistent ordered key-value store backed by FlexSpace.
type FlexDB struct {
	// ridxPub is the reader index as last published (readerindex.go).
	ridxPub atomic.Pointer[readerIndex]
	// mset: the memtables as last published (publishMemSet).
	mset atomic.Pointer[memSet]
	// heldViews: entries whose views wait for the next reader index
	// (holdView). The lower layer's writer's.
	heldViews []*intervalCacheEntry

	// locQ: anchors whose entries were evicted, for publishLower to
	// publish their pages' locations (anchorLoc).
	locMu sync.Mutex
	locQ  []*dbAnchor
	// locGCGen is ff.gcGen as of the last publishLower, which locates
	// again every located anchor when a GC has made their locations
	// stale. Writer only.
	locGCGen uint64

	// testHookPublishLower runs in publishLower before (0) the reader
	// index is stored and after (1) the held views are published;
	// testHookLowerHit in lowerHit after the anchor is found.
	testHookPublishLower func(stage int)
	testHookLfRows       func()
	// stripeReads counts the point reads and interval loads that fell
	// back to a read stripe (the lower layer neither cached nor located,
	// or the fast gate closed).
	stripeReads atomic.Int64
	// testHookInstallRead in lowerMiss before it caches the rows it read.
	testHookInstallRead func()
	testHookLowerHit    func()
	testHookLowerMiss   func()

	// hlc must be first field for 64-bit alignment on 32-bit architectures.
	hlc HLC // hybrid logical clock for timestamping every KV
	// Every write ticks hlc. Keep the fields every write only reads
	// (closed, snap, ...) off its cache line.
	_ [56]byte

	mergeOrder                    uint64
	closed                        bool // idempotent Close.
	directoryLock                 io.Closer
	snapshotLifetime              sync.Mutex // serializes Close with an End building outside topMutRW
	snap                          *activeSnapshot
	snapState                     snapshotState
	restoreID, restoreFingerprint string
	snapshotIO                    snapshotIOCounters
	snapshotFault                 error
	snapshotSegmentSize           int64

	Path string
	cfg  Config
	vfs  vfs.FS

	piggyGCStats PiggybackGCStats

	ff   *FlexSpace // underlying FlexSpace
	vlog *valueLog  // append-only value log for large values (nil if disabled)

	// Value blocks of committed batches, for the next ones (Batch.copyValue).
	valueBlocksMu   sync.Mutex
	freeValueBlocks [][]byte

	// The long-lived readers of scattered VLOG values for scans
	// (vlog_scatter.go), started when first needed and stopped by Close.
	vlogReadersMu      sync.Mutex
	vlogReaderPool     *vlogReaderPool
	vlogReadersStopped bool
	tree               *memSparseIndexTree // in-memory sparse index (rebuilt on open)
	cache              *intervalCache

	// topMutRW is the locking of NEW_LOCKING.md (locks.go). The name is
	// from the sync.RWMutex it replaced.
	topMutRW dbLocks

	// belowMaybe is false only when there is nothing below the active
	// memtable: no frozen memtable and an empty FlexSpace. Concurrent
	// writers read it; see refreshBelowMaybe.
	belowMaybe atomic.Bool

	// The size of the last committed Batch, which the next starts at.
	batchHintPuts, batchHintKeyBytes, batchHintValueBytes atomic.Int64

	// flushPauses counts the turns a background flush has left readers
	// between its chunks (doFlush).
	flushPauses atomic.Int64
	// flushYields counts the times a background flush has let a waiting
	// View or maintenance operation in between two chunks.
	flushYields atomic.Int64
	// flushGroups counts the groups (one anchor interval's worth of
	// memtable entries) a flush has installed in FlexSpace.
	flushGroups atomic.Int64
	// flushKeys counts the memtable entries those groups held.
	flushKeys atomic.Int64

	// exclEpoch counts releases of the exclusive lock. sharedWritesOff
	// is set, at each release, when writes have to take the exclusive
	// lock (beginWrite), so a Put can tell before it holds anything.
	exclEpoch       atomic.Uint64
	sharedWritesOff atomic.Bool

	// wscratch[w] belongs to the holder of write stripe w.
	wscratch []writeScratch

	// mvcc is the visibility watermark (mvcc.go, MVCC.md section 3.1).
	mvcc mvccState
	// testHookApplied, if set, runs in a concurrent write after its
	// version is in the memtable and before its reservation is cleared.
	testHookApplied func(h HLC)
	// testHookGetSnap, if set, runs in a Get once it has its snapshot,
	// before it looks anything up.
	testHookGetSnap func()

	allowReads atomic.Bool

	keyBloom         *keyBloom
	keyBloomComplete bool

	mt *memtable // the active memtable

	// frozen is the memtable being flushed in the background, or nil. It
	// is immutable. Readers search the active memtable, then this, then
	// FlexSpace. See NEW_LOCKING.md and memtable_frozen.go.
	frozen *memtable

	// spare is a dropped frozen memtable, kept for a later rotation so its
	// buffers are reused. A View may still be reading it: it is emptied
	// and reused only once a grace period begun after spareDropE, the
	// epoch read after it was dropped, has ended (reuse_safe in
	// formal/lean/NewLocking/MVCC.lean); until then a rotation makes a
	// new memtable. spareFresh: no reader ever had it (a memtable made
	// for a rotation that failed), so it needs no grace period. That is
	// not told by spareDropE: the epoch is 0 from Open until the first
	// grace period, and a memtable swapped out by a Rollback then is one
	// that open Views read (TestRolledBackMemtableNotReusedUnderView).
	spare      *memtable
	spareDropE uint64
	spareFresh bool

	// sharedTx is set while a WriteTx runs with readers going on (MVCC.md,
	// section 4.3): the lock-held write paths then take the memtable's
	// and caches' locks (x false). Only that WriteTx runs them meanwhile.
	sharedTx bool
	// rotations counts rotations of the active memtable. Under flushMu.
	rotations uint64

	// exclusiveTx makes every WriteTx take the database to itself (tests).
	exclusiveTx bool

	// openViews counts the open ReadOnlyTx: while there are any, the
	// lower layer's cached rows change copy-on-write (intervalCachePartition.cow).
	openViews atomic.Int64

	// frozenGraced: the flusher's grace period for the frozen memtable
	// has ended (MVCC.md 4.7, G2). Cleared by each rotation.
	frozenGraced bool
	// frozenE is the epoch when the frozen memtable was made: a grace
	// period begun after it is the frozen memtable's (G2;
	// mvccState.graceEndedSince).
	frozenE uint64

	flushSeq      uint64 // incremented on each memtable flush (inline or background)
	dirSyncNeeded bool

	// flush worker
	flushTrigger       chan struct{}
	flushHalt          *idem.Halter
	flushWorkerStarted atomic.Bool

	// scratch buffers (reused; protected by ffMu write lock)
	kvbuf1 []byte
	itvbuf []byte
	// pageEnc holds a slotted page encoded for FlexSpace to copy at once
	// (encodePage: flushDirtyPages, treeInsertAnchor), so a flush does
	// not allocate a page per dirty interval.
	pageEnc []byte
	// flushGroupBuf is flushMemtableChunk's group of memtable entries,
	// kept from chunk to chunk (the flusher holds flushMu).
	flushGroupBuf []KV

	// Write-byte counters (accessed atomically)
	MemWALBytesWritten  int64 // WAL (FLEXDB.MEMWAL) bytes written
	MemWALFsyncs        int64 // FLEXDB.MEMWAL SyncData calls
	LogicalBytesWritten int64 // user payload bytes (key+value)

	// Cumulative counters loaded from cowMeta on open.
	// Current total = base + session delta.
	totalLogicalBase  int64
	totalPhysicalBase int64

	autoVacuumDeletedBytes     int64
	autoVacuumVLOGDeletedBytes int64
	autoVacuumRuns             int64
	// autoVacuumKick: a goroutine is checking the trigger for the
	// writers that run with readers going on (maybeKickAutoVacuum).
	autoVacuumKick atomic.Bool
	// autoVacuumNextCheck: the deleted bytes at which the writers next
	// check the trigger, after a check that did not start a vacuum.
	autoVacuumNextCheck atomic.Int64
	// autoVacuumDeferred counts the shared writes whose key's old version
	// is only in FlexSpace (memtable.deferKeyLocked); at
	// autoVacuumNextDeferred of them the writers check the trigger.
	autoVacuumDeferred     atomic.Int64
	autoVacuumNextDeferred atomic.Int64
	autoVacuumLastDurMs    int64
	autoVacuumLastErr      string

	// (iterator support - pfSpans are embedded in Iter, no free list needed)

	// Live key counters, kept by the writers and the flusher (C1 to C4,
	// NEW_LOCKING.md section 8). Atomics: Len reads them with no lock.
	liveKeys      atomic.Int64 // total live (non-tombstone) keys = liveBigKeys + liveSmallKeys
	liveBigKeys   atomic.Int64 // keys whose values are in VLOG (HasVPtr=true)
	liveSmallKeys atomic.Int64 // keys with inline values

}

// keyState classifies a key's storage state for live-key counter tracking.
type keyState int8

const (
	ksNotExists keyState = iota
	ksLiveSmall
	ksLiveBig
	ksTombstone
	ksNotExistsKeyBloomAdded
)

func kvToState(kv KV) keyState {
	if kv.isTombstone() {
		return ksTombstone
	}
	if kv.HasVPtr() {
		return ksLiveBig
	}
	return ksLiveSmall
}

// adjustKeyCounters updates the live key counters for an old->new state transition.
func (db *FlexDB) adjustKeyCounters(oldState, newState keyState) {
	if oldState == newState {
		return
	}
	// Atomic: concurrent writers and the flush's installs both count.
	switch oldState {
	case ksLiveSmall:
		db.liveSmallKeys.Add(-1)
		db.liveKeys.Add(-1)
	case ksLiveBig:
		db.liveBigKeys.Add(-1)
		db.liveKeys.Add(-1)
	}
	switch newState {
	case ksLiveSmall:
		db.liveSmallKeys.Add(1)
		db.liveKeys.Add(1)
	case ksLiveBig:
		db.liveBigKeys.Add(1)
		db.liveKeys.Add(1)
	}
}

func (db *FlexDB) noteAutoVacuumObsoleteKV(oldKV KV, oldFound bool, newKV KV) {
	if db.cfg.AutoVacuumPct <= 0 {
		return
	}
	n, vlogN := autoVacuumObsoleteBytes(oldKV, oldFound, newKV)
	if vlogN > 0 {
		atomic.AddInt64(&db.autoVacuumVLOGDeletedBytes, vlogN)
	}
	if n > 0 {
		atomic.AddInt64(&db.autoVacuumDeletedBytes, n)
	}
}

// autoVacuumObsoleteBytes returns the logical bytes (and VLOG entry bytes)
// that replacing oldKV with newKV makes obsolete.
func autoVacuumObsoleteBytes(oldKV KV, oldFound bool, newKV KV) (n, vlogN int64) {
	if !oldFound || oldKV.isTombstone() {
		return 0, 0
	}
	includeKey := newKV.isTombstone()
	if !includeKey && !(oldKV.HasVPtr() && (!newKV.HasVPtr() || oldKV.Vptr != newKV.Vptr)) {
		return 0, 0
	}
	if includeKey {
		n += int64(len(oldKV.Key))
	}
	if oldKV.HasVPtr() {
		n += int64(oldKV.Vptr.Length)
		// At most the entry's size: a compressed value stores fewer bytes.
		vlogN = int64(vlogEntryHeaderSize) + int64(oldKV.Vptr.Length)
	} else {
		n += int64(len(oldKV.Value))
	}
	return n, vlogN
}

// writeLockHeldKeyState checks FlexSpace for a key's state.
// Called when a key is new to the memtable.
// Caller must hold topMutRW.Lock().
func (db *FlexDB) writeLockHeldKeyState(key string) keyState {
	const x = true
	if db.ff.Size() == 0 {
		return ksNotExists
	}
	if !db.keyBloomMayExistLocked(key, true) {
		return ksNotExists
	}
	kv, ok, err := db.getPassthroughKV(key, x)
	if err != nil || !ok {
		return ksNotExists
	}
	return kvToState(kv)
}

// lookupOldKVAndVPtrWithHintNoBloom returns the key's current version from
// the memtable or else FlexSpace; fromMem reports which.
func (db *FlexDB) lookupOldKVAndVPtrWithHintNoBloom(key string, nh *memSparseIndexTreeHandler, x bool) (kv KV, found bool, vp VPtr, fromMem bool) {
	// Check the memtables first (most likely hit for repeated overwrites).
	if kv, ok := db.memGet(key, x); ok {
		if kv.HasVPtr() {
			return kv, true, kv.Vptr, true
		}
		return kv, true, VPtr{}, true
	}
	// Check FlexSpace.
	if db.ff.Size() == 0 {
		return KV{}, false, VPtr{}, false
	}
	kv, ok, _ := db.getPassthroughKVWithHint(key, nh, x)
	if ok && kv.HasVPtr() {
		return kv, true, kv.Vptr, false
	}
	return kv, ok, VPtr{}, false
}

// lookupOldBelowActive is lookupOldKVAndVPtrWithHintNoBloom without the
// active memtable: for a batch, whose old states are used only for keys
// its puts find no version of in the active memtable (a put that
// replaces one takes the old state from it). The frozen memtable still
// counts: a key there may not be in FlexSpace yet.
func (db *FlexDB) lookupOldBelowActive(key string, nh *memSparseIndexTreeHandler, x bool) (KV, bool) {
	if fz := db.frozen; fz != nil {
		if kv, ok := fz.get(key, x); ok {
			return kv, true
		}
	}
	if db.ff.Size() == 0 {
		return KV{}, false
	}
	kv, ok, _ := db.getPassthroughKVWithHint(key, nh, x)
	return kv, ok
}

// LenApprox returns an estimate of the number of live (non-tombstone)
// keys in the database: never below the true count, and over it by at
// most the keys overwritten or deleted since the last flush whose older
// version is below the active memtable (a write does not look below it;
// the flush settles the count). Exact after a flush with no writes since.
// O(1): it reads the counters with no lock, so it never waits for a
// writer. LenExact gives the exact count. Goroutine safe.
func (db *FlexDB) LenApprox() int64 {
	db.requireReadsAllowed()
	live, _, _ := db.liveEstimate()
	return live
}

// LenApproxBigSmall returns LenApprox's estimate partitioned by storage
// location.
// big: keys whose values are stored in the VLOG (> 64 bytes).
// small: keys whose values are stored inline.
// O(1), with no lock. Goroutine safe.
func (db *FlexDB) LenApproxBigSmall() (big int64, small int64) {
	db.requireReadsAllowed()
	_, big, small = db.liveEstimate()
	return
}

// liveEstimate is the live counts as LenApprox estimates them: the
// stored counters, without the pending corrections (liveCounts), read
// with no lock. The three are not read at one instant: under concurrent
// writes live may differ from big+small by the writes in flight.
func (db *FlexDB) liveEstimate() (live, big, small int64) {
	return db.liveKeys.Load(), db.liveBigKeys.Load(), db.liveSmallKeys.Load()
}

// LenExact returns the exact number of live (non-tombstone) keys in the
// database. It stops the writers to read the counters and their pending
// corrections together, so it waits for writes in flight (a large Batch,
// an open WriteTx), and writers wait for it; the corrections may need
// lookups in the lower layer. LenApprox estimates with no wait.
// Goroutine safe.
func (db *FlexDB) LenExact() int64 {
	live, _, _ := db.liveCountsStopped()
	return live
}

// LenBigSmallExact returns LenExact's count partitioned by storage
// location (see LenApproxBigSmall). Goroutine safe.
func (db *FlexDB) LenBigSmallExact() (big int64, small int64) {
	_, big, small = db.liveCountsStopped()
	return
}

// liveCountsStopped is liveCounts with the writers stopped.
func (db *FlexDB) liveCountsStopped() (live, big, small int64) {
	db.requireReadsAllowed()
	w := db.topMutRW.lockStopWriters()
	live, big, small = db.liveCounts()
	db.topMutRW.unlockStopWriters(w)
	return
}

// reconcileBulkInitialCountsLocked computes exact counters for the pristine
// append-only bulk memtable. Caller holds topMutRW.Lock().
func (db *FlexDB) reconcileBulkInitialCountsLocked(m *memtable) {
	if m.bulk.count == 0 {
		db.liveKeys.Store(0)
		db.liveSmallKeys.Store(0)
		db.liveBigKeys.Store(0)
		m.bulk.dirty = false
		return
	}
	m.bulk.ensureIndex()
	var big, small int64
	for _, ref := range m.bulk.index {
		kv := m.bulk.kv(ref)
		if kv.isTombstone() {
			continue
		}
		if kv.HasVPtr() {
			big++
		} else {
			small++
		}
	}
	db.liveBigKeys.Store(big)
	db.liveSmallKeys.Store(small)
	db.liveKeys.Store(big + small)
	m.bulk.dirty = false
}

func (db *FlexDB) materializeBulkInitialXLocked() error {
	if db.mt.bulk.count > 0 && db.ff.Size() > 0 {
		return db.mergeReloadBulkXLocked()
	}
	if db.mt.bulk.count > 0 && db.mt.bulk.dirty {
		db.reconcileBulkInitialCountsLocked(db.mt)
	}
	db.mt.materializeBulk()
	return nil
}

func (db *FlexDB) bulkInitialFastPathEligibleLocked(m *memtable) bool {
	return !db.allowReads.Load() && m.activeLen() == 0
}

func (db *FlexDB) requireReadsAllowed() {
	if !db.allowReads.Load() {
		panic("must call db.AllowReads() first. AllowReads() marks the end of the read-disabled load phase.")
	}
}

// recomputeKeyCountsLocked walks all FlexSpace intervals via the sparse index
// and counts live (non-tombstone) keys. Called once at open time after recovery.
// No locking needed - called before the flush worker is started and before the
// db reference is returned.
func (db *FlexDB) recomputeKeyCountsLocked() {
	var big, small int64
	if db.keyBloom != nil {
		db.keyBloom.reset()
		db.keyBloomComplete = true
	}

	leaf := db.tree.leafHead
	for leaf != nil {
		for i := 0; i < leaf.count; i++ {
			anchor := leaf.anchors[i]
			if anchor == nil || anchor.psize == 0 {
				continue
			}

			// Compute absolute loff for this anchor.
			shift := int64(0)
			n := leaf
			for n.parent != nil {
				shift += n.parent.children[n.parentID].shift
				n = n.parent
			}
			anchorLoff := uint64(anchor.loff + shift)

			partition := db.cache.getPartition(anchor)
			fce, err := partition.getEntry(anchor, anchorLoff, db)
			if err != nil {
				partition.releaseEntry(fce)
				continue
			}
			for _, kv := range fce.kvs {
				db.rememberKeyBloomLocked(kv.Key)
				if kv.isTombstone() {
					continue
				}
				if kv.HasVPtr() {
					big++
				} else {
					small++
				}
			}
			partition.releaseEntry(fce)
		}
		leaf = leaf.next
	}

	db.liveKeys.Store(big + small)
	db.liveBigKeys.Store(big)
	db.liveSmallKeys.Store(small)
}

// OpenFlexDB opens or creates a FlexDB at the given directory path.
// cacheMB is the cache capacity in megabytes.
//
// Every newly opened handle starts in a read-disabled load phase. During this
// phase only Batch.Set(), Batch.SetBytes(), Batch.Delete(), Batch.Commit(), and
// db.Sync() are supported. The optimized bulk builder is used when the database
// is empty; if the directory already contains data, pre-AllowReads batches are
// kept as a sorted reload run and merged into the existing database when
// AllowReads or Sync is called.
//
// The user must call FlexDB.AllowReads() to end the load phase and enable
// Get/Find, singleton Put/Delete, transactions, range deletes, Clear, Merge,
// vacuum, and integrity checks. Violations of this contract panic immediately to
// teach the expected use pattern.
func OpenFlexDB(path string, pCfg *Config) (*FlexDB, error) {

	//fmt.Printf("rnd0 = '%v'\n rnd1 = '%v'\n", cryRand33B(), cryRand33B())
	cfg := Config{
		// set default Config here:
		CacheMB: 32,
	}
	if pCfg != nil {
		cfg = *pCfg
	}
	if cfg.CacheMB == 0 {
		cfg.CacheMB = 32
	}
	if cfg.BackgroundFlushInterval <= 0 {
		cfg.BackgroundFlushInterval = defaultBackgroundFlushInterval
	}
	if !cfg.MemtableKind.valid() {
		return nil, fmt.Errorf("flexdb: invalid Config.MemtableKind %d", cfg.MemtableKind)
	}
	if cfg.LowBlockUtilizationPct <= 0 || cfg.LowBlockUtilizationPct > 1 {
		cfg.LowBlockUtilizationPct = 0.50
	}
	if cfg.AutoVacuumPct > 1 {
		cfg.AutoVacuumPct = 1
	}
	if cfg.AutoVacuumPct > 0 && cfg.AutoVacuumDeletedAboveKB <= 0 {
		cfg.AutoVacuumDeletedAboveKB = 100 * 1024
	}
	//vv("using cfg.MemtableKind = %s", cfg.MemtableKind)
	//vv("using cfg.LowBlockUtilizationPct = %v", cfg.LowBlockUtilizationPct)

	// Resolve VFS: explicit FS > NoDisk > RealVFS.
	fs := cfg.FS
	if fs == nil || isNil(fs) {
		if cfg.NoDisk {
			fs = vfs.NewMem()
		} else {
			fs = vfs.Default
		}
		cfg.FS = fs
	}

	if path == "" {
		return nil, fmt.Errorf("flexdb: empty database path")
	}
	if fs.IsReal() {
		abs, err := filepath.Abs(path)
		if err != nil {
			return nil, err
		}
		path = abs
	} else {
		path = fs.PathJoin("/", path)
	}
	if err := fs.MkdirAll(path, 0755); err != nil {
		return nil, err
	}
	return openSnapshotAwareDB(path, cfg, fs)
}

func openFlexEngine(path string, cfg Config, fs vfs.FS, passive bool) (*FlexDB, error) {
	// Open FlexSpace
	ffPath := path
	ff, err := openFlexSpaceMode(ffPath, cfg.OmitFlexSpaceOpsRedoLog, fs, passive)
	if err != nil {
		return nil, fmt.Errorf("flexdb: open flexspace: %w", err)
	}

	// Open the single 20-byte-header MEMWAL.
	walPath := filepath.Join(path, memWalName)
	walFD, err := fs.OpenReadWrite(walPath, vfs.WriteCategoryUnspecified)
	if err != nil {
		ff.closeWithoutCheckpoint()
		return nil, fmt.Errorf("flexdb: open FLEXDB.MEMWAL: %w", err)
	}

	// From github.com/tigerbeetle/tigerbeetle/src/io/linux.zig:1640
	// "The best fsync strategy is always to fsync before reading..."
	if !passive {
		walFD.Sync()
		// A MEMWAL kept for reuse by the last process: never replayed,
		// and a new one is made at the next rotation.
		if recyclePath := filepath.Join(path, memWalRecycleName); fileExists(fs, recyclePath) {
			if err := fs.Remove(recyclePath); err != nil {
				ff.closeWithoutCheckpoint()
				walFD.Close()
				return nil, fmt.Errorf("flexdb: remove %s: %w", memWalRecycleName, err)
			}
		}
	}

	// Open VLOG (value log for large values) unless disabled.
	var vl *valueLog

	//if !cfg.DisableVLOG {
	vlogPath := filepath.Join(path, "LARGE.VLOG")
	vl, err = openValueLog(vlogPath, fs)
	if err != nil {
		ff.closeWithoutCheckpoint()
		walFD.Close()
		return nil, fmt.Errorf("flexdb: open VLOG: %w", err)
	}
	vl.minCompress = cfg.VLOGMinCompressBytes
	if vl.codec, vl.level, err = cfg.VLOGCompression.vlogCodecLevel(); err != nil {
		vl.close()
		ff.closeWithoutCheckpoint()
		walFD.Close()
		return nil, err
	}
	//}

	// Sync the parent directory so that newly created files are durable.
	// Without this, a crash could lose the directory entries even though
	// the file contents were synced.
	if err := syncDir(fs, path); err != nil {
		ff.closeWithoutCheckpoint()
		walFD.Close()
		if vl != nil {
			vl.close()
		}
		return nil, fmt.Errorf("flexdb: sync dir %s: %w", path, err)
	}

	db := &FlexDB{
		mergeOrder:   nextMergeOrder.Add(1),
		cfg:          cfg,
		Path:         path,
		vfs:          fs,
		ff:           ff,
		vlog:         vl,
		cache:        newCache(nil, cfg.CacheMB),
		keyBloom:     newKeyBloom(),
		kvbuf1:       make([]byte, 0, MaxKeySize),
		itvbuf:       make([]byte, 0, flexdbSparseIntervalSize+MaxKeySize),
		flushTrigger: make(chan struct{}, 1),
		flushHalt:    idem.NewHalterNamed("flushWorker-orig"),
	}
	db.topMutRW.init()
	db.topMutRW.viewStopsWriters = cfg.MemtableKind == MemtableWormhole
	db.wscratch = make([]writeScratch, len(db.topMutRW.wstripes))
	db.mvcc.init(len(db.topMutRW.wstripes), db.topMutRW.stripes)
	db.topMutRW.onWritersStopped = func() {
		if m := db.mt; m != nil {
			m.gatherWriteSlots()
			m.walSync()
		}
		// No writer is applying anything: every HLC taken so far is
		// in (rule G1: before a rotation publishes its new version).
		db.publishAllVisible()
	}
	db.topMutRW.beforeWritersResume = func() {
		if m := db.mt; m != nil {
			m.walResume()
		}
		// What the holder of the sweep wrote is in.
		db.publishAllVisible()
		// A Batch commit may have kept versions for want of the floor.
		if db.mvcc.lagging.Load() {
			db.mvcc.advanceGrace()
		}
	}
	db.topMutRW.beforeUnsweepR = db.publishMemSet
	db.topMutRW.beforeUnlock = func() {
		db.refreshBelowMaybe()
		// An exclusive holder may have replaced, truncated or renumbered
		// the VLOG: forget what the concurrent writers' group commit
		// knew to be synced. It costs them one fsync.
		if vl := db.vlog; vl != nil {
			vl.syncedTo.Store(0)
		}
		db.exclEpoch.Add(1)
		db.sharedWritesOff.Store(db.mt != nil && db.writerNeedsExclusive())
	}
	db.cache.db = db
	for i := range db.cache.partitions {
		db.cache.partitions[i].db = db
	}
	db.mt = newMemtableWithKind(walFD, cfg.MemtableKind)
	db.mt.setMV(&db.mvcc)
	db.mt.deferredOut = &db.autoVacuumDeferred
	db.autoVacuumNextDeferred.Store(autoVacuumDeferredStep)
	db.installVLOGOrderingHooks()
	db.mt.memWalBytesWritten = &db.MemWALBytesWritten
	db.mt.memWalFsyncs = &db.MemWALFsyncs

	// Load cumulative counters from the last cowMeta commit.
	db.totalLogicalBase = ff.tree.totalLogicalBytesWrit
	db.totalPhysicalBase = ff.tree.totalPhysicalBytesWrit

	// Restore HLC to be strictly higher than any previously used value.
	if ff.tree.MaxHLC > 0 {
		db.hlc.ReceiveMessageWithHLC(HLC(ff.tree.MaxHLC))
	}

	// Create fresh sparse index tree
	db.tree = memSparseIndexTreeCreate()

	// Restore live key counters before replay. If recovery applies WAL records,
	// it recomputes these counters from the recovered FlexSpace.
	db.liveKeys.Store(ff.tree.liveKeys)
	db.liveBigKeys.Store(ff.tree.liveBigKeys)
	db.liveSmallKeys.Store(ff.tree.liveSmallKeys)

	// Recovery or fresh DB.
	ffSize := ff.Size()
	db.keyBloomComplete = ffSize == 0
	walSize, err := db.mt.memWalSize()
	if err != nil {
		ff.closeWithoutCheckpoint()
		walFD.Close()
		if vl != nil {
			vl.close()
		}
		return nil, fmt.Errorf("flexdb: inspect memwal: %w", err)
	}
	if passive {
		if walSize != memWalHeaderSize {
			db.closeEngineFiles()
			return nil, fmt.Errorf("snapshot has dirty MEMWAL")
		}
		if ffSize > 0 {
			func() { defer snapshotIOError(&err); db.rebuildAnchorsFromTags(true) }()
			if err != nil {
				db.closeEngineFiles()
				return nil, err
			}
		}
		db.resetFsyncMetricsAfterStartup()
		return db, nil
	}
	if ffSize > 0 || walSize > memWalHeaderSize || fileExists(fs, filepath.Join(path, memWalFrozenName)) {
		if err := db.recovery(); err != nil {
			ff.closeWithoutCheckpoint()
			walFD.Close()
			if vl != nil {
				vl.close()
			}
			return nil, err
		}
	} else {
		// Tag loff=0 as the first anchor (but FlexSpace is empty, so SetTag may be a no-op)
		tag := flexdbTagGenerate(true, 0)
		_ = ff.SetTag(0, tag) // best-effort on empty FlexSpace
	}
	if err := db.recoverVLOGVacuumTemp(); err != nil {
		ff.closeWithoutCheckpoint()
		walFD.Close()
		if vl != nil {
			vl.close()
		}
		return nil, err
	}

	// Reset WAL (always use 20-byte versioned header for consistent disk format)
	ts := uint64(time.Now().UnixNano())
	if err := db.mt.logTruncateSyncWithVersion(ts, db.ff.tree.PersistentVersion); err != nil {
		ff.closeWithoutCheckpoint()
		walFD.Close()
		if vl != nil {
			vl.close()
		}
		return nil, fmt.Errorf("flexdb: initialize memwal: %w", err)
	}

	db.resetFsyncMetricsAfterStartup()

	return db, nil
}

func (db *FlexDB) resetFsyncMetricsAfterStartup() {
	atomic.StoreInt64(&db.MemWALFsyncs, 0)
	if db.ff != nil {
		atomic.StoreInt64(&db.ff.KV128Fsyncs, 0)
		atomic.StoreInt64(&db.ff.REDOLogFsyncs, 0)
		if db.ff.tree != nil {
			atomic.StoreInt64(&db.ff.tree.FlexTreePagesFsyncs, 0)
			atomic.StoreInt64(&db.ff.tree.FlexTreeCommitFsyncs, 0)
			atomic.StoreInt64(&db.ff.tree.FlexTreePagesGrowths, 0)
		}
	}
	if db.vlog != nil {
		atomic.StoreInt64(&db.vlog.VLOGFsyncs, 0)
	}
}

// Close syncs and shuts down the FlexDB.
func (db *FlexDB) Close() *Metrics {
	db.snapshotLifetime.Lock()
	defer db.snapshotLifetime.Unlock()

	if !db.cfg.DisableBackgroundFlush && db.flushWorkerStarted.CompareAndSwap(true, false) {
		// Signal flush worker to stop, then wait for it to finish.
		// We do this first to avoid deadlock: if
		// we grab the topMutRW and then flush worker waits
		// on it rather than getting our halt request.
		db.flushHalt.RequestStop()
		<-db.flushHalt.Done.Chan
	}
	// After the chunks they were given, so none reads a closed VLOG.
	db.stopVLOGReaders()

	db.lockMaint()
	const x = true
	defer db.topMutRW.Unlock()

	if db.closed {
		return nil
	}
	db.closed = true
	if db.directoryLock != nil {
		defer db.directoryLock.Close()
	}
	if db.snap != nil || db.restoreID != "" || db.snapshotFault != nil {
		var forceErr error
		if db.snap != nil && db.snapshotFault == nil {
			forceErr = db.forceSnapshot()
		}
		m := db.writeLockHeldSessionMetrics()
		panicOn(errors.Join(forceErr, db.closeEngineFiles()))
		return m
	}

	// Flush any data that is still in the memtable.
	if !db.mt.empty.Load() {
		if err := db.mt.logFlush(); err != nil {
			panicf("Close flush memwal: %v", err)
		}
		if err := db.flushMemtable(x); err != nil {
			panicf("Close flush memtable: %v", err)
		}
		if err := db.cache.flushDirtyPages(); err != nil {
			panicf("Close flush dirty pages: %v", err)
		}
		db.persistCounters()
		db.ff.Sync()
		db.verifyAnchorTags()
	} else {
		// Even without new memtable data, flush any dirty cache entries
		// that were modified earlier but not yet written.
		if err := db.cache.flushDirtyPages(); err != nil {
			panicf("Close flush dirty pages: %v", err)
		}
		db.persistCounters()
		db.ff.Sync()
		db.verifyAnchorTags()
	}

	// Truncate WAL (always use 20-byte versioned header for consistent disk format)
	ts := uint64(time.Now().UnixNano())
	if err := db.mt.logTruncateSyncWithVersion(ts, db.ff.tree.PersistentVersion); err != nil {
		panicf("Close truncate memwal: %v", err)
	}

	db.cache.destroyAll()
	var vlogFoot, kvFoot int64
	if db.vlog != nil {
		db.vlog.sync()
		vlogFoot, _ = db.vlog.close()
	}
	// Persist counters before final SyncCoW in Close.
	db.persistCounters()
	kvFoot = db.ff.Close()

	// Capture final metrics after all writes are done but before
	// closing file descriptors. This solves the chicken-and-egg
	// problem: accurate cumulative write amplification is only
	// knowable after the final sync, but the DB is closing.
	m := db.writeLockHeldFinalMetrics(kvFoot, vlogFoot)

	db.mt.memWalFD.Close()
	return m
}

// Metrics holds byte-level write counters for computing write amplification.
type Metrics struct {
	SnapshotWALBytesWritten   int64 // private snapshot WAL segment bytes, including headers
	SnapshotWALFsyncs         int64 // successful private WAL segment syncs this session
	Session                   bool
	LiveKeyCount              int64
	KV128BytesWritten         int64 // FlexSpace FLEXSPACE.KV.SLOT_BLOCKS file
	MemWALBytesWritten        int64 // FlexDB WAL (FLEXDB.MEMWAL)
	REDOLogBytesWritten       int64 // FLEXSPACE.REDO.LOG
	FlexTreePagesBytesWritten int64 // CoW FLEXTREE.PAGES + FLEXTREE.COMMIT
	VLOGBytesWritten          int64 // VLOG value log
	LogicalBytesWritten       int64 // user payload (key + value)
	TotalBytesWritten         int64 // sum of all physical writes
	KV128Fsyncs               int64 // FLEXSPACE.KV.SLOT_BLOCKS Sync calls after OpenFlexDB startup
	MemWALFsyncs              int64 // FLEXDB.MEMWAL Sync/SyncData calls after OpenFlexDB startup
	REDOLogFsyncs             int64 // FLEXSPACE.REDO.LOG Sync calls after OpenFlexDB startup
	FlexTreePagesFsyncs       int64 // FLEXTREE.PAGES Sync/SyncData calls after OpenFlexDB startup
	FlexTreeCommitFsyncs      int64 // FLEXTREE.COMMIT Sync/SyncData calls after OpenFlexDB startup
	FlexTreePagesGrowths      int64 // FLEXTREE.PAGES enlargements after startup; each is one of the FlexTreePagesFsyncs
	VLOGFsyncs                int64 // LARGE.VLOG Sync calls after OpenFlexDB startup
	TotalFsyncs               int64 // sum of tracked core-file Sync/SyncData calls after startup

	// WriteAmp returns the write amplification factor (total physical / logical).
	// Returns 0 if no logical bytes have been written.
	WriteAmp float64 //  TotalBytesWritten / LogicalBytesWritten

	// Cumulative counters persisted in cowMeta across all sessions.
	totalLogicalBytesWrit  int64   // cumulative user payload bytes (all sessions)
	totalPhysicalBytesWrit int64   // cumulative physical bytes written (all sessions)
	CumulativeWriteAmp     float64 // totalPhysicalBytesWrit / totalLogicalBytesWrit

	// Garbage metrics computed from FlexSpace block usage tracking.
	// TotalFreeBytesInBlocks is the sum of dead (unused) bytes across all
	// non-empty blocks. A block with 1000 live bytes out of 4 MB has
	// 4_193_304 garbage bytes. Completely empty blocks are not counted
	// (they are already free for reuse).
	TotalFreeBytesInBlocks int64

	// BlocksInUse shows how many 4MB blocks FLEXSPACE.KV.SLOT_BLOCKS is using.
	BlocksInUse int64

	// BlocksWithLowUtilization is the count of non-empty blocks whose
	// utilization (live bytes / block size) is below the configured
	// LowBlockUtilizationPct threshold (default 25%).
	BlocksWithLowUtilization int64

	// KVBlocksTotalLiveBytes is the sum of live (used) bytes across all blocks,
	// as tracked by the block manager.
	KVBlocksTotalLiveBytes int64

	// KVBlocksOnDiskFootprintBytes is the on-disk footprint of bytes for FLEXSPACE.KV.SLOT_BLOCKS.
	KVBlocksOnDiskFootprintBytes int64

	// VlogOnDiskFootprintBytes is the on-disk footprints for LARGE.VLOG.
	VlogOnDiskFootprintBytes int64

	// LowBlockUtilizationPct we used; copied from Config
	// or what default we used if not set.
	LowBlockUtilizationPct float64

	// PiggybackGCRuns is the number of piggyback GC runs during this session.
	PiggybackGCRuns int64

	// PiggybackGCLastDurMs is the duration of the last piggyback GC run in milliseconds.
	PiggybackGCLastDurMs int64

	// AutoVacuumRuns is the number of background autovacuum runs completed.
	AutoVacuumRuns int64

	// AutoVacuumLastDurMs is the duration of the last autovacuum run in milliseconds.
	AutoVacuumLastDurMs int64

	// AutoVacuumDeletedBytes is the current deleted logical byte estimate
	// waiting to be reclaimed by autovacuum.
	AutoVacuumDeletedBytes int64

	// AutoVacuumVLOGDeletedBytes is the portion of AutoVacuumDeletedBytes
	// associated with obsolete VLOG value entries.
	AutoVacuumVLOGDeletedBytes int64

	// AutoVacuumLastErr is the last background autovacuum error, if any.
	AutoVacuumLastErr string
}

func (z *Metrics) String() (r string) {
	r = "Metrics{\n"
	r += fmt.Sprintf("      (just this) Session: %v\n", z.Session)
	r += fmt.Sprintf("              LiveKeyCount: %v\n", formatInt64Under(z.LiveKeyCount))
	r += fmt.Sprintf("        KV128 BytesWritten: %v\n", formatInt64Under(z.KV128BytesWritten))
	if z.SnapshotWALBytesWritten != 0 {
		r += fmt.Sprintf("   Snapshot WAL bytes / syncs  %s / %d\n", formatInt64Under(z.SnapshotWALBytesWritten), z.SnapshotWALFsyncs)
	}
	r += fmt.Sprintf("       MemWAL BytesWritten: %v\n", formatInt64Under(z.MemWALBytesWritten))
	r += fmt.Sprintf("      REDOLog BytesWritten: %v\n", formatInt64Under(z.REDOLogBytesWritten))
	r += fmt.Sprintf("FlexTreePages BytesWritten: %v\n", formatInt64Under(z.FlexTreePagesBytesWritten))
	r += fmt.Sprintf("   LARGE.VLOG BytesWritten: %v\n", formatInt64Under(z.VLOGBytesWritten))
	r += fmt.Sprintf("      Logical BytesWritten: %v\n", formatInt64Under(z.LogicalBytesWritten))
	r += fmt.Sprintf("        Total BytesWritten: %v\n", formatInt64Under(z.TotalBytesWritten))
	r += fmt.Sprintf("                 WriteAmp: %0.3f\n", z.WriteAmp)
	r += fmt.Sprintf("              TotalFsyncs: %v\n", formatInt64Under(z.TotalFsyncs))
	r += fmt.Sprintf("                KV128Sync: %v\n", formatInt64Under(z.KV128Fsyncs))
	r += fmt.Sprintf("               MemWALSync: %v\n", formatInt64Under(z.MemWALFsyncs))
	r += fmt.Sprintf("              REDOLogSync: %v\n", formatInt64Under(z.REDOLogFsyncs))
	r += fmt.Sprintf("        FlexTreePagesSync: %v\n", formatInt64Under(z.FlexTreePagesFsyncs))
	r += fmt.Sprintf("       FlexTreeCommitSync: %v\n", formatInt64Under(z.FlexTreeCommitFsyncs))
	r += fmt.Sprintf("     FlexTreePagesGrowths: %v\n", formatInt64Under(z.FlexTreePagesGrowths))
	r += fmt.Sprintf("                 VLOGSync: %v\n", formatInt64Under(z.VLOGFsyncs))
	r += fmt.Sprintf("\n   -------- lifetime totals over all sessions  --------  \n")
	r += fmt.Sprintf("    TotalLogical BytesWrit: %v\n", formatInt64Under(z.totalLogicalBytesWrit))
	r += fmt.Sprintf("   TotalPhysical BytesWrit: %v\n", formatInt64Under(z.totalPhysicalBytesWrit))
	r += fmt.Sprintf("       CumulativeWriteAmp: %0.3f\n", z.CumulativeWriteAmp)
	r += fmt.Sprintf("\n   --- free space / block utilization in FLEXSPACE.KV.SLOT_BLOCKS ---  \n")
	r += fmt.Sprintf("    KVBlocksTotalLiveBytes: %v (%0.2f MB)\n", formatInt64Under(z.KVBlocksTotalLiveBytes), float64(z.KVBlocksTotalLiveBytes)/(1<<20))
	r += fmt.Sprintf("    TotalFreeBytesInBlocks: %v (%0.2f MB)\n", formatInt64Under(z.TotalFreeBytesInBlocks), float64(z.TotalFreeBytesInBlocks)/(1<<20))
	r += fmt.Sprintf("      FLEXSPACE_BLOCK_SIZE: %0.2f MB\n", float64(FLEXSPACE_BLOCK_SIZE)/(1<<20))
	r += fmt.Sprintf("               BlocksInUse: %v  (%0.2f MB)\n", formatInt64Under(z.BlocksInUse), float64(z.BlocksInUse*FLEXSPACE_BLOCK_SIZE)/(1<<20))
	r += fmt.Sprintf("  BlocksWithLowUtilization: %v\n", formatInt64Under(z.BlocksWithLowUtilization))
	r += fmt.Sprintf("\n   -------- based on parameters used --------  \n")
	r += fmt.Sprintf("    LowBlockUtilizationPct: %0.1f %%\n", 100*z.LowBlockUtilizationPct)
	if z.PiggybackGCRuns > 0 {
		r += fmt.Sprintf("\n   -------- piggyback GC --------  \n")
		r += fmt.Sprintf("          PiggybackGCRuns: %v\n", formatInt64Under(z.PiggybackGCRuns))
		r += fmt.Sprintf("     PiggybackGCLastDurMs: %v\n", z.PiggybackGCLastDurMs)
	}
	if z.AutoVacuumRuns > 0 || z.AutoVacuumDeletedBytes > 0 || z.AutoVacuumLastErr != "" {
		r += fmt.Sprintf("\n   -------- auto vacuum --------  \n")
		r += fmt.Sprintf("          AutoVacuumRuns: %v\n", formatInt64Under(z.AutoVacuumRuns))
		r += fmt.Sprintf("     AutoVacuumLastDurMs: %v\n", z.AutoVacuumLastDurMs)
		r += fmt.Sprintf("     AutoVacuumDeletedBy: %v\n", formatInt64Under(z.AutoVacuumDeletedBytes))
		r += fmt.Sprintf(" AutoVacuumVLOGDeletedBy: %v\n", formatInt64Under(z.AutoVacuumVLOGDeletedBytes))
		if z.AutoVacuumLastErr != "" {
			r += fmt.Sprintf("       AutoVacuumLastErr: %v\n", z.AutoVacuumLastErr)
		}
	}
	r += fmt.Sprintf("\n   -------- on disk big files summary --------  \n")

	r += fmt.Sprintf(" FLEXSPACE.KV.SLOT_BLOCKS: %7.3f MB :%15s bytes\n", float64(z.KVBlocksOnDiskFootprintBytes)/(1<<20), formatInt64Under(z.KVBlocksOnDiskFootprintBytes))
	r += fmt.Sprintf("               LARGE.VLOG: %7.3f MB :%15s bytes\n", float64(z.VlogOnDiskFootprintBytes)/(1<<20), formatInt64Under(z.VlogOnDiskFootprintBytes))

	r += "}\n"
	return
}

// Metrics returns a snapshot of write-byte counters aggregated from all layers.
func (db *FlexDB) SessionMetrics() *Metrics {
	db.topMutRW.Lock()
	defer db.topMutRW.Unlock()
	return db.writeLockHeldSessionMetrics()
}
func (db *FlexDB) writeLockHeldSessionMetrics() *Metrics {
	m := &Metrics{
		SnapshotWALBytesWritten:   db.snapshotIO.bytes.Load(),
		SnapshotWALFsyncs:         db.snapshotIO.forces.Load(),
		LiveKeyCount:              db.liveCountsTotal(),
		Session:                   true,
		KV128BytesWritten:         atomic.LoadInt64(&db.ff.KV128BytesWritten),
		MemWALBytesWritten:        atomic.LoadInt64(&db.MemWALBytesWritten),
		REDOLogBytesWritten:       atomic.LoadInt64(&db.ff.REDOLogBytesWritten),
		FlexTreePagesBytesWritten: atomic.LoadInt64(&db.ff.tree.FlexTreePagesBytesWritten),
		LogicalBytesWritten:       atomic.LoadInt64(&db.LogicalBytesWritten),
		KV128Fsyncs:               atomic.LoadInt64(&db.ff.KV128Fsyncs),
		MemWALFsyncs:              atomic.LoadInt64(&db.MemWALFsyncs),
		REDOLogFsyncs:             atomic.LoadInt64(&db.ff.REDOLogFsyncs),
		FlexTreePagesFsyncs:       atomic.LoadInt64(&db.ff.tree.FlexTreePagesFsyncs),
		FlexTreeCommitFsyncs:      atomic.LoadInt64(&db.ff.tree.FlexTreeCommitFsyncs),
		FlexTreePagesGrowths:      atomic.LoadInt64(&db.ff.tree.FlexTreePagesGrowths),
		LowBlockUtilizationPct:    db.cfg.LowBlockUtilizationPct,
	}
	if db.vlog != nil {
		m.VLOGBytesWritten = atomic.LoadInt64(&db.vlog.VLOGBytesWritten)
		m.VLOGFsyncs = atomic.LoadInt64(&db.vlog.VLOGFsyncs)
	}
	m.TotalBytesWritten = m.SnapshotWALBytesWritten + m.KV128BytesWritten + m.MemWALBytesWritten +
		m.REDOLogBytesWritten + m.FlexTreePagesBytesWritten + m.VLOGBytesWritten
	m.TotalFsyncs = m.SnapshotWALFsyncs + m.KV128Fsyncs + m.MemWALFsyncs + m.REDOLogFsyncs +
		m.FlexTreePagesFsyncs + m.FlexTreeCommitFsyncs + m.VLOGFsyncs

	if m.LogicalBytesWritten > 0 {
		m.WriteAmp = float64(m.TotalBytesWritten) / float64(m.LogicalBytesWritten)
	}

	m.totalLogicalBytesWrit = db.totalLogicalBytesWrit()
	m.totalPhysicalBytesWrit = db.totalPhysicalBytesWrit()
	if m.totalLogicalBytesWrit > 0 {
		m.CumulativeWriteAmp = float64(m.totalPhysicalBytesWrit) / float64(m.totalLogicalBytesWrit)
	}

	m.KVBlocksTotalLiveBytes, m.TotalFreeBytesInBlocks, m.BlocksInUse, m.BlocksWithLowUtilization =
		db.ff.garbageMetrics(db.cfg.LowBlockUtilizationPct)

	m.PiggybackGCRuns = db.piggyGCStats.TotalGCRuns
	m.PiggybackGCLastDurMs = db.piggyGCStats.LastGCDuration.Milliseconds()
	db.writeLockHeldAutoVacuumMetrics(m)

	m.KVBlocksOnDiskFootprintBytes = mustStatFileSize(db.ff.fdKV128blocks)
	m.VlogOnDiskFootprintBytes = mustStatFileSize(db.vlog.fd)

	return m
}

// totalLogicalBytesWrit returns the cumulative total of user payload bytes
// (key + value) written across all sessions, including the current one.
func (db *FlexDB) totalLogicalBytesWrit() int64 {
	return db.totalLogicalBase + atomic.LoadInt64(&db.LogicalBytesWritten)
}

// totalPhysicalBytesWrit returns the cumulative total of all physical bytes
// written to disk across all sessions, including the current one.
func (db *FlexDB) totalPhysicalBytesWrit() int64 {
	return db.totalPhysicalBase + db.sessionPhysicalBytes()
}

// sessionPhysicalBytes sums all physical byte counters for the current session.
func (db *FlexDB) sessionPhysicalBytes() int64 {
	total := db.snapshotIO.bytes.Load() + atomic.LoadInt64(&db.ff.KV128BytesWritten) +
		atomic.LoadInt64(&db.MemWALBytesWritten) +
		atomic.LoadInt64(&db.ff.REDOLogBytesWritten) +
		atomic.LoadInt64(&db.ff.tree.FlexTreePagesBytesWritten)
	if db.vlog != nil {
		total += atomic.LoadInt64(&db.vlog.VLOGBytesWritten)
	}
	return total
}

// persistCounters sets the cumulative counters on the FlexTree so the next
// SyncCoW() will write them to the cowMeta record.
func (db *FlexDB) persistCounters() {
	db.ff.tree.totalLogicalBytesWrit = db.totalLogicalBytesWrit()
	db.ff.tree.totalPhysicalBytesWrit = db.totalPhysicalBytesWrit()
	db.ff.tree.MaxHLC = int64(db.hlc.CreateSendOrLocalEvent())
	// Atomic loads: the flusher calls this beside running writers. What it
	// stores is exact only when the caller has everyone held out (Close,
	// Sync); a recovery recounts.
	db.ff.tree.liveKeys = db.liveKeys.Load()
	db.ff.tree.liveBigKeys = db.liveBigKeys.Load()
	db.ff.tree.liveSmallKeys = db.liveSmallKeys.Load()
}

// finalMetrics builds a Metrics snapshot after the final sync in Close().
// At this point all session counters are final and the cumulative totals
// have been persisted, so the write amplification numbers are accurate.
func (db *FlexDB) writeLockHeldFinalMetrics(kvFoot, vlogFoot int64) *Metrics {

	m := &Metrics{
		SnapshotWALBytesWritten:   db.snapshotIO.bytes.Load(),
		SnapshotWALFsyncs:         db.snapshotIO.forces.Load(),
		Session:                   true,
		LiveKeyCount:              db.liveCountsTotal(),
		KV128BytesWritten:         atomic.LoadInt64(&db.ff.KV128BytesWritten),
		MemWALBytesWritten:        atomic.LoadInt64(&db.MemWALBytesWritten),
		REDOLogBytesWritten:       atomic.LoadInt64(&db.ff.REDOLogBytesWritten),
		FlexTreePagesBytesWritten: atomic.LoadInt64(&db.ff.tree.FlexTreePagesBytesWritten),
		LogicalBytesWritten:       atomic.LoadInt64(&db.LogicalBytesWritten),
		KV128Fsyncs:               atomic.LoadInt64(&db.ff.KV128Fsyncs),
		MemWALFsyncs:              atomic.LoadInt64(&db.MemWALFsyncs),
		REDOLogFsyncs:             atomic.LoadInt64(&db.ff.REDOLogFsyncs),
		FlexTreePagesFsyncs:       atomic.LoadInt64(&db.ff.tree.FlexTreePagesFsyncs),
		FlexTreeCommitFsyncs:      atomic.LoadInt64(&db.ff.tree.FlexTreeCommitFsyncs),
		FlexTreePagesGrowths:      atomic.LoadInt64(&db.ff.tree.FlexTreePagesGrowths),
		LowBlockUtilizationPct:    db.cfg.LowBlockUtilizationPct,
	}
	if db.vlog != nil {
		m.VLOGBytesWritten = atomic.LoadInt64(&db.vlog.VLOGBytesWritten)
		m.VLOGFsyncs = atomic.LoadInt64(&db.vlog.VLOGFsyncs)
	}
	m.TotalBytesWritten = m.SnapshotWALBytesWritten + m.KV128BytesWritten + m.MemWALBytesWritten +
		m.REDOLogBytesWritten + m.FlexTreePagesBytesWritten + m.VLOGBytesWritten
	m.TotalFsyncs = m.SnapshotWALFsyncs + m.KV128Fsyncs + m.MemWALFsyncs + m.REDOLogFsyncs +
		m.FlexTreePagesFsyncs + m.FlexTreeCommitFsyncs + m.VLOGFsyncs

	if m.LogicalBytesWritten > 0 {
		m.WriteAmp = float64(m.TotalBytesWritten) / float64(m.LogicalBytesWritten)
	}

	m.totalLogicalBytesWrit = db.totalLogicalBytesWrit()
	m.totalPhysicalBytesWrit = db.totalPhysicalBytesWrit()
	if m.totalLogicalBytesWrit > 0 {
		m.CumulativeWriteAmp = float64(m.totalPhysicalBytesWrit) / float64(m.totalLogicalBytesWrit)
	}

	m.KVBlocksTotalLiveBytes, m.TotalFreeBytesInBlocks, m.BlocksInUse, m.BlocksWithLowUtilization =
		db.ff.garbageMetrics(db.cfg.LowBlockUtilizationPct)

	m.PiggybackGCRuns = db.piggyGCStats.TotalGCRuns
	m.PiggybackGCLastDurMs = db.piggyGCStats.LastGCDuration.Milliseconds()
	db.writeLockHeldAutoVacuumMetrics(m)

	m.KVBlocksOnDiskFootprintBytes = kvFoot
	m.VlogOnDiskFootprintBytes = vlogFoot

	return m
}

// CumulativeMetrics reports file sizes on disk, reflecting the cumulative
// history of all sessions. Each physical metric is the current file size
// (via Stat), so it captures bytes written by previous sessions as well.
// LogicalBytesWritten uses FlexSpace's MaxLoff as an approximation of total
// user payload stored (it includes kv128 encoding overhead of ~10-20 bytes
// per entry; values separated to VLOG are represented by 16-byte VPtrs).
func (db *FlexDB) CumulativeMetrics() *Metrics {
	w := db.topMutRW.lockStopWriters()
	defer db.topMutRW.unlockStopWriters(w)

	m := &Metrics{}

	// FLEXSPACE.KV.SLOT_BLOCKS file: total FlexSpace data on disk.
	if fi, err := db.ff.fdKV128blocks.Stat(); err == nil {
		m.KV128BytesWritten = fi.Size()
	}

	// WAL file: FLEXDB.MEMWAL current size.
	if fi, err := db.mt.memWalFD.Stat(); err == nil {
		m.MemWALBytesWritten = fi.Size()
	}

	// FlexSpace redo LOG file.
	if fi, err := db.ff.redoLogFD.Stat(); err == nil {
		m.REDOLogBytesWritten = fi.Size()
	}

	// Tree persistence files.

	// CoW mode (always now): FLEXTREE.PAGES + FLEXTREE.COMMIT files.
	if db.ff.tree.nodeFD != nil {
		if fi, err := db.ff.tree.nodeFD.Stat(); err == nil {
			m.FlexTreePagesBytesWritten += fi.Size()
		}
	}
	if db.ff.tree.metaFD != nil {
		if fi, err := db.ff.tree.metaFD.Stat(); err == nil {
			m.FlexTreePagesBytesWritten += fi.Size()
		}
	}

	// VLOG file: vlog.tail tracks the append-only file size.
	if db.vlog != nil {
		m.VLOGBytesWritten = db.vlog.size()
	}

	if snap := db.snap; snap != nil {
		m.VLOGBytesWritten = snap.baseVlog
		for _, stream := range []*snapshotStream{snap.idx.pages, snap.values, snap.changes} {
			n := stream.length()
			if n > 0 {
				m.SnapshotWALBytesWritten += n + ((n-1)/stream.segmentSize+1)*privateSegmentHeaderSize
			}
		}
	}
	// LogicalBytesWritten: FlexSpace MaxLoff is the total kv128-encoded
	// data size across all sessions-the best cumulative approximation
	// of user payload without scanning every KV or persisting a counter.
	m.LogicalBytesWritten = int64(db.ff.tree.MaxLoff)

	m.TotalBytesWritten = m.SnapshotWALBytesWritten + m.KV128BytesWritten + m.MemWALBytesWritten +
		m.REDOLogBytesWritten + m.FlexTreePagesBytesWritten + m.VLOGBytesWritten

	if m.LogicalBytesWritten > 0 {
		m.WriteAmp = float64(m.TotalBytesWritten) / float64(m.LogicalBytesWritten)
	}

	m.totalLogicalBytesWrit = db.totalLogicalBytesWrit()
	m.totalPhysicalBytesWrit = db.totalPhysicalBytesWrit()
	if m.totalLogicalBytesWrit > 0 {
		m.CumulativeWriteAmp = float64(m.totalPhysicalBytesWrit) / float64(m.totalLogicalBytesWrit)
	}

	m.KVBlocksTotalLiveBytes, m.TotalFreeBytesInBlocks, m.BlocksInUse, m.BlocksWithLowUtilization =
		db.ff.garbageMetrics(db.cfg.LowBlockUtilizationPct)

	m.PiggybackGCRuns = db.piggyGCStats.TotalGCRuns
	m.PiggybackGCLastDurMs = db.piggyGCStats.LastGCDuration.Milliseconds()
	db.writeLockHeldAutoVacuumMetrics(m)

	return m
}

func (db *FlexDB) writeLockHeldAutoVacuumMetrics(m *Metrics) {
	m.AutoVacuumRuns = atomic.LoadInt64(&db.autoVacuumRuns)
	m.AutoVacuumLastDurMs = atomic.LoadInt64(&db.autoVacuumLastDurMs)
	m.AutoVacuumDeletedBytes = atomic.LoadInt64(&db.autoVacuumDeletedBytes)
	m.AutoVacuumVLOGDeletedBytes = atomic.LoadInt64(&db.autoVacuumVLOGDeletedBytes)
	m.AutoVacuumLastErr = db.autoVacuumLastErr
}

// resolveVPtr reads the value from the VLOG file for a KV that has HasVPtr() true.
// For small inline values where HasVPtr() is false, we return kv.Value.
// Returns the resolved value bytes, or an error.
func (db *FlexDB) resolveVPtr(kv KV, x bool) (val []byte, vtyp uint64, hlc HLC, err error) {

	if kv.Vptr.Length == rawVlenTombstone {
		return nil, 0, 0, ErrTomb
	}
	if !kv.HasVPtr() {
		return kv.Value, kv.Vptr.Offset, kv.Hlc, nil
	}

	if db.vlog == nil {
		return nil, 0, 0, fmt.Errorf("flexdb: VPtr but VLOG is nil")
	}
	// allow kv.Value to be skipped for vtyp 0 on disk.
	if len(kv.Value) == 8 {
		vtyp = getUint64(kv.Value)
	}
	val, err = db.vlog.read(kv.Vptr)
	hlc = kv.Hlc
	return
}

// FetchLarge retrieves the value bytes for a KV whose value
// is stored in the VLOG (kv.Large() returns true). For inline
// values, it simply returns kv.Value. The returned bytes are
// a fresh copy safe to retain.
//
// Goroutine safe. Acquires the read lock internally.
func (db *FlexDB) FetchLarge(kv *KV) (val []byte, vtyp uint64, hlc HLC, err error) {
	return db.fetchLarge(kv, true)
}

// fetchLarge is FetchLarge; wantVtyp false skips finding the vtyp of a
// value whose KV does not carry it (KVcloser.Fetch, which has it).
func (db *FlexDB) fetchLarge(kv *KV, wantVtyp bool) (val []byte, vtyp uint64, hlc HLC, err error) {
	if kv == nil {
		return nil, 0, 0, fmt.Errorf("flexdb: FetchLarge called with nil KV")
	}
	db.requireReadsAllowed()
	// As getFast: no read stripe, but inside the gate that keeps
	// maintenance (a VLOG vacuum's file swap among it) out. Finding the
	// vtyp reads the memtables and the lower layer as getFast does:
	// registered, through the published memtables (mset, which a
	// rotation replaces) and the lock-free lower reads, with a read
	// stripe only if those cannot tell.
	L := &db.topMutRW
	i := procHint() & L.stripeMask
	rs := &L.stripes[i]
	rs.fg.Add(1)
	if !L.fastGate.Load() {
		if db.snapshotFault != nil {
			rs.fg.Add(-1)
			return nil, 0, 0, db.snapshotFault
		}
		val, vtyp, hlc, err = db.resolveVPtr(*kv, false)
		if err != nil || !wantVtyp || !kv.HasVPtr() || len(kv.Value) == 8 {
			rs.fg.Add(-1)
			return
		}
		e := db.mvcc.register(i)
		vt, ok, done := db.lookupLargeVtypFast(*kv, i)
		db.mvcc.unregister(i, e)
		rs.fg.Add(-1)
		if !done {
			stripe := L.lockRead()
			vt, ok = db.lookupLargeVtypLocked(*kv, false)
			L.unlockRead(stripe)
		}
		if ok {
			vtyp = vt
		}
		return
	}
	rs.fg.Add(-1)
	db.stripeReads.Add(1)
	stripe := L.lockRead()
	defer L.unlockRead(stripe)
	if db.snapshotFault != nil {
		return nil, 0, 0, db.snapshotFault
	}
	if !wantVtyp {
		return db.resolveVPtr(*kv, false)
	}
	return db.resolveVPtrForUserKV(*kv, false)
}

// lockHeldFetchLarge is the lock-held body of FetchLarge.
// Caller must hold topMutRW.RLock() or topMutRW.Lock(), and
// indicate which using the x argument (true=>exclusive access, top write lock held).
func (db *FlexDB) lockHeldFetchLarge(kv *KV, x bool) (val []byte, vtyp uint64, hlc HLC, err error) {
	if kv == nil {
		return nil, 0, 0, fmt.Errorf("flexdb: FetchLarge called with nil KV")
	}
	return db.resolveVPtrForUserKV(*kv, x)
}

func (db *FlexDB) resolveVPtrForUserKV(kv KV, x bool) (val []byte, vtyp uint64, hlc HLC, err error) {
	val, vtyp, hlc, err = db.resolveVPtr(kv, x)
	if err != nil || !kv.HasVPtr() || len(kv.Value) == 8 {
		return
	}
	if lookedUp, ok := db.lookupLargeVtypLocked(kv, x); ok {
		vtyp = lookedUp
	}
	return
}

// lookupLargeVtypFast is lookupLargeVtypLocked for a reader registered
// in stripe i with no read stripe, as getFastIn: the memtables through
// the published mset, the lower layer through lowerHit and lowerMiss.
// done is false if those cannot tell, for the caller to look under a
// read stripe.
func (db *FlexDB) lookupLargeVtypFast(kv KV, i uint32) (vtyp uint64, ok, done bool) {
	if kv.Key == "" || !kv.HasVPtr() {
		return 0, false, true
	}
	ms := db.mset.Load()
	if ms == nil {
		return 0, false, false
	}
	same := func(cur KV) bool {
		return cur.HasVPtr() && cur.Vptr == kv.Vptr && cur.Hlc == kv.Hlc
	}
	cur, found := db.memGetIn(kv.Key, i, ms.mt, ms.frozen)
	if !found {
		var handled bool
		if cur, found, handled = db.lowerHit(kv.Key); !handled {
			if cur, found, handled = db.lowerMiss(kv.Key); !handled {
				return 0, false, false
			}
		}
	}
	if found && same(cur) {
		return cur.Vtyp(), true, true
	}
	return 0, false, true
}

// lookupLargeVtypAt is lookupLargeVtypLocked for a View, registered with
// memtables v and snapshot S and no read stripe: it reads as
// getAtSnapshot does.
func (db *FlexDB) lookupLargeVtypAt(v memView, S HLC, kv KV) (uint64, bool) {
	if kv.Key == "" || !kv.HasVPtr() {
		return 0, false
	}
	cur, ok := v.getAt(kv.Key, S, false)
	if !ok {
		var handled bool
		if cur, ok, handled = db.lowerHit(kv.Key); !handled {
			if cur, ok, handled = db.lowerMiss(kv.Key); !handled {
				db.stripeReads.Add(1)
				stripe := db.topMutRW.lockRead()
				var err error
				cur, ok, err = db.getPassthroughKV(kv.Key, false)
				db.topMutRW.unlockRead(stripe)
				if err != nil {
					return 0, false
				}
			}
		}
	}
	if ok && cur.HasVPtr() && cur.Vptr == kv.Vptr && cur.Hlc == kv.Hlc {
		return cur.Vtyp(), true
	}
	return 0, false
}

func (db *FlexDB) lookupLargeVtypLocked(kv KV, x bool) (uint64, bool) {
	if kv.Key == "" || !kv.HasVPtr() {
		return 0, false
	}
	sameKV := func(cur KV) bool {
		return cur.HasVPtr() && cur.Vptr == kv.Vptr && cur.Hlc == kv.Hlc
	}
	if cur, ok := db.memGet(kv.Key, x); ok {
		if sameKV(cur) {
			return cur.Vtyp(), true
		}
		return 0, false
	}
	if db.ff.Size() == 0 || !db.keyBloomMayExistLocked(kv.Key, x) {
		return 0, false
	}
	cur, ok, err := db.getPassthroughKV(kv.Key, x)
	if err != nil || !ok || !sameKV(cur) {
		return 0, false
	}
	return cur.Vtyp(), true
}

// VacuumVLOGStats reports the results of a VacuumVLOG operation.
type VacuumVLOGStats struct {
	OldVLOGSize        int64
	NewVLOGSize        int64
	BytesReclaimed     int64
	EntriesCopied      int64
	IntervalsRewritten int64
}

func (z *VacuumVLOGStats) String() (r string) {
	r = "VacuumVLOGStats{\n"
	r += fmt.Sprintf("       OldVLOGSize: %v,\n", formatInt64Under(z.OldVLOGSize))
	r += fmt.Sprintf("       NewVLOGSize: %v,\n", formatInt64Under(z.NewVLOGSize))
	r += fmt.Sprintf("    BytesReclaimed: %v,\n", formatInt64Under(z.BytesReclaimed))
	r += fmt.Sprintf("     EntriesCopied: %v,\n", formatInt64Under(z.EntriesCopied))
	r += fmt.Sprintf("IntervalsRewritten: %v,\n", formatInt64Under(z.IntervalsRewritten))
	r += "}\n"
	return
}

// VacuumVLOG reclaims dead LARGE.VLOG space by copying live values to a new VLOG
// file and rewriting their VPtrs in FlexSpace. This is an exclusive operation
// that acquires topMutRW.
//
// Crash safety: if the process crashes before the rename completes, the old
// VLOG and old intervals remain intact. The stale VLOG.new file (if present)
// is harmless and will be overwritten on the next vacuum.
//
// VacuumVLOG requires AllowReads.
func (db *FlexDB) VacuumVLOG() (*VacuumVLOGStats, error) {
	db.requireReadsAllowed()
	db.lockMaint()
	defer db.topMutRW.Unlock()
	return db.vacuumVLOGXLocked()
}

func (db *FlexDB) vacuumVLOGXLocked() (*VacuumVLOGStats, error) {
	if db.snap != nil {
		return nil, ErrSnapshotActive
	}
	if err := db.prepareSnapshotMutation(); err != nil {
		return nil, err
	}
	const x = true
	if db.vlog == nil {
		return nil, fmt.Errorf("flexdb: VLOG is disabled")
	}
	stats := &VacuumVLOGStats{}

	// Flush memtable so all live VPtrs are in FlexSpace.
	if err := db.writeLockHeldSync(); err != nil {
		return stats, fmt.Errorf("vacuum: sync before vacuum: %w", err)
	}

	// Exclusive access to FlexSpace and memtable by topMutRW

	stats.OldVLOGSize = db.vlog.size()

	// Fast path: if the live VPtrs account for every byte of the VLOG, there
	// is no garbage to reclaim, and copying the whole VLOG plus rewriting
	// every interval would be pure write amplification (the audit measured
	// 13-17s on 1M x 256B values for zero bytes reclaimed). Exact equality
	// is required: shared VPtrs make the sum exceed the file size, and
	// dead entries make it fall short; both take the full path.
	// The full path also lays live values out in key order, which lets
	// scans read the VLOG sequentially in large chunks (vlogReadahead).
	// A garbage-free VLOG is not rewritten just to reorder it: that costs
	// a full copy, so key order comes only with a rewrite that reclaims.
	liveBytes, err := db.vacuumVLOGLiveBytesXLocked()
	if err != nil {
		return stats, err
	}
	if liveBytes == stats.OldVLOGSize {
		stats.NewVLOGSize = stats.OldVLOGSize
		return stats, nil
	}

	// Create new VLOG file.
	newPath := filepath.Join(db.Path, "VLOG.new")
	readyPath := filepath.Join(db.Path, "VLOG.new.ready")
	_ = db.vfs.Remove(newPath)
	_ = db.vfs.Remove(readyPath)
	newVL, err := openValueLog(newPath, db.vfs)
	if err != nil {
		return stats, fmt.Errorf("vacuum: open new VLOG: %w", err)
	}
	newVL.minCompress, newVL.codec, newVL.level = db.vlog.minCompress, db.vlog.codec, db.vlog.level

	// Walk all leaf nodes via the linked list.
	t := db.tree
	for node := t.leafHead; node != nil; node = node.next {
		// Compute shift for this leaf.
		nh := memSparseIndexTreeHandler{node: node}
		memSparseIndexTreeHandlerInfoUpdate(&nh)

		for ai := 0; ai < node.count; ai++ {
			anchor := node.anchors[ai]
			if anchor.psize == 0 {
				continue
			}
			anchorLoff := uint64(anchor.loff + nh.shift)
			partition := db.cache.getPartition(anchor)
			fce, err := partition.getEntry(anchor, anchorLoff, db)
			if err != nil {
				partition.releaseEntry(fce)
				return stats, fmt.Errorf("vacuum: getEntry: %w", err)
			}

			// Check if any KV in this interval has a VPtr.
			hasVPtr := false
			for i := 0; i < fce.count; i++ {
				if fce.kvs[i].HasVPtr() {
					hasVPtr = true
					break
				}
			}
			if !hasVPtr {
				partition.releaseEntry(fce)
				continue
			}

			// Copy live VPtr values to new VLOG and update VPtrs in a temporary
			// slice. The cache is updated only after FlexSpace accepts the rewrite.
			updated := append([]KV(nil), fce.kvs[:fce.count]...)
			intervalEntriesCopied := int64(0)
			for i := 0; i < len(updated); i++ {
				if !updated[i].HasVPtr() {
					continue
				}
				// Read value from old VLOG.
				val, err := db.vlog.read(updated[i].Vptr)
				if err != nil {
					partition.releaseEntry(fce)
					newVL.close()
					db.vfs.Remove(newPath)
					return stats, fmt.Errorf("vacuum: read old vptr: %w", err)
				}
				// Append to new VLOG (preserve HLC from the KV).
				newVP, err := newVL.appendLocked(val, fce.kvs[i].Hlc)
				if err != nil {
					partition.releaseEntry(fce)
					newVL.close()
					db.vfs.Remove(newPath)
					return stats, fmt.Errorf("vacuum: append new VLOG: %w", err)
				}
				updated[i].Vptr = newVP
				intervalEntriesCopied++
			}

			// Re-encode the entire interval as a slotted page and rewrite
			// in FlexSpace. Using slotted page format (same as all other
			// write paths) avoids the kv128/slotted format mismatch that
			// caused bloat on subsequent loads.
			buf := slottedPageEncode(updated)
			newPSize := uint32(len(buf))
			anchor.unsorted = 0
			if _, err := db.updateAnchorPage(anchor, anchorLoff, buf, anchor.psize); err != nil {
				partition.releaseEntry(fce)
				newVL.close()
				db.vfs.Remove(newPath)
				return stats, fmt.Errorf("vacuum: update FlexSpace anchor key=%q loff=%d oldPSize=%d newPSize=%d maxLoff=%d: %w",
					anchor.key, anchorLoff, anchor.psize, newPSize, db.ff.tree.MaxLoff, err)
			}
			fce.kvs = append(fce.kvs[:0:0], updated...)
			fce.publish()
			if newPSize != anchor.psize {
				nh.idx = ai
				nh.shiftUpPropagate(int64(newPSize) - int64(anchor.psize))
				anchor.psize = newPSize
			}
			stats.EntriesCopied += intervalEntriesCopied
			stats.IntervalsRewritten++
			partition.releaseEntry(fce)
		}
	}

	// Sync new VLOG and FlexSpace.
	if err := newVL.sync(); err != nil {
		newVL.close()
		db.vfs.Remove(newPath)
		return stats, fmt.Errorf("vacuum: sync new VLOG: %w", err)
	}
	db.ff.Sync()
	if err := truncateFileToZero(db.vfs, readyPath); err != nil {
		newVL.close()
		return stats, fmt.Errorf("vacuum: create VLOG.new ready marker: %w", err)
	}
	if err := syncDir(db.vfs, db.Path); err != nil {
		newVL.close()
		return stats, fmt.Errorf("vacuum: sync VLOG.new ready marker: %w", err)
	}
	if testHookVacuumVLOGAfterFlexSpaceSyncBeforeRename != nil {
		if err := testHookVacuumVLOGAfterFlexSpaceSyncBeforeRename(db); err != nil {
			newVL.close()
			return stats, err
		}
	}

	// Close old VLOG fd, rename new -> old, reopen.
	oldPath := filepath.Join(db.Path, "LARGE.VLOG")
	newVL.close()
	if err := db.vfs.Rename(newPath, oldPath); err != nil {
		return stats, fmt.Errorf("vacuum: rename: %w", err)
	}
	_ = db.vfs.Remove(readyPath)
	db.dirSyncNeeded = true
	if err := db.vlog.reopen(oldPath); err != nil {
		return stats, fmt.Errorf("vacuum: reopen: %w", err)
	}

	if err := db.restampMemWalXLocked(); err != nil {
		return stats, fmt.Errorf("vacuum: %w", err)
	}

	stats.NewVLOGSize = db.vlog.size()
	stats.BytesReclaimed = stats.OldVLOGSize - stats.NewVLOGSize

	// Cache entries were updated in-place (VPtrs updated) and FlexSpace
	// was rewritten, so the cache remains consistent. Invalidate anyway
	// to be safe and free memory from intervals that were not rewritten.
	for node := t.leafHead; node != nil; node = node.next {
		for ai := 0; ai < node.count; ai++ {
			anchor := node.anchors[ai]
			if fce := anchor.loadFce(); fce != nil {
				fce.anchor = nil
				anchor.storeFce(nil)
			}
		}
	}
	db.cache.destroyAll()

	return stats, nil
}

// vacuumVLOGLiveBytesXLocked sums the on-disk VLOG entry bytes (header +
// stored value bytes) referenced by every live VPtr in FlexSpace. Caller holds topMutRW
// exclusively and has flushed the memtable.
func (db *FlexDB) vacuumVLOGLiveBytesXLocked() (live int64, err error) {
	// An entry's stored size is in its header, so collect the VPtrs and
	// read their headers in offset order.
	var vps []VPtr
	for node := db.tree.leafHead; node != nil; node = node.next {
		nh := memSparseIndexTreeHandler{node: node}
		memSparseIndexTreeHandlerInfoUpdate(&nh)
		for ai := 0; ai < node.count; ai++ {
			anchor := node.anchors[ai]
			if anchor.psize == 0 {
				continue
			}
			anchorLoff := uint64(anchor.loff + nh.shift)
			partition := db.cache.getPartition(anchor)
			fce, err := partition.getEntry(anchor, anchorLoff, db)
			if err != nil {
				partition.releaseEntry(fce)
				return 0, fmt.Errorf("vacuum: live-bytes getEntry: %w", err)
			}
			for i := 0; i < fce.count; i++ {
				if fce.kvs[i].HasVPtr() {
					vps = append(vps, fce.kvs[i].Vptr)
				}
			}
			partition.releaseEntry(fce)
		}
	}
	return db.vlog.liveEntryBytes(vps)
}

func (db *FlexDB) recoverVLOGVacuumTemp() error {
	if db.vlog == nil {
		return nil
	}
	newPath := filepath.Join(db.Path, "VLOG.new")
	readyPath := filepath.Join(db.Path, "VLOG.new.ready")
	if !fileExists(db.vfs, newPath) {
		_ = db.vfs.Remove(readyPath)
		return nil
	}
	oldPath := filepath.Join(db.Path, "LARGE.VLOG")

	currentErr := db.checkVLOGPointersNoLock()
	ready := fileExists(db.vfs, readyPath)
	if currentErr == nil && !ready {
		_ = db.vfs.Remove(newPath)
		return nil
	}

	currentVL := db.vlog
	tempVL, err := openValueLog(newPath, db.vfs)
	if err != nil {
		return fmt.Errorf("flexdb: recover VLOG vacuum temp: current VLOG invalid (%v), open VLOG.new: %w", currentErr, err)
	}
	db.vlog = tempVL
	tempErr := db.checkVLOGPointersNoLock()
	_, closeErr := tempVL.close()
	db.vlog = currentVL
	if closeErr != nil {
		return fmt.Errorf("flexdb: recover VLOG vacuum temp: close VLOG.new: %w", closeErr)
	}
	if tempErr != nil {
		return fmt.Errorf("flexdb: recover VLOG vacuum temp: current VLOG invalid (%v), VLOG.new invalid too: %w", currentErr, tempErr)
	}

	_, _ = currentVL.close()
	_ = db.vfs.Remove(oldPath)
	if err := db.vfs.Rename(newPath, oldPath); err != nil {
		return fmt.Errorf("flexdb: recover VLOG vacuum temp: promote VLOG.new: %w", err)
	}
	db.dirSyncNeeded = true
	if err := syncDir(db.vfs, db.Path); err != nil {
		return fmt.Errorf("flexdb: recover VLOG vacuum temp: sync dir: %w", err)
	}
	_ = db.vfs.Remove(readyPath)
	if err := currentVL.reopen(oldPath); err != nil {
		return fmt.Errorf("flexdb: recover VLOG vacuum temp: reopen promoted VLOG: %w", err)
	}
	db.vlog = currentVL
	return nil
}

func (db *FlexDB) checkVLOGPointersNoLock() error {
	const x = false
	if db.tree == nil {
		return nil
	}
	for snode := db.tree.leafHead; snode != nil; snode = snode.next {
		var nh memSparseIndexTreeHandler
		nh.node = snode
		memSparseIndexTreeHandlerInfoUpdate(&nh)
		for ai := 0; ai < snode.count; ai++ {
			anchor := snode.anchors[ai]
			if anchor == nil || anchor.psize == 0 {
				continue
			}
			anchorLoff := uint64(anchor.loff + nh.shift)
			partition := db.cache.getPartition(anchor)
			fce, err := partition.getEntry(anchor, anchorLoff, db)
			if err != nil {
				partition.releaseEntry(fce)
				return fmt.Errorf("anchor key=%q loff=%d: %w", anchor.key, anchorLoff, err)
			}
			for i := 0; i < fce.count; i++ {
				kv := &fce.kvs[i]
				if !kv.HasVPtr() {
					continue
				}
				if _, err := db.vlog.read(kv.Vptr); err != nil {
					partition.releaseEntry(fce)
					return fmt.Errorf("anchor key=%q kv=%q vptr={off:%d len:%d}: %w",
						anchor.key, kv.Key, kv.Vptr.Offset, kv.Vptr.Length, err)
				}
			}
			partition.releaseEntry(fce)
		}
	}
	return nil
}

// VacuumKVStats reports the results of a VacuumKV operation.
type VacuumKVStats struct {
	OldFileSize      int64
	NewFileSize      int64
	BytesReclaimed   int64
	PaddingReclaimed int64
	ExtentsRewritten int64
}

func (z *VacuumKVStats) String() (r string) {
	r = "VacuumKVStats{\n"
	r += fmt.Sprintf("       OldFileSize: %v,\n", formatInt64Under(z.OldFileSize))
	r += fmt.Sprintf("       NewFileSize: %v,\n", formatInt64Under(z.NewFileSize))
	r += fmt.Sprintf("   BytesReclaimed: %v,\n", formatInt64Under(z.BytesReclaimed))
	r += fmt.Sprintf("PaddingReclaimed: %v,\n", formatInt64Under(z.PaddingReclaimed))
	r += fmt.Sprintf("ExtentsRewritten: %v,\n", formatInt64Under(z.ExtentsRewritten))
	r += "}\n"
	return
}

// VacuumKV reclaims dead FLEXSPACE.KV.SLOT_BLOCKS space by rewriting all live extents
// sequentially to a new file and replacing the old file. This is an exclusive
// operation that acquires topMutRW.
//
// Crash safety: the new file and the new FlexTree replace the old ones
// together. A crash at any point leaves, after recovery, the old file
// under the old tree or the new file under the new tree (flexspace.go,
// recoverVacuumKV).
//
// VacuumKV does a one-time compaction of already-bloated databases. Algorithm:
// 1. Flush memtable, acquire exclusive locks
// 1b. Compact slotted page padding: decode each page, compute tight size,
//
//	Collapse the zero-padding in reverse loff order
//
// 2. Walk FlexTree leaf linked list, read/rewrite all live extents sequentially to a .vacuum file
// 3. Write the marker (.vacuum.ready), checkpoint the new FlexTree
// 4. Close old fd, rename .vacuum -> FLEXSPACE.KV.SLOT_BLOCKS, remove the marker, reopen; rebuild block manager
// 5. Rebuild anchor tree from FlexTree tags (replaces stale anchor loffs)
// 6. Clean up stale .vacuum files on OpenFlexSpaceCoW
//
// See the tests:
// TestFlexDB_VacuumKV_Basic - overwrites 200 keys, vacuums, verifies data integrity across reopen
// TestFlexDB_VacuumKV_WithDeletes - deletes half of 100 keys, vacuums, verifies correct keys survive
// .
func (db *FlexDB) VacuumKV() (*VacuumKVStats, error) {
	db.requireReadsAllowed()
	db.lockMaint()
	defer db.topMutRW.Unlock()
	return db.vacuumKVLocked()
}

// restampMemWalXLocked starts a new generation of the active MEMWAL,
// stamped with the FlexTree's version as it is now, after a FlexTree
// checkpoint that was not part of a flush of the memtable (a vacuum's).
// Without the redo log, recovery skips a MEMWAL whose header carries a
// tree version below the checkpoint's: its records are then taken to be
// in that checkpoint (recoverLocked). So a header left as the Sync before
// the vacuum wrote it made recovery skip everything written from the
// vacuum to the next Sync or rotation
// (TestRecovery_CommitAfterVacuumSurvivesCrash). Caller holds the
// exclusive lock; the memtable is empty and so is its MEMWAL.
func (db *FlexDB) restampMemWalXLocked() error {
	if !db.mt.empty.Load() {
		panicf("flexdb: restampMemWalXLocked with writes in the memtable")
	}
	ts := uint64(time.Now().UnixNano())
	if err := db.mt.logRestartSyncWithVersion(ts, db.ff.tree.PersistentVersion); err != nil {
		return fmt.Errorf("restart memwal: %w", err)
	}
	return nil
}

func (db *FlexDB) vacuumKVLocked() (*VacuumKVStats, error) {
	if db.snap != nil {
		return nil, ErrSnapshotActive
	}
	if err := db.prepareSnapshotMutation(); err != nil {
		return nil, err
	}
	stats := &VacuumKVStats{}

	// Flush memtable so all live data is in FlexSpace.
	if err := db.writeLockHeldSync(); err != nil {
		return stats, fmt.Errorf("vacuumkv: sync before vacuum: %w", err)
	}

	// Exclusive access to FlexSpace and memtable by topMutRW.

	ff := db.ff

	// Explicitly flush the FlexSpace block manager. db.Sync() may have been
	// a no-op (empty memtable), but the block manager could still have
	// unflushed data from a previous write that didn't fill a block.
	ff.Sync()

	// Record old file size.
	fi, err := ff.fdKV128blocks.Stat()
	if err != nil {
		return stats, fmt.Errorf("vacuumkv: stat old file: %w", err)
	}
	stats.OldFileSize = fi.Size()

	if ff.tree.LeafHead.IsIllegal() {
		// Empty tree - nothing to vacuum.
		return stats, nil
	}

	// Create new file.
	dataPath := filepath.Join(ff.Path, "FLEXSPACE.KV.SLOT_BLOCKS")
	vacuumPath := dataPath + vacuumKVSuffix
	readyPath := dataPath + vacuumKVReadySuffix
	// Nothing of an earlier vacuum is left: its marker would vouch for
	// the file written now, before it is complete (flexspace.go,
	// recoverVacuumKV).
	if fileExists(db.vfs, readyPath) {
		if err := db.vfs.Remove(readyPath); err != nil {
			return stats, fmt.Errorf("vacuumkv: remove old marker: %w", err)
		}
		if err := syncDir(db.vfs, ff.Path); err != nil {
			return stats, fmt.Errorf("vacuumkv: sync directory: %w", err)
		}
	}
	if fileExists(db.vfs, vacuumPath) {
		if err := db.vfs.Remove(vacuumPath); err != nil {
			return stats, fmt.Errorf("vacuumkv: remove old vacuum file: %w", err)
		}
	}
	//newFD, err := db.vfs.OpenFile(vacuumPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0644)
	newFD, err := db.vfs.OpenReadWrite(vacuumPath, vfs.WriteCategoryUnspecified)
	if err != nil {
		return stats, fmt.Errorf("vacuumkv: create vacuum file: %w", err)
	}

	// Walk all leaf nodes via the linked list, rewriting extents sequentially.
	// Slotted pages are decoded and re-encoded tightly to remove zero-padding
	// (which sits between entry records and values in the page layout).
	// We build a new FlexTree rather than modifying the old one, since changing
	// extent Len values would require fixing all internal node pivots and shifts.
	type compactedExtent struct {
		poff uint64
		len  uint32
		tag  uint16
	}
	var extents []compactedExtent
	writeOffset := uint64(0)
	nodeID := ff.tree.LeafHead
	for !nodeID.IsIllegal() {
		le := ff.tree.GetLeaf(nodeID)
		for i := uint32(0); i < le.Count; i++ {
			ext := &le.Extents[i]
			if ext.IsHole() {
				continue // holes have no physical storage
			}
			oldLen := uint64(ext.Len)
			poff := ext.Address()
			tag := ext.Tag()

			// Read data from old file. After ff.Sync() above, the block
			// manager has been flushed (blkoff=0), so all data is on disk.
			// Read directly from the file to avoid any stale-buffer issues.
			buf := make([]byte, oldLen)
			readErr := readAtFull(ff.fdKV128blocks, buf, int64(poff), "vacuumkv old extent")
			if readErr != nil {
				newFD.Close()
				db.vfs.Remove(vacuumPath)
				return stats, readErr
			}

			// Compact slotted pages by removing tombstones and zero-padding.
			writeBuf := buf
			if slottedPageIsSlotted(buf) {
				kvs, _, decErr := slottedPageDecode(buf)
				if decErr == nil && len(kvs) > 0 {
					live := kvs[:0]
					for _, kv := range kvs {
						if !kv.isTombstone() {
							live = append(live, kv)
						}
					}
					if len(live) == 0 {
						stats.PaddingReclaimed += int64(oldLen)
						continue
					}
					tight := slottedPageEncode(live)
					writeBuf = tight
					if len(tight) < len(buf) {
						stats.PaddingReclaimed += int64(len(buf) - len(tight))
					}
				}
			}

			newLen := uint32(len(writeBuf))

			// Ensure the extent does not cross a block boundary.
			// The block manager expects all extents to reside within
			// a single 4 MB block. If the extent would cross, skip
			// to the start of the next block.
			blkEnd := ((writeOffset >> FLEXSPACE_BLOCK_BITS) + 1) << FLEXSPACE_BLOCK_BITS
			if writeOffset+uint64(newLen) > blkEnd {
				writeOffset = blkEnd
			}

			// Write sequentially to new file.
			if writeErr := writeAtFull(newFD, writeBuf, int64(writeOffset), "vacuumkv new extent"); writeErr != nil {
				newFD.Close()
				db.vfs.Remove(vacuumPath)
				return stats, writeErr
			}

			extents = append(extents, compactedExtent{
				poff: writeOffset,
				len:  newLen,
				tag:  tag,
			})

			writeOffset += uint64(newLen)
			stats.ExtentsRewritten++
		}
		nodeID = le.Next
	}

	// Build a new FlexTree from the compacted extents. This ensures all
	// internal node pivots and shifts are consistent with the new loff layout.
	oldTree := ff.tree
	newTree := NewFlexTree(oldTree.fs)
	newTree.MaxExtentSize = oldTree.MaxExtentSize
	newTree.cowEnabled = oldTree.cowEnabled
	newTree.Path = oldTree.Path
	newTree.metaFD = oldTree.metaFD
	newTree.nodeFD = oldTree.nodeFD
	newTree.metaNextOff = oldTree.metaNextOff
	newTree.metaFileCap = oldTree.metaFileCap
	newTree.nodesFileCap = oldTree.nodesFileCap
	// The new tree's pages go where the old tree's are not: in its free
	// slots and past its last one. Starting at slot 0, the checkpoint
	// below wrote over the old tree's pages before its commit record,
	// and a crash between the two left no tree at all.
	newTree.maxSlotID = oldTree.maxSlotID
	newTree.freeSlots = append([]int64(nil), oldTree.freeSlots...)
	// Copy cumulative counters so they survive vacuum.
	newTree.totalLogicalBytesWrit = oldTree.totalLogicalBytesWrit
	newTree.totalPhysicalBytesWrit = oldTree.totalPhysicalBytesWrit
	newTree.PersistentVersion = oldTree.PersistentVersion
	newTree.MaxHLC = oldTree.MaxHLC
	newTree.liveKeys = oldTree.liveKeys
	newTree.liveBigKeys = oldTree.liveBigKeys
	newTree.liveSmallKeys = oldTree.liveSmallKeys
	// Initialize root leaf node (InsertWTag needs a valid root).
	root := newTree.AllocLeaf()
	root.Dirty = true
	newTree.NodeCount++
	newTree.Root = root.NodeID
	newTree.LeafHead = root.NodeID
	loff := uint64(0)
	for _, ext := range extents {
		newTree.InsertWTag(loff, ext.poff, ext.len, ext.tag)
		loff += uint64(ext.len)
	}
	// Sync the new file to ensure all data is durable before we rename.
	if err := newFD.Sync(); err != nil {
		newFD.Close()
		db.vfs.Remove(vacuumPath)
		return stats, fmt.Errorf("vacuumkv: sync new file: %w", err)
	}
	newFD.Close()

	// The new file and the new tree change places with the old ones in
	// the steps below, each durable before the next, and a crash after
	// any of them recovers to the one pair or the other (flexspace.go,
	// recoverVacuumKV; TestRecovery_CrashInsideVacuumKV). The rename
	// came first before, then the checkpoint: a crash between them left
	// the old tree over the new file.
	//
	// The marker: the new file is complete, and goes with the tree of
	// this version.
	newVersion := oldTree.PersistentVersion + 1
	if err := writeVacuumKVMarker(db.vfs, readyPath, newVersion, int64(writeOffset)); err != nil {
		db.vfs.Remove(readyPath)
		db.vfs.Remove(vacuumPath)
		return stats, fmt.Errorf("vacuumkv: write marker: %w", err)
	}
	if err := syncDir(db.vfs, ff.Path); err != nil {
		db.vfs.Remove(readyPath)
		db.vfs.Remove(vacuumPath)
		return stats, fmt.Errorf("vacuumkv: sync directory after marker: %w", err)
	}
	if testHookVacuumKV != nil {
		testHookVacuumKV("marked")
	}

	// The new tree's checkpoint: the vacuum has happened once its commit
	// record is durable. Every node of the new tree is dirty.
	ff.tree = newTree
	ff.tree.MarkAllInternalsDirty()
	err = ff.tree.SyncCoW()
	if err == nil && ff.tree.PersistentVersion != newVersion {
		panicf("vacuumkv: the new tree's checkpoint has version %d, the marker says %d", ff.tree.PersistentVersion, newVersion)
	}
	if err != nil {
		// Whether the commit record is durable is not known, and the
		// marker stays, for recovery to tell. Here the old tree and the
		// old file go on. The old tree skips the version the marker
		// names, and the slots the new tree was written to.
		oldTree.PersistentVersion = newVersion
		oldTree.maxSlotID = newTree.maxSlotID
		oldTree.freeSlots = newTree.freeSlots
		oldTree.nodesFileCap = newTree.nodesFileCap
		ff.tree = oldTree
		return stats, fmt.Errorf("vacuumkv: sync cow: %w", err)
	}
	// The old tree's slots are free now.
	ff.tree.rebuildFreeSlots()
	if testHookVacuumKV != nil {
		testHookVacuumKV("checkpointed")
	}

	// Close old fd, rename new -> old, reopen.
	ff.fdKV128blocks.Close()
	if err := db.vfs.Rename(vacuumPath, dataPath); err != nil { // oldpath, newpath
		return stats, fmt.Errorf("vacuumkv: rename: %w", err)
	}
	if err := syncDir(db.vfs, ff.Path); err != nil {
		return stats, fmt.Errorf("vacuumkv: sync directory after rename: %w", err)
	}
	if testHookVacuumKV != nil {
		testHookVacuumKV("renamed")
	}
	// The marker goes, durably: left behind, it would vouch for the
	// next vacuum's file before that is complete.
	if err := db.vfs.Remove(readyPath); err != nil {
		return stats, fmt.Errorf("vacuumkv: remove marker: %w", err)
	}
	if testHookVacuumKV != nil {
		testHookVacuumKV("unmarked")
	}
	if err := syncDir(db.vfs, ff.Path); err != nil {
		return stats, fmt.Errorf("vacuumkv: sync directory after marker removal: %w", err)
	}
	//newFD2, err := db.vfs.OpenFile(dataPath, os.O_RDWR, 0644)
	newFD2, err := db.vfs.OpenReadWrite(dataPath, vfs.WriteCategoryUnspecified)

	if err != nil {
		return stats, fmt.Errorf("vacuumkv: reopen: %w", err)
	}
	ff.fdKV128blocks = newFD2

	// Truncate the new file to exactly writeOffset so that no stale
	// data from the old file lingers beyond the live extents. Without
	// this, a second VacuumKV would try to read poff values that
	// point into the compacted region - past the actual data - and
	// get EOF because the .vacuum file is smaller than those offsets.
	if err := ff.fdKV128blocks.Truncate(int64(writeOffset)); err != nil {
		return stats, fmt.Errorf("vacuumkv: truncate: %w", err)
	}

	// Reset block manager: rebuild blkusage from the updated FlexTree.
	// Zero the arrays, then bmInit sets blkdist[0] and freeBlocks itself.
	for i := range ff.bm.blkusage {
		ff.bm.blkusage[i] = 0
	}
	for i := range ff.bm.blkdist {
		ff.bm.blkdist[i] = 0
	}
	ff.bm.freeBlocks = 0
	// Clear the stale write buffer so bm.read() can't serve old data.
	for i := range ff.bm.buf {
		ff.bm.buf[i] = 0
	}
	bmInit(ff.bm, ff.tree, ff.fdKV128blocks)

	// After vacuum, data is compacted sequentially from offset 0. The last
	// block may be partially filled. Override bmInit's block selection to
	// continue writing within the last data block instead of jumping to the
	// next empty block (which would leave a gap in the file).
	if writeOffset > 0 {
		lastDataBlk := writeOffset >> FLEXSPACE_BLOCK_BITS
		blkOff := writeOffset & (FLEXSPACE_BLOCK_SIZE - 1)
		if blkOff > 0 {
			// Partially filled block - continue writing here.
			ff.bm.blkid = lastDataBlk
			ff.bm.blkoff = blkOff
			// Data at buf[0:blkOff] was loaded from the already-synced
			// vacuum file, so mark it as flushed. Without this, a stale
			// flushedOff from before vacuum could cause flush() to skip
			// writing new data appended after blkOff.
			ff.bm.flushedOff = blkOff

			// Populate the write buffer with existing data from this block
			// so that bm.read() can serve data from the unflushed portion.
			blkStart := int64(lastDataBlk << FLEXSPACE_BLOCK_BITS)
			if err := readAtFull(ff.fdKV128blocks, ff.bm.buf[:blkOff], blkStart, "vacuumkv reload partial block"); err != nil {
				return stats, err
			}
		}
	}

	// Also truncate trailing empty blocks to reclaim any remaining
	// slack from block-alignment rounding.
	ff.truncateTrailingBlocks()

	// Invalidate the sequential IO cache - poffs have all changed.
	ff.globalEpoch++

	// Truncate and rewrite redo log header.
	ff.logTruncate()
	ff.writeLogVersion()
	ff.redoLogFlushAndSync()

	// Rebuild anchor tree from FlexTree tags (loffs and poffs changed).
	// This also invalidates all interval caches since the old anchor tree
	// is destroyed and replaced.
	db.cache.destroyAll()
	db.rebuildAnchorsFromTags(true)

	if err := db.restampMemWalXLocked(); err != nil {
		return stats, fmt.Errorf("vacuumkv: %w", err)
	}

	stats.NewFileSize = int64(writeOffset)
	stats.BytesReclaimed = stats.OldFileSize - stats.NewFileSize

	return stats, nil
}

// IntegrityError describes a single integrity violation.
type IntegrityError struct {
	Check  string // which check failed
	Detail string // human-readable details
	Fatal  bool   // if true, subsequent checks may be unreliable
}

func (e IntegrityError) Error() string {
	return fmt.Sprintf("[%s] %s", e.Check, e.Detail)
}

func (db *FlexDB) extraAnchorTagsInInterval(anchorLoff uint64, psize uint64) []uint64 {
	if psize <= 1 || db.ff == nil || db.ff.tree == nil {
		return nil
	}
	end := anchorLoff + psize
	fp := db.ff.tree.PosGet(anchorLoff)
	if !fp.Valid() {
		return nil
	}
	var extras []uint64
	for fp.Valid() {
		ext := &fp.node.Extents[fp.Idx]
		extStart := fp.GetLoff()
		if extStart >= end {
			break
		}
		if extStart > anchorLoff && flexdbTagIsAnchor(ext.Tag()) {
			extras = append(extras, extStart)
			if len(extras) >= 8 {
				break
			}
		}
		fp.ForwardExtent()
	}
	return extras
}

// CheckIntegrity performs a read-only consistency check of the FlexDB.
// It flushes the memtable first, then acquires a read lock on FlexSpace.
//
// Checks performed:
//  1. FlexTree leaf linked list: no cycles, prev/next consistency
//  2. Extent validity: every non-hole extent has poff + len within file bounds
//  3. Extent readability: data at every extent can be read from disk
//  4. Block usage: recomputed from FlexTree matches the block manager's state
//  5. Sparse index: every anchor interval has a matching FlexTree tag
//     and is readable and kv128-decodable
//  6. Sorted keys: keys within each decoded interval are in sorted order
//  7. Anchor coverage: anchor loff+psize spans tile the FlexSpace without gaps/overlaps
//  8. VLOG values: for every KV with a VPtr, read the VLOG entry and verify
//     its hdrCRC, valCRC (stored bytes) and rawCRC (decoded value)
//
// Returns nil if no errors found.
func (db *FlexDB) CheckIntegrity() []IntegrityError {
	db.requireReadsAllowed()
	db.lockMaint()
	const x = true
	defer db.topMutRW.Unlock()

	var errs []IntegrityError
	addErr := func(check, detail string, fatal bool) {
		errs = append(errs, IntegrityError{Check: check, Detail: detail, Fatal: fatal})
	}

	// Flush memtable so FlexSpace has all live data.
	syncErr := db.snapshotFault
	if db.snap == nil && syncErr == nil {
		syncErr = db.writeLockHeldSync()
	}
	if syncErr != nil {
		addErr("sync_before_integrity", fmt.Sprintf("flush before integrity check failed: %v", syncErr), true)
		return errs
	}

	ff := db.ff
	tree := ff.tree

	// ---- Check 1: File stat ----
	fi, err := ff.fdKV128blocks.Stat()
	if err != nil {
		addErr("file_stat", fmt.Sprintf("cannot stat FLEXSPACE.KV.SLOT_BLOCKS: %v", err), true)
		return errs
	}
	fileSize := fi.Size()

	// ---- Check 2: FlexTree leaf linked list + extent validity ----
	leafCount := 0
	extentCount := uint64(0)
	totalExtentBytes := uint64(0)
	computedBlkUsage := make([]uint64, FLEXSPACE_BLOCK_COUNT)

	nodeID := tree.LeafHead
	visited := make(map[NodeID]bool)
	prevNodeID := IllegalID

	for !nodeID.IsIllegal() {
		if visited[nodeID] {
			addErr("leaf_linked_list", fmt.Sprintf("cycle detected at nodeID=%d", nodeID), true)
			break
		}
		visited[nodeID] = true
		leafCount++

		le := tree.GetLeaf(nodeID)

		// Verify prev pointer
		if le.Prev != prevNodeID {
			addErr("leaf_linked_list",
				fmt.Sprintf("leaf %d: prev=%d, expected=%d", nodeID, le.Prev, prevNodeID), false)
		}

		// Verify extents within this leaf
		for i := uint32(0); i < le.Count; i++ {
			ext := &le.Extents[i]
			extentCount++

			if ext.IsHole() {
				continue
			}

			poff := ext.Address()
			length := uint64(ext.Len)

			if length == 0 {
				addErr("extent_validity",
					fmt.Sprintf("leaf %d ext %d: zero-length non-hole extent", nodeID, i), false)
				continue
			}

			// Check that poff + length is within file bounds
			if int64(poff+length) > fileSize {
				addErr("extent_validity",
					fmt.Sprintf("leaf %d ext %d: poff=%d len=%d exceeds file size %d",
						nodeID, i, poff, length, fileSize), false)
				continue
			}

			// Accumulate block usage
			blkid := poff >> FLEXSPACE_BLOCK_BITS
			endBlkid := (poff + length - 1) >> FLEXSPACE_BLOCK_BITS
			if blkid != endBlkid {
				addErr("extent_validity",
					fmt.Sprintf("leaf %d ext %d: extent spans blocks %d-%d (poff=%d len=%d)",
						nodeID, i, blkid, endBlkid, poff, length), false)
			}
			if blkid < FLEXSPACE_BLOCK_COUNT {
				computedBlkUsage[blkid] += length
			}

			totalExtentBytes += length

			// Check that data is readable from disk
			readBuf := make([]byte, length)
			n, readErr := ff.fdKV128blocks.ReadAt(readBuf, int64(poff))
			if readErr != nil || uint64(n) != length {
				addErr("extent_readable",
					fmt.Sprintf("leaf %d ext %d: read failed at poff=%d len=%d: err=%v n=%d",
						nodeID, i, poff, length, readErr, n), false)
			}
		}

		// Verify loffs are non-decreasing within leaf
		for i := uint32(1); i < le.Count; i++ {
			if le.Extents[i].Loff < le.Extents[i-1].Loff {
				addErr("extent_order",
					fmt.Sprintf("leaf %d: loff[%d]=%d < loff[%d]=%d (not sorted)",
						nodeID, i, le.Extents[i].Loff, i-1, le.Extents[i-1].Loff), false)
			}
		}

		prevNodeID = nodeID
		nodeID = le.Next
	}

	// ---- Check 3: Block usage consistency ----
	for i := uint64(0); i < FLEXSPACE_BLOCK_COUNT; i++ {
		actual := uint64(ff.bm.blkusage[i])
		computed := computedBlkUsage[i]
		if actual != computed {
			addErr("block_usage",
				fmt.Sprintf("block %d: bm.blkusage=%d, computed from tree=%d",
					i, actual, computed), false)
		}
	}

	// ---- Check 4: MaxLoff consistency ----
	// Sum of all extent lengths (including holes) should equal MaxLoff
	sumLoff := uint64(0)
	nodeID = tree.LeafHead
	for !nodeID.IsIllegal() {
		le := tree.GetLeaf(nodeID)
		for i := uint32(0); i < le.Count; i++ {
			sumLoff += uint64(le.Extents[i].Len)
		}
		nodeID = le.Next
	}
	if sumLoff != tree.MaxLoff {
		addErr("maxloff",
			fmt.Sprintf("sum of extent lengths=%d != tree.MaxLoff=%d",
				sumLoff, tree.MaxLoff), false)
	}

	// A reset hides the original anchors from queries. They still describe
	// the frozen checkpoint and must be checked for structural integrity.
	anchors := db.tree
	if db.snap != nil {
		if e := db.checkSnapshotOverlay(); e != nil {
			addErr("snapshot_overlay", e.Error(), true)
		}
		anchors = db.snap.baseTree
	}
	// ---- Check 5: Sparse index anchor intervals ----
	if anchors == nil || anchors.leafHead == nil {
		return errs
	}

	anchorCount := 0
	totalAnchorBytes := uint64(0)
	prevAnchorEndLoff := uint64(0)
	ffSize := ff.Size()
	vlogChecked := 0

	// checkVlogValue verifies a single KV's VLOG entry if it has a VPtr.
	checkVlogValue := func(kv *KV, anchorIdx int, anchorKey string) {
		if !kv.HasVPtr() {
			return
		}
		if db.vlog == nil {
			addErr("vlog_value",
				fmt.Sprintf("anchor %d (key=%q): KV %q has VPtr but no VLOG file",
					anchorIdx, anchorKey, kv.Key), false)
			return
		}
		// read() verifies the hdrCRC, valCRC and rawCRC.
		_, err := db.vlog.read(kv.Vptr)
		if err != nil {
			addErr("vlog_value",
				fmt.Sprintf("anchor %d (key=%q): KV %q VPtr{Off=%d,Len=%d}: %v",
					anchorIdx, anchorKey, kv.Key, kv.Vptr.Offset, kv.Vptr.Length, err), false)
			return
		}
		vlogChecked++
	}

	for snode := anchors.leafHead; snode != nil; snode = snode.next {
		var nh memSparseIndexTreeHandler
		nh.node = snode
		memSparseIndexTreeHandlerInfoUpdate(&nh)

		for ai := 0; ai < snode.count; ai++ {
			anchor := snode.anchors[ai]
			if anchor == nil {
				addErr("sparse_index",
					fmt.Sprintf("nil anchor at node pos %d", ai), false)
				continue
			}
			anchorLoff := uint64(anchor.loff + nh.shift)
			psize := uint64(anchor.psize)
			anchorCount++

			// Check for gaps/overlaps between adjacent anchors
			if anchorCount > 1 && anchorLoff != prevAnchorEndLoff {
				addErr("anchor_coverage",
					fmt.Sprintf("anchor %d (key=%q): loff=%d but previous anchor ended at %d (gap/overlap=%d)",
						anchorCount, anchor.key, anchorLoff, prevAnchorEndLoff,
						int64(anchorLoff)-int64(prevAnchorEndLoff)), false)
			}
			prevAnchorEndLoff = anchorLoff + psize
			totalAnchorBytes += psize

			if psize == 0 {
				continue // empty anchor (e.g., sentinel at start)
			}

			tag, tagErr := ff.GetTag(anchorLoff)
			if tagErr != nil || !flexdbTagIsAnchor(tag) {
				addErr("anchor_tag",
					fmt.Sprintf("anchor %d (key=%q): loff=%d psize=%d missing FlexTree anchor tag: tag=0x%04x err=%v",
						anchorCount, anchor.key, anchorLoff, psize, tag, tagErr), false)
			}
			if extras := db.extraAnchorTagsInInterval(anchorLoff, psize); len(extras) > 0 {
				addErr("extra_anchor_tag",
					fmt.Sprintf("anchor %d (key=%q): interval loff=%d psize=%d has extra FlexTree anchor tags at loffs=%v",
						anchorCount, anchor.key, anchorLoff, psize, extras), false)
			}

			// Verify the interval is within FlexSpace bounds
			if anchorLoff+psize > ffSize {
				addErr("anchor_bounds",
					fmt.Sprintf("anchor %d (key=%q): loff=%d psize=%d exceeds FlexSpace size %d",
						anchorCount, anchor.key, anchorLoff, psize, ffSize), false)
				continue
			}

			// Read the interval from FlexSpace
			itvBuf := make([]byte, psize)
			n, readErr := ff.Read(itvBuf, anchorLoff, psize)
			if readErr != nil || uint64(n) != psize {
				addErr("anchor_readable",
					fmt.Sprintf("anchor %d (key=%q): read loff=%d psize=%d failed: err=%v n=%d",
						anchorCount, anchor.key, anchorLoff, psize, readErr, n), false)
				continue
			}

			// Decode all KVs in the interval (slotted page + kv128 overflow)
			src := itvBuf
			kvCount := 0
			var prevKey string
			hasPrev := false

			if slottedPageIsSlotted(src) {
				kvs, consumed, decErr := slottedPageDecode(src)
				if decErr != nil {
					addErr("slotted_decode",
						fmt.Sprintf("anchor %d (key=%q): slottedPageDecode failed: %v",
							anchorCount, anchor.key, decErr), false)
				} else {
					for ki := range kvs {
						kvCount++
						if hasPrev && kvs[ki].Key < prevKey {
							addErr("key_order",
								fmt.Sprintf("anchor %d (key=%q): key %q < prev key %q at position %d",
									anchorCount, anchor.key, kvs[ki].Key, prevKey, kvCount), false)
						}
						prevKey = kvs[ki].Key
						hasPrev = true
						checkVlogValue(&kvs[ki], anchorCount, anchor.key)
					}
					src = src[consumed:]
				}
			}

			// All KV.SLOT_BLOCKS data should be slotted page format.
			if len(src) > 0 {
				addErr("unexpected_format",
					fmt.Sprintf("anchor %d (key=%q): %d unexpected non-slotted trailing bytes at byte %d of %d, first bytes: %x",
						anchorCount, anchor.key, len(src), int(psize)-len(src), psize, src[:min(len(src), 16)]), false)
			}
		}
	}

	// ---- Check 6: Anchor coverage matches FlexSpace size ----
	if totalAnchorBytes != ffSize && ffSize > 0 {
		addErr("anchor_total_size",
			fmt.Sprintf("total anchor psize sum=%d != FlexSpace size=%d",
				totalAnchorBytes, ffSize), false)
	}

	return errs
}

// Sync flushes all in-memory data in the active memtable to
// disk in FLEXSPACE.KV128.BLOCKS and fsyncs it.
// Users must call Sync after Puts for them to be durable.
func (db *FlexDB) Sync() (err error) {
	if ok, err := db.syncShared(); ok {
		if err == nil {
			db.maybeKickAutoVacuum()
		}
		return err
	}
	db.lockMaint()
	autoVacuumHandoff := false
	defer func() {
		if err == nil {
			autoVacuumHandoff = db.maybeStartAutoVacuumXLocked()
		}
		if !autoVacuumHandoff {
			db.topMutRW.Unlock()
		}
	}()
	err = db.writeLockHeldSync()
	return err
}

// maybePiggybackGC runs GC if PiggybackGC_on_SyncOrFlush is enabled
// and the garbage fraction exceeds GCGarbagePct. Called with write lock held.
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
	if total == 0 {
		return // avoid divide by zero
	}
	frac := float64(garbage) / float64(total)
	if frac < threshold {
		//vv("piggyback GC skipped: frac = %0.2f < thresh = %0.2f", frac, threshold)
		return
	}
	//vv("piggyback GC starting: frac = %0.2f", frac)
	start := time.Now()
	db.ff.GC()
	db.piggyGCStats.LastGCTime = time.Now()
	db.piggyGCStats.LastGCDuration = time.Since(start)
	db.piggyGCStats.TotalGCRuns++
	//vv("piggyback GC done in %v. db.piggyGCStats.TotalGCRuns=%v", db.piggyGCStats.LastGCDuration, db.piggyGCStats.TotalGCRuns)
}

func (db *FlexDB) autoVacuumDeletedThresholdBytes() int64 {
	kb := db.cfg.AutoVacuumDeletedAboveKB
	if kb <= 0 {
		kb = 100 * 1024
	}
	return kb * 1024
}

func (db *FlexDB) autoVacuumShouldRunLocked() bool {
	if db.cfg.AutoVacuumPct <= 0 {
		return false
	}
	deleted := atomic.LoadInt64(&db.autoVacuumDeletedBytes)
	if len(db.mt.pendingKS) != 0 && !db.mt.flushCorrectedAny {
		// Obsolete bytes of writes whose FlexSpace old version is only
		// accounted at flush (pending_keystate.go). With auto-vacuum on,
		// this resolves each deferred key once, as the trigger needs it.
		db.mt.pendingMu.Lock()
		db.resolvePendingKeyStatesLocked(db.mt)
		deleted += db.mt.pendingDelta.deletedBytes
		db.mt.pendingMu.Unlock()
	}
	return db.autoVacuumRatioMet(deleted)
}

// autoVacuumRatioMet reports that deleted bytes pass the threshold and the
// configured share of what is on disk.
func (db *FlexDB) autoVacuumRatioMet(deleted int64) bool {
	if deleted < db.autoVacuumDeletedThresholdBytes() {
		return false
	}
	resident := mustStatFileSize(db.ff.fdKV128blocks)
	if db.vlog != nil {
		resident += db.vlog.size()
	}
	denom := resident + deleted
	if denom <= 0 {
		return false
	}
	return float64(deleted)/float64(denom) >= db.cfg.AutoVacuumPct
}

// maybeStartAutoVacuumXLockedLocked starts a one-shot background vacuum by handing
// off the caller's topMutRW write lock. If it returns true, the caller must
// not unlock topMutRW; the autovacuum goroutine now owns that responsibility.
// The X suffix indicates the topMutRW write lock is held and the caller
// has eXclusive access to the db.
func (db *FlexDB) maybeStartAutoVacuumXLocked() bool {
	if db.snap != nil || db.restoreID != "" || db.snapshotFault != nil || !db.autoVacuumShouldRunLocked() {
		return false
	}
	go db.autoVacuumWorkerLocked()
	return true
}

func (db *FlexDB) writeLockHeldSync() error {
	return db.writeLockHeldSyncR(false)
}

func (db *FlexDB) writeLockHeldSyncCheckpoint() error {
	return db.writeLockHeldSyncR(true)
}

func (db *FlexDB) writeLockHeldSyncR(forceTreeCheckpoint bool) error {
	if db.snapshotFault != nil {
		return db.snapshotFault
	}
	if db.snap != nil {
		return db.forceSnapshot()
	}
	if db.restoreID != "" {
		return nil
	}
	const x = true
	mtWasEmpty := db.mt.empty.Load()
	cacheDirty := db.cache != nil && db.cache.hasDirtyPages()
	if mtWasEmpty && !forceTreeCheckpoint && !cacheDirty && !db.dirSyncNeeded {
		return nil // nothing to flush
	}

	// Flush WAL bytes before moving the memtable into FlexSpace, but do not
	// force the WAL here. Commit(doFsync=true) already provides per-commit WAL
	// durability. Commit(false) is only promised durable after Sync returns, and
	// by then these KVs have been written through the FlexSpace durable path.
	if !mtWasEmpty {
		if err := db.mt.logFlush(); err != nil {
			return fmt.Errorf("flexdb: Sync flush memwal: %w", err)
		}
		if err := db.flushMemtable(x); err != nil {
			return fmt.Errorf("flexdb: Sync flush memtable: %w", err)
		}
	}
	if err := db.cache.flushDirtyPages(); err != nil {
		return fmt.Errorf("flexdb: Sync flush dirty pages: %w", err)
	}

	// notice that typically we do not sync the db.vlog here;
	// it has already been synced on each large value
	// Put() or Batch.Commit(), so that the VPtr in
	// the MEMWAL will point to something durable...
	// but this has a pretty big (slow) cost for
	// individual Puts. But, db.cfg.OmitMemWalFsync true
	// means we did not actually do the sync in
	// the Put/Batch Put of vlog.appendAndSync, so we
	// have to do it now.
	if db.cfg.OmitMemWalFsync {
		if err := db.vlog.sync(); err != nil {
			return fmt.Errorf("flexdb: Sync VLOG: %w", err)
		}
	}

	db.persistCounters()
	if forceTreeCheckpoint {
		db.ff.SyncCheckpoint()
	} else {
		db.ff.Sync() // fsyncs FLEXSPACE.KV128.BLOCKS
	}
	db.maybePiggybackGC()
	db.verifyAnchorTags()

	// Sync the parent directory so new/renamed files are durable.
	if db.dirSyncNeeded {
		if err := syncDir(db.vfs, db.Path); err != nil {
			return fmt.Errorf("flexdb: sync dir: %w", err)
		}
		db.dirSyncNeeded = false
	}

	ts := uint64(time.Now().UnixNano())
	if err := db.writeLockHeldTruncateMemWALAfterSync(ts, db.ff.tree.PersistentVersion, forceTreeCheckpoint); err != nil {
		return fmt.Errorf("flexdb: Sync truncate memwal: %w", err)
	}

	db.mt.clearData(x)

	return nil
}

// writeLockHeldTruncateMemWALAfterSync starts the MEMWAL's next
// generation once its records are in synced FlexSpace. A forced
// checkpoint (for a snapshot, whose files must be exactly the data)
// empties the file; otherwise it is written over in place.
func (db *FlexDB) writeLockHeldTruncateMemWALAfterSync(timestamp, treeVersion uint64, truncate bool) error {
	switch {
	case truncate && db.cfg.OmitMemWalFsync:
		return db.mt.logTruncateWithVersion(timestamp, treeVersion)
	case truncate:
		return db.mt.logTruncateSyncWithVersion(timestamp, treeVersion)
	case db.cfg.OmitMemWalFsync:
		return db.mt.logRestartWithVersion(timestamp, treeVersion)
	}
	return db.mt.logRestartSyncWithVersion(timestamp, treeVersion)
}

var ErrKeyEmpty = fmt.Errorf("key cannot be the empty string")

// ErrMemoryFull: a write found the active memtable at its hard cap while a
// View was open. Waiting for room could mean waiting for that View, which
// may be the writer's own; the write is refused instead. End the Views
// and try again.
var ErrMemoryFull = errors.New("yogadb: memtable full while a View is open")

func validateUserKey(key string) error {
	if key == "" {
		return ErrKeyEmpty
	}
	if len(key) > MaxKeySize {
		return fmt.Errorf("flexdb: key too large (max %d bytes)", MaxKeySize)
	}
	return nil
}

func validateKV128RecordSize(kv KV) error {
	if err := validateUserKey(kv.Key); err != nil {
		return err
	}
	return validateKV128RecordSizeAfterUserKey(kv)
}

func validateKV128RecordSizeAfterUserKey(kv KV) error {
	if !kv.isTombstone() && !kv.HasVPtr() && len(kv.Value) > vlogInlineThreshold {
		return fmt.Errorf("flexdb: inline value too large without VLOG (max %d bytes)", vlogInlineThreshold)
	}
	g := GreenMEMWAL_KV{
		WalRecordType: MEMWAL_KV,
		VptrLength:    kv.Vptr.Length,
		VptrOffset:    kv.Vptr.Offset,
		Hlc:           int64(kv.Hlc),
		Key:           kv.Key,
		InlineVal:     kv.Value,
	}
	payloadSize := g.compactPayloadSize()
	size := msgpackByteSliceFrameSize(payloadSize) + msgpackByteSliceFrameSize(8)
	if size >= memtableWalBufCap {
		return fmt.Errorf("flexdb: KV too large for MEMWAL record (size %d, max %d bytes)", size, memtableWalBufCap-1)
	}
	if size := slottedPageHeaderSize + slottedKVEncodedSize(kv, kv.Hlc) + slottedPageCRCSize; size > slottedPageMaxSize {
		return fmt.Errorf("flexdb: KV too large for slotted page (size %d, max %d bytes)", size, slottedPageMaxSize)
	}
	return nil
}

// recoverIterIOErr is deferred in Find/Get/Update/View to convert
// iterIOErr panics (FlexSpace I/O failures) into returned errors.
func recoverIterIOErr(errp *error) {
	if r := recover(); r != nil {
		if ioe, ok := r.(iterIOErr); ok {
			*errp = ioe.err
		} else {
			panic(r) // re-panic anything else
		}
	}
}

// Put writes key -> value. len(value) == 0 is fine, if desired.
// Call Delete instead of Put to delete a key and any associated value.
//
// Values of any size are accepted. Values > vlogInlineThreshold (64 bytes) are
// stored in the VLOG file; smaller values are stored inline in
// the FLEXSPACE.KV.SLOT_BLOCKS file with the keys.
//
// Large values are written exactly once: to the VLOG. The WAL stores only
// the VPtr (16 bytes), not the full value.
//
// Puts are not durably on disk until after the user has also
// completed a db.Sync() call. This allows the user to control
// the rate of fsyncs and trade that against their durability
// requirements.
//
// Put requires AllowReads. Before AllowReads, load data through Batch.Set,
// Batch.SetBytes, and Batch.Delete only.
func (db *FlexDB) Put(key string, value []byte, vtyp uint64) (hlc HLC, err error) {
	db.requireReadsAllowed()
	var ahead valueAhead
	if len(value) > vlogInlineThreshold && !db.sharedWritesOff.Load() {
		if ahead, err = db.putValueAhead(key, value); err != nil {
			return 0, err
		}
	}
	if w, ok, err := db.beginWrite(); err != nil {
		return 0, err
	} else if ok {
		var spilled bool
		hlc, spilled, err = db.sharedPut(w, key, value, vtyp, false, ahead)
		db.endWrite(w, hlc)
		db.maybeKickAutoVacuum()
		if spilled && err == nil {
			err = db.makeWalRoom()
		}
		return hlc, err
	}
	db.lockSnapshotWriter()
	autoVacuumHandoff := false
	defer func() {
		if err == nil {
			autoVacuumHandoff = db.maybeStartAutoVacuumXLocked()
		}
		if !autoVacuumHandoff {
			db.topMutRW.Unlock()
		}
	}()
	return db.writeLockHeldPutWithHook(nil, key, value, vtyp, false)
}

// inlineFlushXLocked flushes the full active memtable into FlexSpace and
// empties it. Caller holds the exclusive lock, and there is no frozen
// memtable.
func (db *FlexDB) inlineFlushXLocked() error {
	const x = true
	if err := db.mt.logFlush(); err != nil {
		return fmt.Errorf("flexdb: Put inline flush memwal: %w", err)
	}
	if db.ff.omitRedoLog {
		if err := db.mt.markInlineReplay(); err != nil {
			return err
		}
	}
	if err := db.flushMemtable(x); err != nil {
		return fmt.Errorf("flexdb: Put inline flush memtable: %w", err)
	}
	if err := db.cache.flushDirtyPages(); err != nil {
		return fmt.Errorf("flexdb: Put inline flush dirty pages: %w", err)
	}
	db.persistCounters()
	db.ff.Sync()

	db.mt.clearData(x)
	db.flushSeq++
	return nil
}

// writeLockHeldPutWithHook writes one key to the active memtable and its
// MEMWAL. Caller holds the exclusive lock. sharedPut (memtable_shared.go)
// is the same write for one of many concurrent writers.
func (db *FlexDB) writeLockHeldPutWithHook(beforeWrite func() error, key string, value []byte, vtyp uint64, doDelete bool) (HLC, error) {
	x := !db.sharedTx
	if doDelete && len(value) > 0 {
		return 0, fmt.Errorf("flexdb API use error: cannot supply a value and also delete it's key, this is a contradiction. Do not set a value on delete of a key: '%v'.", key)
	}
	if err := validateUserKey(key); err != nil {
		return 0, err
	}
	if err := db.prepareSnapshotMutation(); err != nil {
		return 0, err
	}
	if db.snap != nil {
		return db.snapshotPut(key, value, vtyp, doDelete, beforeWrite)
	}
	atomic.AddInt64(&db.LogicalBytesWritten, int64(len(key)+len(value)))

	// Tick the HLC for this write.
	hlcVal := db.hlc.CreateSendOrLocalEvent()

	// String keys are immutable - no defensive copy needed.
	// Nil and empty values are the same zero-length live value.
	if len(value) == 0 {
		value = nil
	} else {
		// make a copy we own.
		value = append([]byte{}, value...)
	}

	// Build the KV for the memtable. Large values go to VLOG.
	kv := KV{Key: key, Value: value, Hlc: hlcVal}
	// // store vtyp type information
	kv.Vptr.Offset = vtyp
	kv.Vptr.Length = uint64(len(value))

	if doDelete {
		kv.Vptr.Length = rawVlenTombstone
	}

	if db.vlog != nil && value != nil && len(value) > vlogInlineThreshold {
		vp, err := db.vlog.appendAndSync(value, hlcVal, db.cfg.OmitMemWalFsync, x)
		if err != nil {
			return 0, fmt.Errorf("flexdb: vlog append: %w", err)
		}
		kv = KV{Key: key, Vptr: vp, Hlc: hlcVal}
		// type info goes into Value field for large values.
		if vtyp != 0 {
			kv.Value = db.mt.vtypBytes(vtyp)
		}
	}

	if err := validateKV128RecordSize(kv); err != nil {
		return 0, err
	}

	// memtableCap is a billion writes. not really much of a real limit,
	// and giving the user a clear error is a better user experience
	// than crashing on them in a random place because we have
	// run out of memory.
	if db.mt.size.Load() >= memtableCap {
		if beforeWrite != nil {
			return 0, fmt.Errorf("flexdb error: write transaction exceeds memtable capacity; split it into smaller transactions. limit is memtableCap=%v", memtableCap)
		}
		// Inline flush when memtable is full.
		if err := db.drainFrozenXLocked(); err != nil {
			return 0, fmt.Errorf("flexdb: Put inline flush: %w", err)
		}
		if err := db.inlineFlushXLocked(); err != nil {
			return 0, err
		}
	}
	if beforeWrite != nil {
		if err := beforeWrite(); err != nil {
			return 0, err
		}
	}
	newState := kvToState(kv)

	// WAL stores VPtr metadata for large values. Since LARGE.VLOG was fsynced
	// above, the VPtr is safe to reference on crash recovery.
	if err := db.mt.logAppend(kv); err != nil {
		return 0, fmt.Errorf("flexdb: append memwal key=%q: %w", key, err)
	}

	old, replaced := db.mt.put(kv, x)
	db.mt.empty.Store(false)
	if !replaced && db.belowMayExist() && db.keyBloomMayExistLocked(key, x) {
		// The old version, if any, is below the active memtable: count optimistically
		// and correct at flush instead of reading its page on every Put
		// (pending_keystate.go).
		db.deferKeyState(kv)
		return hlcVal, nil
	}
	oldState := ksNotExists
	oldKV := old
	oldKVFound := replaced
	if replaced {
		oldState = kvToState(old)
	}
	db.noteAutoVacuumObsoleteKV(oldKV, oldKVFound, kv)
	db.adjustKeyCounters(oldState, newState)
	if oldState == ksNotExists {
		db.rememberNewKeyBloomLocked(key)
	}

	return hlcVal, nil
}

// SearchModifier controls the matching behavior of Find.
type SearchModifier int

const (
	// Exact matches only; like a hash table.
	Exact SearchModifier = 0
	// GTE finds the smallest key greater-than-or-equal to the query.
	GTE SearchModifier = 1
	// LTE finds the largest key less-than-or-equal to the query.
	LTE SearchModifier = 2
	// GT finds the smallest key strictly greater-than the query.
	GT SearchModifier = 3
	// LT finds the largest key strictly less-than the query.
	LT SearchModifier = 4

	// SKIP_VALUES returns KV.Values = nil; we make
	// no effort to retieve values, only keys. This is
	// useful for very fast full-table scans of just the keys,
	// when the user knows they will not inspect values
	// at all. In contrast, LAZY keeps open the option to
	// look at the values, but will pay some time in overhead.
	SKIP_VALUES SearchModifier = 16

	// LAZY_SMALL requests zero-copy return of inline values.
	// The returned KVcloser.Value aliases interval cache memory.
	// The caller MUST call Close() to release the cache pin.
	// If the result came from a memtable (not yet flushed),
	// then we must do a copy; Value is copied as usual
	// to avoid returning stale/non-linearizable data
	// (best-effort zero-copy).
	// LAZY_SMALL can be | or-ed with Exact, GTE, GT, LTE, or LT.
	LAZY_SMALL SearchModifier = 32

	// LAZY_LARGE means we do not fetch LARGE.VLOG values
	// automatically. The User must call FetchLarge() explicitly
	// when they are desired.
	// LAZY_LARGE can be | or-ed with Exact, GTE, GT, LTE, or LT.
	LAZY_LARGE SearchModifier = 64

	// LAZY means do both LAZY_SMALL and LAZY_LARGE
	LAZY SearchModifier = 96
)

// findSeekIter positions it according to smod and key.
// Returns (found, exact). On return, it is either Valid
// (found=true) or invalid (found=false).
func findSeekIter(it *Iter, smod SearchModifier, key string) (found, exact bool) {
	switch smod {
	case GTE:
		it.Seek(key)
	case GT:
		it.Seek(key)
		if it.Valid() && it.Key() == key {
			it.Next()
		}
	case LTE:
		it.seekLE(key, false)
	case LT:
		it.seekLE(key, true)
	case Exact:
		it.Seek(key)
		if it.Valid() && it.Key() != key {
			it.releaseIterState()
			it.valid = false
			return false, false
		}
	}
	if !it.Valid() {
		return false, false
	}
	return true, it.Key() == key
}

// findBuildKV constructs a *KV from the iterator's current position. Returns a
// shallow copy of the internal KV; Key can alias the memtable arena and Value
// can alias cache memory. This is safe only while the caller holds topMutRW.
// API boundaries that return a KV after releasing the lock must clone Key and
// any retained inline Value.
func findBuildKV(it *Iter) *KV {
	if it.pKV == nil {
		return nil
	}
	out := *it.pKV
	return &out
}

// Find allows GTE, GT, LTE, LT, and Exact searches.
//
// GTE: find the smallest key greater-than-or-equal to key.
//
// GT: find the smallest key strictly greater-than key.
//
// LTE: find the largest key less-than-or-equal to key.
//
// LT: find the largest key strictly less-than key.
//
// Exact: find a matching key exactly.
//
// If key is the empty string, then GTE and GT return the first key
// in the tree, while LTE and LT return the last key.
//
// Any of the LAZY* set of flag can be bitwise-OR-ed with the smod
// to request that large/small/all values not be returned unless
// and until we decide we want them with an explicit
// FetchLarge() call. For example: Find(Exact|LAZY, "needle")
//
// The returned *KVcloser contains the found key and its value;
// unless laziness was requested.
//
// The returned bool, 'exact', indicates an exact match to the query key.
//
// If the returned kvc *KVcloser is nil, this means that
// the key was not found, or there was an I/O error. The
// caller should always check the returned error (err) first rule out
// I/O error before concluding the key was not found
// from a nil kvc.
//
// A typical call sequence would be:
//
//	kvc, _, err := dbHaystack.Find(Exact, "needle")
//
//	if err != nil {
//	   return err
//	}
//
//	if kvc != nil {
//	  // found exact match! (we know, because Exact was
//	  // requested; if this was a GTE search we would need
//	  // to check the 'exact' bool return to know if we found
//	  // our "needle", or went past it).
//
//	  // Here all value sizes are automatically pulled in, since
//	  // none of the (LAZY_SMALL, LAZY_LARGE, LAZY) smod were requested
//
//	  // For performance, we do not copy kvc.Value for you.
//	  // So you must copy kvc.Value, if you need it later,
//	  // before doing kvc.Close().
//	  processKeyAndValueAtHlcTimestamp(kvc.Key, kvc.Value, kvc.Hlc)
//
//	  kvc.Close() // unpin from internal caches. Allows zero-copy reads.
//	}
//
// Find looks up the first key matching the SearchModifier and returns
// an owned copy of the KV (safe to retain indefinitely). For scanning
// beyond the found key, use Find inside a View or Update transaction.
//
// Goroutine safe. Acquires the read lock internally.
//
// Warning: if kvc != nil, the user must call Close() on the
// returned kvc *KVcloser when done copying any Value out, or
// else memory and resource leaks will ensue.
//
// The kvc.Close() can be skipped if kvc is nil (key not found).
// However it is always fine to do the Close() even then, as
// kvc.Close() is a no-op if kvc is nil.
func (db *FlexDB) Find(smod SearchModifier, key string) (kvc *KVcloser, exact bool, err error) {
	db.requireReadsAllowed()
	if smod&^(LAZY|SKIP_VALUES) == Exact {
		// A point read, like Get: with no lock if it can.
		if smod&LAZY_SMALL == 0 {
			if kvc, err, done := db.findExactFast(smod, key); done {
				return kvc, kvc != nil, err
			}
		}
		db.stripeReads.Add(1)
		stripe := db.topMutRW.lockRead()
		defer db.topMutRW.unlockRead(stripe)
		defer recoverIterIOErr(&err)
		if db.snapshotFault != nil {
			return nil, false, db.snapshotFault
		}
		return db.findExact(smod, key, stripe)
	}
	// An ordered search is a View's (MVCC.md, section 8.1): it reads at a
	// snapshot with no read stripe, the writers and the flusher running.
	if !db.topMutRW.viewStopsWriters {
		defer recoverIterIOErr(&err)
		tx := db.BeginView()
		defer tx.Close()
		kvc, exact, err = tx.Find(smod, key)
		if kvc != nil {
			kvc.lockHeld = false // the View is closed when kvc is used
		}
		return
	}
	// With the wormhole memtable, which keeps one version of a key, it
	// stops the writers instead.
	const x = false
	S := hlcLatest
	if db.topMutRW.viewStopsWriters {
		w := db.topMutRW.lockStopWriters()
		defer db.topMutRW.unlockStopWriters(w)
	} else {
		stripe := db.topMutRW.lockRead()
		defer db.topMutRW.unlockRead(stripe)
		e := db.mvcc.register(stripe)
		defer db.mvcc.unregister(stripe, e)
		S = db.visibleHLC()
		db.topMutRW.stripes[stripe].vis.Store(int64(S))
	}
	defer recoverIterIOErr(&err)
	if db.snapshotFault != nil {
		return nil, false, db.snapshotFault
	}

	it := &Iter{db: db, S: S}
	lazyLarge := (smod&LAZY_LARGE != 0)
	lazySmall := (smod&LAZY_SMALL != 0)
	skipValues := (smod&SKIP_VALUES != 0)
	if lazyLarge || skipValues {
		it.lazyLarge = true
		smod &^= LAZY_LARGE
	}
	if skipValues {
		it.skipValues = true
		smod &^= SKIP_VALUES
	}
	smod &^= LAZY_SMALL // strip LAZY_SMALL before passing to findSeekIter

	var found bool
	found, exact = findSeekIter(it, smod, key)
	if found {
		zc := findBuildKV(it)
		resultKey := strings.Clone(zc.Key)
		vtyp := zc.Vtyp()
		valueFromCache := it.valueNeedsCopy

		// Release iterator state early - we have what we need.
		it.releaseIterState()

		if skipValues {
			kvc = &KVcloser{KV: KV{Key: resultKey, Hlc: zc.Hlc}, db: db, Vtyp: vtyp}
			return
		}

		// LAZY_SMALL path: try zero-copy via cache pinning.
		// Only works for inline values from FlexSpace (not memtable).
		if lazySmall && valueFromCache && !zc.HasVPtr() && len(zc.Value) > 0 {
			kvc, err = db.findBuildKVZeroCopy(resultKey)
			if err != nil {
				return
			}
			if kvc != nil {
				kvc.Key = resultKey
				kvc.Vtyp = vtyp
				return
			}
			// Fallback: key was in memtable or edge case. Copy below.
		}

		// Standard path: copy inline value, auto-fetch large value.
		owned := KV{Vptr: zc.Vptr, Hlc: zc.Hlc}
		owned.Key = resultKey
		if !zc.HasVPtr() && zc.Value != nil {
			owned.Value = append([]byte{}, zc.Value...)
		}
		kvc = &KVcloser{KV: owned, db: db, Vtyp: vtyp}

		// Auto-fetch large value unless LAZY_LARGE was requested
		if !lazyLarge && kvc.HasVPtr() {
			val, _, _, fetchErr := db.resolveVPtr(kvc.KV, x)
			if fetchErr != nil {
				kvc = nil
				err = fetchErr
			} else {
				kvc.Value = val
			}
		}
		return
	}
	it.releaseIterState()
	return
}

// findExact is Find for an exact match, done with point lookups: the
// memtables by hash, then FlexSpace. An ordered seek of the active memtable
// would need the writers stopped; this does not. Caller holds a read
// stripe.
func (db *FlexDB) findExact(smod SearchModifier, key string, stripe uint32) (kvc *KVcloser, exact bool, err error) {
	const x = false
	lazyLarge := smod&LAZY_LARGE != 0
	lazySmall := smod&LAZY_SMALL != 0
	skipValues := smod&SKIP_VALUES != 0

	// As Get: the newest version, if the stripe's readers have seen it,
	// else the version at a snapshot taken after registering.
	rs := &db.topMutRW.stripes[stripe]
	zc, found := db.memGet(key, x)
	if found && zc.Hlc > HLC(rs.vis.Load()) {
		e := db.mvcc.register(stripe)
		defer db.mvcc.unregister(stripe, e)
		S := db.visibleHLC()
		rs.vis.Store(int64(S))
		zc, found = db.memGetAt(key, S, x)
	}
	fromMem := found
	if !found {
		zc, found, err = db.getPassthroughKV(key, x)
		if err != nil {
			return nil, false, err
		}
	}
	if !found || zc.isTombstone() {
		return nil, false, nil
	}
	resultKey := strings.Clone(key)
	vtyp := zc.Vtyp()
	if skipValues {
		return &KVcloser{KV: KV{Key: resultKey, Hlc: zc.Hlc}, db: db, Vtyp: vtyp}, true, nil
	}

	// LAZY_SMALL path: try zero-copy via cache pinning.
	// Only works for inline values from FlexSpace (not memtable).
	if lazySmall && !fromMem && !zc.HasVPtr() && len(zc.Value) > 0 {
		kvc, err = db.findBuildKVZeroCopy(resultKey)
		if err != nil {
			return nil, false, err
		}
		if kvc != nil {
			kvc.Key = resultKey
			kvc.Vtyp = vtyp
			return kvc, true, nil
		}
	}

	// Standard path: copy inline value, auto-fetch large value.
	owned := KV{Vptr: zc.Vptr, Hlc: zc.Hlc}
	owned.Key = resultKey
	if !zc.HasVPtr() && zc.Value != nil {
		owned.Value = append([]byte{}, zc.Value...)
	}
	kvc = &KVcloser{KV: owned, db: db, Vtyp: vtyp}
	if !lazyLarge && kvc.HasVPtr() {
		val, _, _, fetchErr := db.resolveVPtr(kvc.KV, x)
		if fetchErr != nil {
			return nil, false, fetchErr
		}
		kvc.Value = val
	}
	return kvc, true, nil
}

// KVcloser is the result of a Find or GetKV call.
// The user must call Close() on the KVcloser when done copying any
// value out, or else memory and resource leaks will ensue.
type KVcloser struct {
	KV
	Vtyp      uint64
	partition *intervalCachePartition // nil when no pin needed
	entry     *intervalCacheEntry     // nil when no pin needed
	db        *FlexDB
	lockHeld  bool
	x         bool // true iff lockHeld is a topMutRW write lock.
}

// Close must be called when done with the non-nil *KVcloser
// result of a GetKV or Find call. Otherwise memory and resource
// leaks will ensue.
// Close() is a no-op if called on a nil *KVcloser.
func (s *KVcloser) Close() {
	if s == nil {
		return
	}
	if s.entry != nil {
		s.partition.releaseEntry(s.entry)
		s.partition = nil
		s.entry = nil
	}
	s.Value = nil // prevent use-after-close
}

// Fetch retrieves the large value from the VLOG if this KV has
// a VPtr (kvc.Large() == true). For inline values, Fetch is a
// no-op. After Fetch returns nil error, kvc.Value holds the bytes.
// Fetch is only needed when LAZY_LARGE was used in the Find call.
//
// Much more detail: after Find() returns, kvc.Value is always populated
// for inline (small) values, regardless of whether LAZY_SMALL
// was used. Only SKIP_VALUES will result in kvc.Values always
// being nil (even for non-nil Values in the db; SKIP_VALUES
// means we do not retrieve them). What "lazy" means in each case:
//
// LAZY_LARGE: Value is not fetched from VLOG. kvc.Value == nil,
// kvc.Large() == true. You must call Fetch() to get bytes.
//
// LAZY_SMALL: Value is present in kvc.Value, but it's a zero-copy
// alias into cache memory instead of an owned copy. The "lazy"
// here means "lazy about copying", not "lazy about providing the value".
//
// So after Find() with LAZY_SMALL:
//
// - Inline values: kvc.Value points into cache memory (or a copy if it
// fell back). Ready to use.
// - Large values (no LAZY_LARGE): auto-fetched, kvc.Value populated. Ready to use.
// - Large values (with LAZY_LARGE): kvc.Value == nil, need Fetch().
//
// Requiring Fetch() only applies to the VLOG/large-value case. It doesn't
// need a LAZY_SMALL path because the small value is already there, it
// is just borrowed rather than copied.
//
// The only obligation LAZY_SMALL imposes is that you must call Close()
// to release the cache pin (so the entry can be evicted).
//
// Currently without LAZY_SMALL, Close() is a no-op (the value is an
// owned copy); but we reserve the right to alter this, and so require
// that users properly use Close() if kvc != nil.
func (s *KVcloser) Fetch() error {
	if s == nil {
		return nil
	}
	if !s.HasVPtr() {
		return nil // inline value already present
	}
	var val []byte

	var err error
	if s.lockHeld {
		// The vtyp is s's own (below): only the value is read, with no
		// lookup in the memtables (which a View, holding no read
		// stripe, could race a rotation for).
		val, _, _, err = s.db.resolveVPtr(s.KV, s.x)
	} else {
		// The vtyp is s's own (below): only the value is read.
		val, _, _, err = s.db.fetchLarge(&s.KV, false)
	}
	if err != nil {
		return err
	}
	s.Value = val
	// Vtyp was captured together with the pointer, including for lazy reads.
	return nil
}

// findBuildKVZeroCopy returns a KVcloser whose Value aliases
// interval cache memory (zero-copy). The cache entry is pinned
// via refcnt; the caller must call Close() to release.
// It reads the writer's sparse index and the writer's working copy of the
// interval's rows: the caller holds a read stripe, or keeps the flusher
// out some other way (a WriteTx; every lock). A View that reads with no
// lock calls it through findZeroCopy.
//
// Returns nil if the key is not found in FlexSpace (e.g., it
// was in a memtable, or was a tombstone). Caller should fall
// back to the copy path.
func (db *FlexDB) findBuildKVZeroCopy(key string) (*KVcloser, error) {
	if db.tree == nil || db.tree.leafHead == nil {
		return nil, nil
	}
	var nh memSparseIndexTreeHandler
	db.tree.findAnchorPos(key, &nh)
	anchor := nh.node.anchors[nh.idx]
	if anchor == nil || anchor.psize == 0 {
		return nil, nil
	}
	anchorLoff := uint64(anchor.loff + nh.shift)
	partition := db.cache.getPartition(anchor)
	fce, err := partition.getEntry(anchor, anchorLoff, db)
	if err != nil {
		partition.releaseEntry(fce) // getEntry always bumps refcnt
		return nil, err
	}

	idx, exact := intervalCacheEntryFindKeyGE(fce, key)
	if !exact || idx >= fce.count || fce.kvs[idx].Key != key || fce.kvs[idx].isTombstone() {
		partition.releaseEntry(fce)
		return nil, nil
	}
	// Transfer cache entry ownership to KVcloser (don't release).
	// fce.kvs[idx] is a value copy of the KV struct (64B), but
	// the .Value []byte slice header still points into cache memory.
	kvc := &KVcloser{
		KV:        fce.kvs[idx],
		partition: partition,
		entry:     fce,
		db:        db,
	}
	kvc.Vtyp = kvc.KV.Vtyp()
	return kvc, nil
}

// GetKV is like Get but allows lazy loading of Large values;
// they are not fetched automatically. If the user sees kv.Large() true,
// then db.FetchLarge(kv) will return the large value.
// GetKV is equivalent to db.Find(Exact, key).
func (db *FlexDB) GetKV(key string) (kv *KVcloser, err error) {
	kv, _, err = db.Find(Exact, key)
	return
}

// Get retrieves the value for key. Returns nil, false if not found.
// Get returns nil, true for a live key with zero value bytes.
// Get is value size agnostic. It returns large and small values
// immediately. This is tested at, for example, gc_test.go
// Test_GC1K_write_1k_keys_with_large_values.
func (db *FlexDB) Get(key string) (value []byte, found bool, vtyp uint64, hlc HLC, err error) {
	db.requireReadsAllowed()
	if value, found, vtyp, hlc, err, done := db.getFast(key); done {
		return value, found, vtyp, hlc, err
	}
	db.stripeReads.Add(1)
	stripe := db.topMutRW.lockRead()
	const x = false
	defer db.topMutRW.unlockRead(stripe)
	defer recoverIterIOErr(&err)
	if db.snapshotFault != nil {
		return nil, false, 0, 0, db.snapshotFault
	}
	// The key's newest version, if it is at or below a watermark this
	// stripe's readers have seen, is the answer at any snapshot this Get
	// could take now: so it takes none, and walks no version chain
	// (MVCC.md, section 4.4, the fast path). Not in a memtable, the key
	// is read from the lower layer, all of it below the watermark.
	kv, ok := db.memGetVis(key, stripe)

	// Check the memtables
	if ok {
		if kv.isTombstone() {
			return nil, false, 0, 0, nil // tombstone
		}
		val, vtype, _, err := db.resolveVPtr(kv, x)
		if err != nil {
			return nil, false, 0, 0, err
		}
		if len(val) == 0 {
			return nil, true, vtype, kv.Hlc, nil
		}
		return ownValue(kv, val), true, vtype, kv.Hlc, nil
	}

	// Check FlexSpace via sparse index
	return db.getPassthrough(key, x)
}

// memGetVis is Get's read of the memtables. A key's newest version, if it
// is at or below a watermark this stripe's readers have seen (rs.vis), is
// the answer at any snapshot this Get could take now: so it takes none,
// and walks no version chain (MVCC.md, section 4.4, the fast path).
// Written lately, the key is read at a snapshot S (snap), taken after the
// lookup. The Get registers first: the sub-tables are read with no lock,
// and a version record unlinked while the Get is on it is not reused until
// the Get unregisters (MVCC.md, step 4; Chain.lean). It is a function of
// its own so that Get keeps few enough defers for the compiler to
// open-code them.
func (db *FlexDB) memGetVis(key string, stripe uint32) (KV, bool) {
	e := db.mvcc.register(stripe)
	defer db.mvcc.unregister(stripe, e)
	return db.memGetIn(key, stripe, db.mt, db.frozen)
}

// memGetIn is memGetVis's read of the memtables mt and fz, for a
// registered caller.
func (db *FlexDB) memGetIn(key string, stripe uint32, mt, fz *memtable) (KV, bool) {
	rs := &db.topMutRW.stripes[stripe]
	snap := func() HLC {
		S := db.visibleHLC()
		rs.vis.Store(int64(S))
		if db.testHookGetSnap != nil {
			db.testHookGetSnap()
		}
		return S
	}
	const x = false
	var S HLC
	vis := HLC(rs.vis.Load())
	if !mt.empty.Load() {
		var kv KV
		var ok bool
		// A caller with no read stripe loaded mt before it had a
		// watermark to read at (getFastIn), so mt may since have been
		// rolled back and swapped out, and the watermark raised over the
		// rolled-back versions left in it. Then it holds nothing: the
		// answer is below, where the transaction wrote nothing.
		if kv, ok, S = mt.getVis(key, vis, snap, x); ok && !mt.rolledBack.Load() {
			return kv, true
		}
	}
	if fz == nil {
		return KV{}, false
	}
	if S != 0 {
		// A version newer than the snapshot is all the active memtable
		// has: read the frozen one at the same snapshot.
		return fz.getAt(key, S, x)
	}
	kv, ok, _ := fz.getVis(key, vis, snap, x)
	return kv, ok
}

// memSet is the memtables a Get reads: the active one and the frozen one,
// published together (publishMemSet), as a reader takes them in one step
// (rVer in formal/lean/NewLocking/MVCC.lean).
type memSet struct {
	mt, frozen *memtable
}

// publishMemSet publishes db.mt and db.frozen, after the lower layer: a
// Get that no longer finds the frozen memtable finds its keys in the
// reader index it loads after.
func (db *FlexDB) publishMemSet() {
	db.publishLower()
	db.mset.Store(&memSet{mt: db.mt, frozen: db.frozen})
}

// getFast is Get with no read stripe (MVCC.md, section 8.1): it counts
// itself for the fast gate, registers, reads the memtables it loads, then
// the key's interval if it is cached (lowerHit). done is false if it
// could not answer (the gate is closed, or the interval is not cached);
// Get then takes a stripe.
func (db *FlexDB) getFast(key string) (value []byte, found bool, vtyp uint64, hlc HLC, err error, done bool) {
	// No defers: with as many returns as this has, the compiler could
	// not open-code them. Nothing below panics but on a bug.
	L := &db.topMutRW
	i := procHint() & L.stripeMask
	rs := &L.stripes[i]
	rs.fg.Add(1)
	if L.fastGate.Load() {
		rs.fg.Add(-1)
		return
	}
	e := db.mvcc.register(i)
	value, found, vtyp, hlc, err, done = db.getFastIn(key, i)
	db.mvcc.unregister(i, e)
	rs.fg.Add(-1)
	return
}

// findExactFast is Find(Exact) with no read stripe, as getFast: the
// memtables it loads, then the key's interval if it is cached or located.
// Not LAZY_SMALL, whose result pins a cached interval. done is false if
// it could not answer.
func (db *FlexDB) findExactFast(smod SearchModifier, key string) (kvc *KVcloser, err error, done bool) {
	L := &db.topMutRW
	i := procHint() & L.stripeMask
	rs := &L.stripes[i]
	rs.fg.Add(1)
	if L.fastGate.Load() {
		rs.fg.Add(-1)
		return
	}
	e := db.mvcc.register(i)
	kvc, err, done = db.findExactFastIn(smod, key, i)
	db.mvcc.unregister(i, e)
	rs.fg.Add(-1)
	return
}

func (db *FlexDB) findExactFastIn(smod SearchModifier, key string, i uint32) (kvc *KVcloser, err error, done bool) {
	if db.snapshotFault != nil {
		return nil, db.snapshotFault, true
	}
	ms := db.mset.Load()
	if ms == nil {
		return
	}
	kv, ok := db.memGetIn(key, i, ms.mt, ms.frozen)
	if !ok {
		var handled bool
		if kv, ok, handled = db.lowerHit(key); !handled {
			if kv, ok, handled = db.lowerMiss(key); !handled {
				return
			}
		}
	}
	if !ok || kv.isTombstone() {
		return nil, nil, true
	}
	owned := KV{Key: strings.Clone(key), Vptr: kv.Vptr, Hlc: kv.Hlc}
	vtyp := kv.Vtyp()
	if smod&SKIP_VALUES != 0 {
		return &KVcloser{KV: KV{Key: owned.Key, Hlc: kv.Hlc}, db: db, Vtyp: vtyp}, nil, true
	}
	if !kv.HasVPtr() && kv.Value != nil {
		owned.Value = append([]byte{}, kv.Value...)
	}
	kvc = &KVcloser{KV: owned, db: db, Vtyp: vtyp}
	if smod&LAZY_LARGE == 0 && kvc.HasVPtr() {
		val, _, _, err := db.resolveVPtr(kvc.KV, false)
		if err != nil {
			return nil, err, true
		}
		kvc.Value = val
	}
	return kvc, nil, true
}

// getFastIn is getFast's reads, for a caller counted and registered on
// stripe i.
func (db *FlexDB) getFastIn(key string, i uint32) (value []byte, found bool, vtyp uint64, hlc HLC, err error, done bool) {
	if db.snapshotFault != nil {
		return nil, false, 0, 0, db.snapshotFault, true
	}
	ms := db.mset.Load()
	if ms == nil {
		return
	}
	kv, ok := db.memGetIn(key, i, ms.mt, ms.frozen)
	if !ok {
		var handled bool
		if kv, ok, handled = db.lowerHit(key); !handled {
			if kv, ok, handled = db.lowerMiss(key); !handled {
				return
			}
		}
		if !ok {
			return nil, false, 0, 0, nil, true
		}
	}
	if kv.isTombstone() {
		return nil, false, 0, 0, nil, true
	}
	val, vt, _, err := db.resolveVPtr(kv, false)
	if err != nil {
		return nil, false, 0, 0, err, true
	}
	if len(val) == 0 {
		return nil, true, vt, kv.Hlc, nil, true
	}
	return ownValue(kv, val), true, vt, kv.Hlc, nil, true
}

// getAtSnapshot is Get for a reader that holds a snapshot S and the
// memtables v it loaded after taking S (a View): v at S, then the lower
// layer as it is now (lookup_newest).
func (db *FlexDB) getAtSnapshot(v memView, key string, S HLC) (val []byte, found bool, vtyp uint64, hlc HLC, err error) {
	const x = false
	// No read stripe, as getFast: the View is registered, so its
	// memtables are not reused under it and the flusher installs no
	// version above S while it is open (G2). Only an interval neither
	// cached nor located is read under a stripe.
	kv, ok := v.getAt(key, S, x)
	if !ok {
		var handled bool
		if kv, ok, handled = db.lowerHit(key); !handled {
			if kv, ok, handled = db.lowerMiss(key); !handled {
				db.stripeReads.Add(1)
				stripe := db.topMutRW.lockRead()
				defer db.topMutRW.unlockRead(stripe)
				return db.getPassthrough(key, x)
			}
		}
		if !ok {
			return nil, false, 0, 0, nil
		}
	}
	if kv.isTombstone() {
		return nil, false, 0, 0, nil
	}
	val, vtyp, _, err = db.resolveVPtr(kv, x)
	if err != nil {
		return
	}
	if len(val) == 0 {
		return nil, true, vtyp, kv.Hlc, nil
	}
	return ownValue(kv, val), true, vtyp, kv.Hlc, nil
}

// someLockHeldGet retrieves the value for key without acquiring topMutRW.
// Caller must already hold topMutRW.Lock() or topMutRW.RLock().
func (db *FlexDB) someLockHeldGet(key string, x bool) (val []byte, found bool, vtyp uint64, hlc HLC, err error) {
	// Check the memtables
	if kv, ok := db.memGet(key, x); ok {
		if kv.isTombstone() {
			return nil, false, 0, 0, nil
		}
		val, vtyp, _, err = db.resolveVPtr(kv, x)
		if err != nil {
			return
		}
		if len(val) == 0 {
			val = nil
			found = true
			hlc = kv.Hlc
			return
		}
		return ownValue(kv, val), true, vtyp, kv.Hlc, nil
	}

	// Check FlexSpace via sparse index
	return db.getPassthrough(key, x)
}

// Delete removes key from the store. Delete requires AllowReads.
func (db *FlexDB) Delete(key string) error {
	db.requireReadsAllowed()
	if w, ok, err := db.beginWrite(); err != nil {
		return err
	} else if ok {
		var spilled bool
		var h HLC
		h, spilled, err = db.sharedPut(w, key, nil, 0, true, valueAhead{})
		db.endWrite(w, h)
		db.maybeKickAutoVacuum()
		if spilled && err == nil {
			err = db.makeWalRoom()
		}
		return err
	}
	db.lockSnapshotWriter()
	_, err := db.writeLockHeldPutWithHook(nil, key, nil, 0, true)
	autoVacuumHandoff := false
	if err == nil {
		autoVacuumHandoff = db.maybeStartAutoVacuumXLocked()
	}
	if !autoVacuumHandoff {
		db.topMutRW.Unlock()
	}
	return err
}

// DeleteRange deletes all keys in the range [begKey, endKey] with
// configurable inclusivity on each bound. An empty begKey means the lower
// bound is open (start at the first key), and an empty endKey means the upper
// bound is open (continue through the last key). Inclusivity is ignored for an
// open bound.
//
// Returns:
//   - n: number of tombstones written (0 when allGone is true)
//   - allGone: true if the entire database was wiped and re-initialized.
//     When true, ALL previously held iterators, cursors, and pointers
//     into the database are invalid and must be re-acquired.
//   - err: non-nil on failure
//
// When includeLarge is false, keys whose values are stored in the VLOG
// (large values, > 64 bytes) are skipped and survive the deletion.
//
// The begInclusive and endInclusive parameters control whether the
// bounds are inclusive or exclusive:
//
//	DeleteRange(true,  a, z, true,  true)   // [a, z] - both inclusive, include large values
//	DeleteRange(true,  a, z, true,  false)  // [a, z) - half-open, include large values
//	DeleteRange(false, a, z, true,  true)   // [a, z] - both inclusive, skip large values
//	DeleteRange(true, "", "", false, false) // all keys, include large values
//
// Goroutine safe. Concurrent reads and writes are serialized via the
// database write lock. However, when allGone is returned true, all
// previously held iterators, cursors, and references are invalidated.
//
// DeleteRange requires AllowReads.
func (db *FlexDB) DeleteRange(includeLarge bool, begKey, endKey string, begInclusive, endInclusive bool) (n int64, allGone bool, err error) {
	db.requireReadsAllowed()
	db.lockSnapshotWriter()
	db.mustDrainFrozenXLocked()
	autoVacuumHandoff := false
	defer func() {
		if err == nil {
			autoVacuumHandoff = db.maybeStartAutoVacuumXLocked()
		}
		if !autoVacuumHandoff {
			db.topMutRW.Unlock()
		}
	}()
	n, allGone, err = db.writeLockHeldDeleteRange(includeLarge, begKey, endKey, begInclusive, endInclusive)
	return n, allGone, err
}

// writeLockHeldDeleteRange is the lock-held body of DeleteRange.
// Caller must hold topMutRW.Lock().
func (db *FlexDB) writeLockHeldDeleteRange(includeLarge bool, begKey, endKey string, begInclusive, endInclusive bool) (n int64, allGone bool, err error) {
	return db.writeLockHeldDeleteRangeWithHook(nil, includeLarge, begKey, endKey, begInclusive, endInclusive)
}

func (db *FlexDB) writeLockHeldDeleteRangeWithHook(beforeWrite func() error, includeLarge bool, begKey, endKey string, begInclusive, endInclusive bool) (n int64, allGone bool, err error) {
	if begKey != "" && endKey != "" && begKey > endKey {
		return 0, false, fmt.Errorf("yogadb: DeleteRange: begKey > endKey")
	}
	// Equal concrete keys with either side exclusive means empty range.
	if begKey != "" && begKey == endKey && (!begInclusive || !endInclusive) {
		return 0, false, nil
	}
	if err := db.prepareSnapshotMutation(); err != nil {
		return 0, false, err
	}
	if db.snap != nil {
		return db.snapshotDeleteRange(beforeWrite, includeLarge, begKey, endKey, begInclusive, endInclusive)
	}

	// Fast path: if the range covers every key in the DB and we're
	// including large values, reinitialize instead of iterating.
	// When !includeLarge, large-value keys survive so we can't wipe.
	if includeLarge && !db.sharedTx && db.writeLockHeldCoversAllKeys(begKey, endKey, begInclusive, endInclusive) {
		// Keep full-range DeleteRange fast even inside WriteTx. Like
		// Clear(true), this is not rollbackable; WriteTx.Rollback can only
		// discard later memtable writes in the same WriteTx.
		err := db.writeLockHeldDeleteAll() // only place called
		return 0, true, err
	}

	// Phase 1: Tombstone all non-tombstone keys in range in the memtables.
	n, err = db.tombstoneMemRange(beforeWrite, includeLarge, begKey, endKey, begInclusive, endInclusive)
	if err != nil {
		return n, false, err
	}

	// Phase 2: Walk FlexSpace sparse index directly, decode intervals
	// without cache, and tombstone every non-tombstone key in range
	// that no memtable holds.
	n2, err := db.deleteRangeFlexSpace(beforeWrite, begKey, endKey, begInclusive, endInclusive, includeLarge)
	n += n2
	return n, false, err
}

// tombstoneMemRange writes a tombstone for every key in the range whose
// newest version in the memtables is live (and inline, unless
// includeLarge), and returns how many it wrote. Empty bounds are open.
//
// The memtables are the active one and, below it, the frozen one: a
// transaction that runs with readers going on begins over a frozen
// memtable that is not installed, if viewGate was held then (by a View;
// or by a maintenance operation or the flusher inside dbLocks.Lock,
// waiting for the flushMu the transaction has: beginSharedTx). A key that
// the active memtable holds is decided by its version there, any other by
// the frozen memtable's; FlexSpace decides only the keys that neither
// holds (memtableShadowsKeyLocked). The exclusive paths have drained the
// frozen memtable (lockMaint), and find none.
//
// Caller holds the exclusive lock, or is such a transaction.
func (db *FlexDB) tombstoneMemRange(beforeWrite func() error, includeLarge bool, begKey, endKey string, begInclusive, endInclusive bool) (n int64, err error) {
	x := !db.sharedTx
	// The keys are collected first: a put changes the active memtable.
	live := func(m *memtable, decidedAbove func(key string) bool) (keys []string) {
		m.ascend(begKey, x, func(item KV) bool {
			if !deleteRangeInBounds(item.Key, begKey, endKey, begInclusive, endInclusive) {
				// Past endKey: stop. Before an exclusive begKey: go on.
				return !deleteRangePastEnd(item.Key, endKey, endInclusive)
			}
			if item.isTombstone() || (!includeLarge && item.HasVPtr()) {
				return true
			}
			if decidedAbove != nil && decidedAbove(item.Key) {
				return true
			}
			keys = append(keys, strings.Clone(item.Key))
			return true
		})
		return keys
	}
	put := func(keys []string) error {
		for _, key := range keys {
			if _, err := db.writeLockHeldPutWithHook(beforeWrite, key, nil, 0, true); err != nil {
				return err
			}
			n++
		}
		return nil
	}
	if !db.mt.empty.Load() {
		if err = put(live(db.mt, nil)); err != nil {
			return n, err
		}
	}
	if fz := db.frozen; fz != nil {
		// After the active memtable's keys: those it now holds a
		// tombstone for are among the keys it decides.
		inActive := func(key string) bool {
			if db.mt.empty.Load() {
				return false
			}
			_, ok := db.mt.get(key, x)
			return ok
		}
		err = put(live(fz, inActive))
	}
	return n, err
}

// Clear deletes all keys in the database.
//
// When includeLarge is true, the entire database is wiped and
// re-initialized (fast path). When false, only keys with inline
// (small) values are deleted; keys with large values stored in the
// VLOG survive.
//
// Returns allGone=true when the database was re-initialized. In that
// case, ALL previously held iterators, cursors, and pointers into the
// database are invalid and must be re-acquired.
//
// Goroutine safe. Acquires the database write lock for the
// duration of the call, serializing against all other operations.
//
// Clear requires AllowReads.
func (db *FlexDB) Clear(includeLarge bool) (allGone bool, err error) {
	db.requireReadsAllowed()
	db.lockSnapshotWriter()
	db.mustDrainFrozenXLocked()
	autoVacuumHandoff := false
	defer func() {
		if err == nil {
			autoVacuumHandoff = db.maybeStartAutoVacuumXLocked()
		}
		if !autoVacuumHandoff {
			db.topMutRW.Unlock()
		}
	}()
	allGone, err = db.writeLockHeldClear(includeLarge)
	return allGone, err
}

// writeLockHeldClear is the lock-held body of Clear.
// Caller must hold topMutRW.Lock().
func (db *FlexDB) writeLockHeldClear(includeLarge bool) (allGone bool, err error) {
	return db.writeLockHeldClearWithHook(nil, includeLarge)
}

func (db *FlexDB) writeLockHeldClearWithHook(beforeWrite func() error, includeLarge bool) (allGone bool, err error) {
	if err := db.prepareSnapshotMutation(); err != nil {
		return false, err
	}
	if db.snap != nil {
		if includeLarge {
			return true, db.snapshotClearAll()
		}
		_, _, err := db.snapshotDeleteRange(beforeWrite, false, "", "", true, true)
		return false, err
	}
	if includeLarge && db.sharedTx {
		// With readers going on: a tombstone a key.
		_, _, err := db.writeLockHeldDeleteRangeWithHook(beforeWrite, true, "", "", true, true)
		return false, err
	}
	if includeLarge {
		// Keep Clear(true) fast even inside WriteTx. This rewrites database
		// files immediately, so WriteTx.Rollback cannot restore the cleared
		// data; it can only discard later memtable writes in the same WriteTx.
		err := db.writeLockHeldDeleteAll()
		return true, err
	}
	// !includeLarge: must iterate and tombstone only small-value keys.

	// Phase 1: Tombstone small-value keys in the memtables.
	if _, err := db.tombstoneMemRange(beforeWrite, false, "", "", true, true); err != nil {
		return false, err
	}

	// Phase 2: Walk FlexSpace and tombstone the small-value keys that
	// no memtable holds.
	_, err = db.deleteRangeFlexSpaceClearSmall(beforeWrite)
	return false, err
}

// writeLockHeldCoversAllKeys returns true if the given range covers every
// key in the database (memtable + FlexSpace). When true, the caller can
// use the fast "delete all" path instead of iterating.
//
// The check is conservative: it finds the actual min and max keys across
// all sources and verifies they fall within the range. If the DB is empty,
// returns true (nothing to delete, reinit is a no-op).
//
// Caller must hold topMutRW.Lock().
func (db *FlexDB) writeLockHeldCoversAllKeys(begKey, endKey string, begInclusive, endInclusive bool) bool {
	inBounds := func(key string) bool {
		return deleteRangeInBounds(key, begKey, endKey, begInclusive, endInclusive)
	}
	const x = true

	// Check memtable min/max keys.
	if !db.mt.empty.Load() {
		// Min key (first in ascending order).
		var minKV KV
		var minFound bool
		db.mt.scan(x, func(item KV) bool {
			minKV = item
			minFound = true
			return false
		})
		if minFound && !inBounds(minKV.Key) {
			return false
		}
		// Max key (first in descending order).
		var maxKV KV
		var maxFound bool
		db.mt.reverse(x, func(item KV) bool {
			maxKV = item
			maxFound = true
			return false
		})
		if maxFound && !inBounds(maxKV.Key) {
			return false
		}
	}

	// Check FlexSpace. We need the actual last key, not just the last
	// anchor key (anchors store the first key of each interval).
	t := db.tree
	if t == nil || t.root == nil || t.leafHead == nil {
		return true // empty FlexSpace
	}

	// Anchor keys are interval lower bounds, and the empty-key sentinel can
	// own the first real interval. Decode non-empty intervals so we check
	// the actual minimum and maximum KV keys.
	var flexMin, flexMax string
	flexFound := false
	for node := t.leafHead; node != nil; node = node.next {
		nh := memSparseIndexTreeHandler{node: node}
		memSparseIndexTreeHandlerInfoUpdate(&nh)
		for i := 0; i < node.count; i++ {
			a := node.anchors[i]
			if a == nil || a.psize == 0 {
				continue
			}
			kvs, err := db.decodeIntervalDirect(a, uint64(a.loff+nh.shift))
			if err != nil {
				return false
			}
			if len(kvs) == 0 {
				continue
			}
			if !flexFound {
				flexMin = kvs[0].Key
				flexFound = true
			}
			flexMax = kvs[len(kvs)-1].Key
		}
	}
	if flexFound && (!inBounds(flexMin) || !inBounds(flexMax)) {
		return false
	}

	return true
}

// writeLockHeldDeleteAll reinitializes the database,
// discarding all data. This is the fast path for DeleteRange
// when the range covers all keys. We close the FlexSpace,
// truncate all data files, and finaly reopen the FlexSpace.
//
// Caller must hold topMutRW.Lock().
func (db *FlexDB) writeLockHeldDeleteAll() error {

	// (1). leave any flush worker that is blocked on topMutRW
	// alone; it can resume when we are done, and that
	// will be just fine.

	// 2. Clear memtable.
	db.mt.reset()

	// 3. Destroy interval cache.
	db.cache.destroyAll()

	// 4. Close FlexSpace (closes KV.SLOT_BLOCKS, REDO.LOG, CoW files).
	db.ff.Close()

	// 5. Remove FlexSpace data files and reopen fresh.
	fs := db.vfs
	path := db.Path
	filesToRemove := []string{
		"FLEXSPACE.KV.SLOT_BLOCKS",
		"FLEXSPACE.KV.SLOT_BLOCKS.vacuum",
		"FLEXSPACE.KV.SLOT_BLOCKS.vacuum.ready",
		"FLEXSPACE.REDO.LOG",
		"FLEXTREE.PAGES",
		"FLEXTREE.COMMIT",
	}
	for _, name := range filesToRemove {
		if err := fs.Remove(filepath.Join(path, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("yogadb: DeleteAll: remove %s: %w", name, err)
		}
	}

	// Truncate VLOG if present.
	if db.vlog != nil {
		db.vlog.sync()
		db.vlog.close()
		if err := fs.Remove(filepath.Join(path, "LARGE.VLOG")); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("yogadb: DeleteAll: remove LARGE.VLOG: %w", err)
		}
		vl, err := openValueLog(filepath.Join(path, "LARGE.VLOG"), fs)
		if err != nil {
			return fmt.Errorf("yogadb: DeleteAll: reopen VLOG: %w", err)
		}
		if db.vlog != nil {
			vl.minCompress, vl.codec, vl.level = db.vlog.minCompress, db.vlog.codec, db.vlog.level
		}
		db.vlog = vl
	}

	ff, err := OpenFlexSpaceCoW(path, db.cfg.OmitFlexSpaceOpsRedoLog, fs)
	if err != nil {
		return fmt.Errorf("yogadb: DeleteAll: reopen FlexSpace: %w", err)
	}
	db.ff = ff
	db.installVLOGOrderingHooks()

	// 6. Reinitialize sparse index tree and cache.
	db.tree = memSparseIndexTreeCreate()
	db.cache = newCache(nil, db.cfg.CacheMB)
	db.cache.db = db
	for i := range db.cache.partitions {
		db.cache.partitions[i].db = db
	}

	// 7. Reset counters.
	db.totalLogicalBase = 0
	db.totalPhysicalBase = 0
	atomic.StoreInt64(&db.LogicalBytesWritten, 0)
	atomic.StoreInt64(&db.MemWALBytesWritten, 0)
	atomic.StoreInt64(&db.autoVacuumDeletedBytes, 0)
	atomic.StoreInt64(&db.autoVacuumVLOGDeletedBytes, 0)
	db.autoVacuumNextCheck.Store(0)
	db.autoVacuumNextDeferred.Store(db.autoVacuumDeferred.Load() + autoVacuumDeferredStep)
	db.mt.resetPendingKeyStatesLocked()
	db.liveKeys.Store(0)
	db.liveBigKeys.Store(0)
	db.liveSmallKeys.Store(0)
	db.persistCounters()
	db.ff.SyncCheckpoint()

	// 8. Truncate WAL file.
	ts := uint64(time.Now().UnixNano())
	if err := db.mt.logTruncateSyncWithVersion(ts, db.ff.tree.PersistentVersion); err != nil {
		return fmt.Errorf("yogadb: DeleteAll: truncate memwal: %w", err)
	}
	if err := syncDir(fs, path); err != nil {
		return fmt.Errorf("yogadb: DeleteAll: sync dir: %w", err)
	}
	db.dirSyncNeeded = false

	// 9. (no longer need to: Restart flush worker; we never killed it).

	return nil
}

// deleteRangeInBounds returns true if key is within the range defined by
// [begKey, endKey] with the given inclusivity flags. Empty bounds are open.
func deleteRangeInBounds(key, begKey, endKey string, begInclusive, endInclusive bool) bool {
	if begKey != "" {
		if begInclusive {
			if key < begKey {
				return false
			}
		} else if key <= begKey {
			return false
		}
	}
	if endKey != "" {
		if endInclusive {
			if key > endKey {
				return false
			}
		} else if key >= endKey {
			return false
		}
	}
	return true
}

// deleteRangePastEnd returns true if key is beyond the end bound.
func deleteRangePastEnd(key, endKey string, endInclusive bool) bool {
	if endKey == "" {
		return false
	}
	if endInclusive {
		return key > endKey
	}
	return key >= endKey
}

// deleteRangeFlexSpace walks the sparse index tree's leaf linked list,
// decodes each interval directly from FlexSpace (bypassing the interval
// cache to avoid pollution), and writes tombstones for all non-tombstone
// keys within the specified bounds.
//
// On memtable flush (detected by flushSeq change), re-seeks from the last
// processed key in the rebuilt sparse index tree.
//
// Caller must hold topMutRW.Lock().
func (db *FlexDB) deleteRangeFlexSpace(beforeWrite func() error, begKey, endKey string, begInclusive, endInclusive, includeLarge bool) (int64, error) {
	x := !db.sharedTx
	var n int64
	target := begKey
	// On first seek, whether we include target depends on begInclusive.
	// After a flush re-seek, we always use strict=true (skip the last processed key).
	seekStrict := begKey != "" && !begInclusive

	for {
		t := db.tree
		if t == nil || t.root == nil {
			return n, nil
		}

		var nh memSparseIndexTreeHandler
		t.findAnchorPos(target, &nh)
		node := nh.node
		anchorIdx := nh.idx
		shift := nh.shift

		if node == nil || node.count == 0 {
			return n, nil
		}

		flushed := false
		for !flushed {
			if anchorIdx >= node.count {
				next := node.next
				if next == nil {
					return n, nil
				}
				node = next
				anchorIdx = 0
				nh2 := memSparseIndexTreeHandler{node: node}
				memSparseIndexTreeHandlerInfoUpdate(&nh2)
				shift = nh2.shift
			}

			anchor := node.anchors[anchorIdx]
			if anchor == nil || anchor.psize == 0 {
				anchorIdx++
				continue
			}

			// Early exit: if anchor's first key is past end bound, we're done.
			if anchor.key != "" && deleteRangePastEnd(anchor.key, endKey, endInclusive) {
				return n, nil
			}

			// Decode interval directly from FlexSpace (no cache).
			kvs, err := db.decodeIntervalDirect(anchor, uint64(anchor.loff+shift))
			if err != nil {
				return n, fmt.Errorf("deleteRangeFlexSpace: decode interval key=%q loff=%d psize=%d: %w",
					anchor.key, uint64(anchor.loff+shift), anchor.psize, err)
			}

			// Process each KV in this interval.
			for _, kv := range kvs {
				// Skip keys before our current seek position.
				if seekStrict {
					if kv.Key <= target {
						continue
					}
				} else {
					if kv.Key < target {
						continue
					}
				}
				// Check end bound.
				if deleteRangePastEnd(kv.Key, endKey, endInclusive) {
					return n, nil
				}
				if kv.isTombstone() {
					continue
				}
				if db.memtableShadowsKeyLocked(kv.Key, x) {
					continue
				}
				if !includeLarge && kv.HasVPtr() {
					continue // skip large-value keys
				}

				// Write tombstone. Track flushSeq to detect inline flush.
				prevSeq := db.flushSeq
				if _, err := db.writeLockHeldPutWithHook(beforeWrite, kv.Key, nil, 0, true); err != nil {
					return n, err
				}
				n++

				if db.flushSeq != prevSeq {
					// Memtable flushed - sparse index tree was rebuilt.
					// Re-seek strictly past this key in the new tree.
					target = kv.Key
					seekStrict = true
					flushed = true
					break
				}
			}

			if !flushed {
				anchorIdx++
			}
		}
		// Loop back to re-seek in the new tree after flush.
	}
}

// deleteRangeFlexSpaceClearSmall walks all FlexSpace intervals and
// tombstones every non-tombstone, non-large-value key. Used by
// Clear(includeLarge=false). No bounds checking needed since we
// cover the entire keyspace.
//
// Caller must hold topMutRW.Lock().
func (db *FlexDB) deleteRangeFlexSpaceClearSmall(beforeWrite func() error) (int64, error) {
	x := !db.sharedTx
	var n int64
	var target string
	seekStrict := false
	firstIteration := true

	for {
		t := db.tree
		if t == nil || t.root == nil || t.leafHead == nil {
			return n, nil
		}

		// Start from leafHead (first leaf) or re-seek after flush.
		var node *memSparseIndexTreeNode
		var anchorIdx int
		var shift int64

		if firstIteration && !seekStrict {
			firstIteration = false
			// First iteration: start from the beginning.
			node = t.leafHead
			anchorIdx = 0
			nh := memSparseIndexTreeHandler{node: node}
			memSparseIndexTreeHandlerInfoUpdate(&nh)
			shift = nh.shift
		} else {
			// Re-seek after flush.
			var nh memSparseIndexTreeHandler
			t.findAnchorPos(target, &nh)
			node = nh.node
			anchorIdx = nh.idx
			shift = nh.shift
		}

		if node == nil || node.count == 0 {
			return n, nil
		}

		flushed := false
		for !flushed {
			if anchorIdx >= node.count {
				next := node.next
				if next == nil {
					return n, nil
				}
				node = next
				anchorIdx = 0
				nh2 := memSparseIndexTreeHandler{node: node}
				memSparseIndexTreeHandlerInfoUpdate(&nh2)
				shift = nh2.shift
			}

			anchor := node.anchors[anchorIdx]
			if anchor == nil || anchor.psize == 0 {
				anchorIdx++
				continue
			}

			kvs, err := db.decodeIntervalDirect(anchor, uint64(anchor.loff+shift))
			if err != nil {
				return n, fmt.Errorf("deleteRangeFlexSpaceClearSmall: decode interval key=%q loff=%d psize=%d: %w",
					anchor.key, uint64(anchor.loff+shift), anchor.psize, err)
			}

			for _, kv := range kvs {
				if seekStrict {
					if kv.Key <= target {
						continue
					}
				} else if target != "" {
					if kv.Key < target {
						continue
					}
				}
				if kv.isTombstone() || kv.HasVPtr() {
					continue // skip tombstones and large-value keys
				}
				if db.memtableShadowsKeyLocked(kv.Key, x) {
					continue
				}

				prevSeq := db.flushSeq
				if _, err := db.writeLockHeldPutWithHook(beforeWrite, kv.Key, nil, 0, true); err != nil {
					return n, err
				}
				n++

				if db.flushSeq != prevSeq {
					target = kv.Key
					seekStrict = true
					flushed = true
					break
				}
			}

			if !flushed {
				anchorIdx++
			}
		}
	}
}

// memtableShadowsKeyLocked reports whether a memtable holds a version of
// key, a tombstone included: the active one, or the frozen one that a
// transaction running with readers going on may have below it
// (tombstoneMemRange). The key's version in FlexSpace is then not its
// newest, and decides nothing.
func (db *FlexDB) memtableShadowsKeyLocked(key string, x bool) bool {
	_, ok := db.memGet(key, x)
	return ok
}

// decodeIntervalDirect reads and decodes an interval from FlexSpace
// without using the interval cache. Returns the decoded KV slice.
func (db *FlexDB) decodeIntervalDirect(anchor *dbAnchor, anchorLoff uint64) ([]KV, error) {
	if anchor.psize == 0 {
		return nil, nil
	}
	buf := make([]byte, anchor.psize)
	n, _, err := db.ff.ReadFragmentation(buf, anchorLoff, uint64(anchor.psize))
	if err != nil || n != int(anchor.psize) {
		return nil, fmt.Errorf("decodeIntervalDirect: read error: %w", err)
	}

	var kvs []KV
	src := buf
	if slottedPageIsSlotted(src) {
		decoded, consumed, err := slottedPageDecode(src)
		if err != nil {
			return nil, fmt.Errorf("decodeIntervalDirect: slotted page decode loff=%d psize=%d: %w",
				anchorLoff, anchor.psize, err)
		}
		kvs = append(kvs, decoded...)
		src = src[consumed:]
	}
	// All KV.SLOT_BLOCKS data should be slotted page format.
	if len(src) > 0 {
		return nil, fmt.Errorf("decodeIntervalDirect: unexpected non-slotted data at loff=%d, %d trailing bytes, first 16 bytes: %x",
			anchorLoff, len(src), src[:min(len(src), 16)])
	}

	if anchor.unsorted > 0 && len(kvs) > 1 {
		sort.SliceStable(kvs, func(i, j int) bool {
			return kvLess(kvs[i], kvs[j])
		})
		kvs = deleteRangeDedup(kvs)
	}
	return kvs, nil
}

// deleteRangeDedup deduplicates a sorted KV slice, keeping the highest-HLC
// entry for each key. Simpler than intervalCacheDedup since we don't need
// fingerprints or size tracking.
func deleteRangeDedup(kvs []KV) []KV {
	out := kvs[:0]
	i := 0
	for i < len(kvs) {
		best := i
		j := i + 1
		for j < len(kvs) && kvs[i].Key == kvs[j].Key {
			if kvs[j].Hlc > kvs[best].Hlc {
				best = j
			}
			j++
		}
		out = append(out, kvs[best])
		i = j
	}
	return out
}

// Merge performs an atomic read-modify-write on key. fn is always
// called: when the key exists, oldVal is its current value and
// exists=true; when the key is absent or deleted, oldVal=nil and
// exists=false (allowing conditional creation). Return write=false
// to skip the write, or doDelete=true to delete the key.
//
// This mirrors C's flexdb_merge: it looks up the old value across all
// layers (active memtable, inactive memtable, FlexSpace), applies the
// user function, and writes the result atomically.
//
// Q: When should the callback return doWrite=false, doDelete=false?
// A: This means "do nothing." The main scenarios:
//
//  1. Conditional creation: The callback inspects exists and decides
//     not to create the key. E.g., "only increment if the key
//     already exists" - if exists=false, return a bare return (all zeros = no-op).
//
//  2. Conditional update: The callback inspects the old value and
//     decides no change is needed. E.g., "set to X only if current
//     value isn't already X."
//
//  3. Read-only peek: The callback just wants to see the current
//     value (though Get is simpler for that).
//
// Merge requires AllowReads.
func (db *FlexDB) Merge(key string, fn func(oldVal []byte, exists bool, oldVtyp uint64) (newVal []byte, write bool, doDelete bool, newVtyp uint64)) (err error) {
	db.requireReadsAllowed()
	if w, ok, err := db.beginWrite(); err != nil {
		return err
	} else if ok {
		h, spilled, err := db.sharedMerge(w, key, fn)
		db.endWrite(w, h)
		db.maybeKickAutoVacuum()
		if spilled && err == nil {
			err = db.makeWalRoom()
		}
		return err
	}
	db.lockSnapshotWriter()
	autoVacuumHandoff := false
	defer func() {
		if err == nil {
			autoVacuumHandoff = db.maybeStartAutoVacuumXLocked()
		}
		if !autoVacuumHandoff {
			db.topMutRW.Unlock()
		}
	}()
	return db.writeLockHeldMerge(key, fn)
}

// writeLockHeldMerge is the lock-held body of Merge.
// Caller must hold topMutRW.Lock().
func (db *FlexDB) writeLockHeldMerge(key string, fn func(oldVal []byte, exists bool, oldVtyp uint64) (newVal []byte, write bool, doDelete bool, newVtyp uint64)) error {
	return db.writeLockHeldMergeWithHook(nil, key, fn)
}

func (db *FlexDB) writeLockHeldMergeWithHook(beforeWrite func() error, key string, fn func(oldVal []byte, exists bool, oldVtyp uint64) (newVal []byte, write bool, doDelete bool, newVtyp uint64)) error {
	x := !db.sharedTx
	if db.snapshotFault != nil {
		return db.snapshotFault
	}
	if err := validateUserKey(key); err != nil {
		return err
	}

	// Phase 1: check memtable.
	var oldVal []byte
	var exists bool
	var oldVtyp uint64
	var shadowedByMemtable bool

	if kv, ok := db.memGet(key, x); ok {
		shadowedByMemtable = true
		if !kv.isTombstone() {
			oldVtyp = kv.Vptr.Offset
			val, vtyp, _, err := db.resolveVPtr(kv, x)
			if err != nil {
				return err
			}
			oldVal = val
			exists = true
			oldVtyp = vtyp
		}
	}

	if !exists && !shadowedByMemtable {
		// Phase 2: check FlexSpace (getPassthrough already resolves VPtrs).
		val, found, vtyp, _, err := db.getPassthrough(key, x)
		if err != nil {
			return fmt.Errorf("flexdb: merge getPassthrough: %w", err)
		}
		if found {
			oldVal = val
			exists = true
			oldVtyp = vtyp
		}
	}

	// Apply user merge function.
	newVal, write, doDelete, newVtyp := fn(oldVal, exists, oldVtyp)
	if write && doDelete {
		return fmt.Errorf("flexdb: Merge callback returned both doWrite=true and doDelete=true; these are mutually exclusive")
	}
	if !write && !doDelete {
		return nil
	}

	if doDelete {
		_, err := db.writeLockHeldPutWithHook(beforeWrite, key, nil, 0, true)
		return err
	}

	_, err := db.writeLockHeldPutWithHook(beforeWrite, key, newVal, newVtyp, false)
	return err
}

// ====================== Passthrough operations ======================
// These operate directly on FlexSpace + sparse index.
// Caller must hold db.topMutRW. but is RLock sufficient? should be since we change nothing.

func (db *FlexDB) getPassthrough(key string, x bool) (val []byte, found bool, vtyp uint64, hlc HLC, err0 error) {
	// The key's interval in the cache: read its view, with no lock.
	// The caller excludes the lower layer's writer, who may be this
	// caller and have changed it since its last publish.
	if !db.lowerPublished() {
	} else if kv, ok, handled := db.lowerHit(key); handled {
		if !ok || kv.isTombstone() {
			return nil, false, 0, 0, nil
		}
		val, vtyp, _, err0 = db.resolveVPtr(kv, x)
		if err0 != nil {
			return nil, false, 0, 0, err0
		}
		if len(val) == 0 {
			return nil, true, vtyp, kv.Hlc, nil
		}
		return ownValue(kv, val), true, vtyp, kv.Hlc, nil
	}
	var nh memSparseIndexTreeHandler
	db.tree.findAnchorPos(key, &nh)
	anchor := nh.node.anchors[nh.idx]
	anchorLoff := uint64(anchor.loff + nh.shift)
	if kv, ok, handled, err := db.getInPlaceIfUncached(anchor, anchorLoff, key); handled {
		if err != nil || !ok || kv.isTombstone() {
			return nil, false, 0, 0, err
		}
		val, vtyp, _, err0 = db.resolveVPtr(kv, x)
		if err0 != nil {
			return nil, false, 0, 0, err0
		}
		if len(val) == 0 {
			return nil, true, vtyp, kv.Hlc, nil
		}
		return val, true, vtyp, kv.Hlc, nil // kv owns its value already
	}
	partition := db.cache.getPartition(anchor)
	fce, err := partition.getEntry(anchor, anchorLoff, db)
	if err != nil {
		partition.releaseEntry(fce)
		return nil, false, 0, 0, err
	}
	defer partition.releaseEntry(fce)

	idx, ok := intervalCacheEntryFindKeyGE(fce, key)
	if !ok {
		return nil, false, 0, 0, nil
	}
	kv := fce.kvs[idx]
	if kv.isTombstone() {
		return nil, false, 0, 0, nil
	}
	val, vtyp, _, err0 = db.resolveVPtr(kv, x)
	if err0 != nil {
		return nil, false, 0, 0, err0
	}
	if len(val) == 0 {
		return nil, true, vtyp, kv.Hlc, nil
	}
	return ownValue(kv, val), true, vtyp, kv.Hlc, nil
}

// ownValue is a resolved value the caller may keep: a VLOG value is in
// a buffer resolveVPtr read it into, which no one else holds, and is
// returned as is; an inline value is in shared memory (the memtable or
// the interval cache), and is copied.
func ownValue(kv KV, val []byte) []byte {
	if kv.HasVPtr() {
		return val
	}
	out := make([]byte, len(val))
	copy(out, val)
	return out
}

// getPassthroughKV returns the full KV (including HLC) from the passthrough layer.
func (db *FlexDB) getPassthroughKV(key string, x bool) (KV, bool, error) {
	var nh memSparseIndexTreeHandler
	return db.getPassthroughKVWithHint(key, &nh, x)
}

// getPassthroughKVWithHint is getPassthroughKV with a reusable sparse-index
// cursor. It is profitable when callers probe keys in ascending order.
func (db *FlexDB) getPassthroughKVWithHint(key string, nh *memSparseIndexTreeHandler, x bool) (KV, bool, error) {
	db.tree.treeNodeHandlerNextAnchor(nh, key)
	anchor := nh.node.anchors[nh.idx]
	anchorLoff := uint64(anchor.loff + nh.shift)
	if kv, ok, handled, err := db.getInPlaceIfUncached(anchor, anchorLoff, key); handled {
		return kv, ok, err
	}
	partition := db.cache.getPartition(anchor)
	fce, err := partition.getEntry(anchor, anchorLoff, db)
	if err != nil {
		partition.releaseEntry(fce)
		return KV{}, false, err
	}
	defer partition.releaseEntry(fce)

	idx, ok := intervalCacheEntryFindKeyGE(fce, key)
	if !ok {
		return KV{}, false, nil
	}
	return fce.kvs[idx], true, nil
}

func (db *FlexDB) putPassthrough(kv KV, nh *memSparseIndexTreeHandler) error {
	db.tree.treeNodeHandlerNextAnchor(nh, kv.Key)
	anchor := nh.node.anchors[nh.idx]
	anchorLoff := uint64(anchor.loff + nh.shift)
	partition := db.cache.getPartition(anchor)

	// Always load cache - no unsorted kv128 append path.
	fce, err := partition.getEntry(anchor, anchorLoff, db)
	if err != nil {
		partition.releaseEntry(fce) // getEntry always bumps refcnt
		return err
	}

	// First write to this anchor: allocate a fixed-size page via Insert.
	if anchor.psize == 0 {
		err = db.putPassthroughInitial(kv, nh, anchor, partition, fce)
	} else {
		err = db.putPassthroughR(kv, nh, anchor, partition, fce)
	}
	if err != nil {
		partition.releaseEntry(fce)
		return err
	}
	if fce.count > flexdbSparseIntervalCount {
		if err := db.treeInsertAnchor(nh, partition, fce); err != nil {
			partition.releaseEntry(fce)
			return err
		}
	}
	db.rememberKeyBloomLocked(kv.Key)
	partition.releaseEntry(fce)
	return nil
}

// putPassthroughInitial handles the first write to an anchor: allocates a
// fixed-size slottedPageMaxSize page via ff.Insert and populates the cache.
func (db *FlexDB) putPassthroughInitial(kv KV, nh *memSparseIndexTreeHandler, anchor *dbAnchor, partition *intervalCachePartition, fce *intervalCacheEntry) error {
	anchorLoff := uint64(anchor.loff + nh.shift)

	idx, eq := intervalCacheEntryFindKeyGE(fce, kv.Key)
	kvs, size := intervalCacheEntryPreviewUpsert(fce, kv, idx, eq)

	// Encode as tight (unpadded) page. Padding to slottedPageMaxSize is deferred
	// until the first dirty flush that needs to grow the page, at which point
	// flushDirtyPages uses ff.Update to resize to slottedPageMaxSize.
	// This avoids ~47% space waste for pages that are never updated after initial flush.
	buf := db.encodePage(kvs, false)
	psize := uint32(len(buf))

	tag := flexdbTagGenerate(true, 0)
	anchor.pageWrite()
	if _, err := db.ff.InsertWTag(buf, anchorLoff, uint64(psize), tag); err != nil {
		return fmt.Errorf("putPassthroughInitial insert anchor key=%q loff=%d psize=%d maxLoff=%d: %w",
			anchor.key, anchorLoff, psize, db.ff.tree.MaxLoff, err)
	}

	partition.replaceEntryContents(fce, kvs, size)
	nh.shiftUpPropagate(int64(psize))
	anchor.psize = psize
	anchor.unsorted = 0

	if nh.node.parent != nil {
		memSparseIndexTreeNodeRebase(nh.node)
	}
	return nil
}

func (db *FlexDB) putPassthroughR(kv KV, nh *memSparseIndexTreeHandler, anchor *dbAnchor, partition *intervalCachePartition, fce *intervalCacheEntry) error {
	idx, eq := intervalCacheEntryFindKeyGE(fce, kv.Key)

	// Check if the new KV would fit. For pages smaller than slottedPageMaxSize
	// (e.g. tight pages from initial flush or post-vacuum), use the full
	// slottedPageMaxSize as the capacity - the page will be grown on flush.
	replaceIdx := -1
	if eq {
		replaceIdx = idx
	}
	fitTarget := int(anchor.psize)
	if fitTarget < slottedPageMaxSize {
		fitTarget = slottedPageMaxSize
	}
	if !intervalCacheEntryWouldFit(fce, kv, replaceIdx, fitTarget) {
		if eq {
			// Replacing an existing key keeps the entry count unchanged.
			// If the page appears too large here, it is often only because
			// this page temporarily mixes old and new HLC bases while a reload
			// or overwrite batch is walking through its keys. Do not physically
			// resize on every key; let the dirty-page flush encode the final
			// settled page once.
			partition.cacheEntryReplace(fce, kv, idx)
			db.putPassthroughMarkDirty(nh, anchor, fce)
			return nil
		}
		// Inserting a new key - page genuinely full. Insert it in
		// place and split; if the split fails, take the key out again
		// (treeInsertAnchor changes fce only once it cannot fail).
		// Copying the interval to preview the insert, and again to
		// snapshot it, cost two interval copies per split.
		partition.cacheEntryInsert(fce, kv, idx)
		if err := db.treeInsertAnchor(nh, partition, fce); err != nil {
			partition.cacheEntryDelete(fce, idx)
			return err
		}
		db.putPassthroughMarkDirty(nh, anchor, fce)
		return nil
	}

	// Update cache entry.
	if eq {
		partition.cacheEntryReplace(fce, kv, idx)
	} else {
		partition.cacheEntryInsert(fce, kv, idx)
	}

	// Mark dirty - will be written to disk on Sync or eviction.
	db.putPassthroughMarkDirty(nh, anchor, fce)
	return nil
}

// putPassthroughMarkDirty marks fce as dirty so it will be written to disk
// on Sync or cache eviction. No disk I/O, no CRC computation.
func (db *FlexDB) putPassthroughMarkDirty(nh *memSparseIndexTreeHandler, anchor *dbAnchor, fce *intervalCacheEntry) {
	fce.dirty = true
	fce.dirtyNode = nh.node
	anchor.unsorted = 0
}

// encodePage encodes kvs as a slotted page, padded to
// slottedPageMaxSize if padded, into db.pageEnc. The result is valid
// until the next encodePage: write it to FlexSpace before then.
func (db *FlexDB) encodePage(kvs []KV, padded bool) []byte {
	target := 0
	if padded {
		target = slottedPageMaxSize
	}
	return db.encodePageTo(kvs, target)
}

// encodePageTo is encodePage padded to target bytes (0: tight).
func (db *FlexDB) encodePageTo(kvs []KV, target int) []byte {
	buf := slottedPageEncodeIntoBuffer(db.pageEnc, kvs, 0, target)
	if cap(buf) > cap(db.pageEnc) {
		db.pageEnc = buf[:0]
	}
	return buf
}

func (db *FlexDB) treeInsertAnchor(nh *memSparseIndexTreeHandler, partition *intervalCachePartition, fce *intervalCacheEntry) error {
	anchor := nh.node.anchors[nh.idx]
	anchorLoff := uint64(anchor.loff + nh.shift)

	count := fce.count
	rightCount := count / 2
	leftCount := count - rightCount
	oldPSize := anchor.psize

	// Left half: encode and Update if psize changed.
	leftBuf := db.encodePage(fce.kvs[:leftCount], db.cfg.PaddedSplits)
	leftPSize := uint32(len(leftBuf))
	anchor.unsorted = 0
	if leftPSize != oldPSize {
		if _, err := db.updateAnchorPage(anchor, anchorLoff, leftBuf, oldPSize); err != nil {
			return fmt.Errorf("treeInsertAnchor update left anchor key=%q loff=%d oldPSize=%d newPSize=%d maxLoff=%d: %w",
				anchor.key, anchorLoff, oldPSize, leftPSize, db.ff.tree.MaxLoff, err)
		}
	}
	// Left fce will be marked dirty by caller (putPassthroughMarkDirty or
	// putPassthroughR's split path). Content written on flush.

	// Right half: encode and Insert.
	// leftBuf has been written; its scratch is free for the right half.
	rightBuf := db.encodePage(fce.kvs[leftCount:fce.count], db.cfg.PaddedSplits)
	rightPSize := uint32(len(rightBuf))
	newAnchorLoff := anchorLoff + uint64(leftPSize)
	newAnchorKey := fce.kvs[leftCount].Key
	tag := flexdbTagGenerate(true, 0)
	// (A new anchor: no location of it can exist yet.)
	if _, err := db.ff.InsertWTag(rightBuf, newAnchorLoff, uint64(rightPSize), tag); err != nil {
		return fmt.Errorf("treeInsertAnchor insert right anchor key=%q loff=%d psize=%d maxLoff=%d: %w",
			newAnchorKey, newAnchorLoff, rightPSize, db.ff.tree.MaxLoff, err)
	}

	// Tag both anchors in FlexSpace before advancing sparse-index/cache state.
	if err := db.ff.SetTag(anchorLoff, tag); err != nil {
		return fmt.Errorf("treeInsertAnchor set left tag anchor key=%q loff=%d psize=%d maxLoff=%d: %w",
			anchor.key, anchorLoff, leftPSize, db.ff.tree.MaxLoff, err)
	}
	if err := db.ff.SetTag(newAnchorLoff, tag); err != nil {
		return fmt.Errorf("treeInsertAnchor set right tag anchor key=%q loff=%d psize=%d maxLoff=%d: %w",
			newAnchorKey, newAnchorLoff, rightPSize, db.ff.tree.MaxLoff, err)
	}

	if leftPSize != oldPSize {
		nh.shiftUpPropagate(int64(leftPSize) - int64(oldPSize))
		anchor.psize = leftPSize
	}
	nh.shiftUpPropagate(int64(rightPSize))

	// Compute left/right sizes for cache.
	leftSize := 0
	for i := 0; i < leftCount; i++ {
		leftSize += kvSizeApprox(&fce.kvs[i])
	}

	nh.idx++
	newAnchor := nh.handlerInsert(newAnchorKey, newAnchorLoff, rightPSize)
	nh.idx--

	newPartition := db.cache.getPartition(newAnchor)
	newFce := newPartition.allocEntryForNewAnchor(newAnchor)

	rightSize := fce.size - leftSize
	newFce.kvs = make([]KV, rightCount)
	copy(newFce.kvs, fce.kvs[leftCount:fce.count])
	newFce.count = rightCount
	newFce.size = rightSize
	newFce.frag = fce.frag
	newFce.publish()

	if partition != newPartition {
		partition.mu.Lock()
		partition.size -= int64(rightSize)
		partition.mu.Unlock()
		newPartition.mu.Lock()
		newPartition.size += int64(rightSize)
		newPartition.mu.Unlock()
	}

	// Update left fce. Its capacity is cut, so that an append in place
	// never writes over rows an iterator's slice of the old array covers.
	fce.kvs = fce.kvs[:leftCount:leftCount]
	fce.count = leftCount
	fce.size = leftSize
	// The left view keeps the rows that moved right until the reader
	// index with the new anchor is published (publishLower): a reader of
	// the index before it finds the left anchor for those keys.
	db.holdView(fce)

	newPartition.releaseEntry(newFce)

	return nil
}

// verifyAnchorTags walks the sparse index tree and verifies that every anchor
// with psize>0 has a matching tag in the FlexTree. This is a diagnostic tool
// to find where tags go missing (causing psize=2*slottedPageMaxSize on recovery).
func (db *FlexDB) verifyAnchorTags() {
	tree := db.tree
	if tree == nil {
		return
	}
	leaf := tree.leafHead
	anchorIdx := 0
	ffSize := db.ff.Size()
	for leaf != nil {
		// Compute shift for this leaf.
		shift := int64(0)
		n := leaf
		for n.parent != nil {
			shift += n.parent.children[n.parentID].shift
			n = n.parent
		}
		for i := 0; i < leaf.count; i++ {
			anchor := leaf.anchors[i]
			if anchor == nil {
				continue
			}
			absLoff := uint64(anchor.loff + shift)
			if anchor.psize == 0 {
				anchorIdx++
				continue
			}
			tag, err := db.ff.GetTag(absLoff)
			if err != nil || !flexdbTagIsAnchor(tag) {
				// Tag missing! Dump diagnostic info.
				alwaysPrintf("VERIFY_ANCHOR_TAGS FAIL: anchorIdx=%d absLoff=%d psize=%d key=%q tag=%d err=%v ffSize=%d",
					anchorIdx, absLoff, anchor.psize, anchor.key, tag, err, ffSize)
				// Also check what extent is at this loff.
				fp := db.ff.tree.PosGet(absLoff)
				if fp.Valid() {
					ext := &fp.node.Extents[fp.Idx]
					alwaysPrintf("  extent at loff: Loff=%d Len=%d Tag=%d Poff=%d Diff=%d",
						ext.Loff, ext.Len, ext.Tag(), ext.Poff(), fp.Diff)
				} else {
					alwaysPrintf("  no extent at absLoff=%d (maxLoff=%d)", absLoff, db.ff.tree.MaxLoff)
				}
				panicf("verifyAnchorTags: anchor %d at absLoff=%d has no tag (psize=%d key=%q)",
					anchorIdx, absLoff, anchor.psize, anchor.key)
			}
			anchorIdx++
		}
		leaf = leaf.next
	}
}

/*
	====================== Recovery ======================

recovery: on startup after a power off/crash,

memSparseIndexTree is rebuilt on recovery from tags. But what are tags?

"Tags" are 16-bit metadata values stored inside FlexTree extents --
specifically the lower 16 bits of each extent's TagPoff uint64 field.

What a tag encodes:

In flextree.go:384, the tag layout is (in the TagPoff bit-packed uint64 field):

┌────────┬───────────────────────────────────────────────────────────────────┐
│ Bit(s) │                              Meaning                              │
├────────┼───────────────────────────────────────────────────────────────────┤
│ 0      │ Anchor flag - 1 = this extent starts a sparse index interval      │
├────────┼───────────────────────────────────────────────────────────────────┤
│ 1–7    │ Unsorted count - number of unsorted KVs appended to this interval │
├────────┼───────────────────────────────────────────────────────────────────┤
│ 8–15   │ Reserved                                                          │
└────────┴───────────────────────────────────────────────────────────────────┘

Generated by flexdbTagGenerate(isAnchor bool, unsorted uint8) uint16 in db.go.

# Where tags are written

During flush (when MemTable is flushed to FlexSpace), FlexDB calls
ff.SetTag(loff, tag) to stamp each anchor extent. For example:

- New anchor after split: flexdbTagGenerate(true, 0)
- Unsorted append: flexdbTagGenerate(true, anchor.unsorted) with incremented unsorted count
- Non-anchor data: tag = 0 (anchor bit clear)

# Where the rebuild happens

db.go:recovery() (called from OpenFlexDB() when FlexSpace has existing data):

1. Creates a FlexSpaceHandler at loff=0
2. Walks every extent sequentially via fh.ForwardExtent()
3. For each extent, calls fh.GetTag() - if flexdbTagIsAnchor(tag) is true:
  - Records loff, the anchor key (read from FlexSpace), and unsorted count

4. Inserts all collected anchors into a fresh memSparseIndexTree in order
5. Computes each anchor's psize as the gap between consecutive anchor loffs
6. Then replays WAL logs to restore any unflushed transactions

So the tags are a lightweight out-of-band marking mechanism: the 16-bit tag
field in each FlexTree extent is large enough to carry the anchor/unsorted metadata,
and a linear scan of all extents is sufficient to reconstruct the entire sparse
index tree from scratch on every open.

Q: How do we know there are only at most 7 bits (128) worh of unsorted KVs

	appended to the interval? Why cannot there be more, or what invariant says
	that we cannot overflow the unsorted count in the 7 bits of the Tag?

A: Here's the chain of invariants:

	The quota is flexdbUnsortedWriteQuota = 15. That's the cap, and it's enforced
	by the write path itself - not by the tag bit-width.

	The flow for every unsorted write (putPassthrough -> putPassthroughUnsorted) is:

	1. getEntryUnsorted() checks anchor.unsorted >= flexdbUnsortedWriteQuota (i.e., >= 15)
	2. If the quota is hit, it forces a cache load (fce != nil), which
	   routes into putPassthroughR
	3. putPassthroughR re-encodes the full interval as a sorted slotted page,
	   replaces it in-place via ff.Update, and resets anchor.unsorted = 0

	So the sequence is:
	- Unsorted writes 1–14: take the fce == nil path -> call putPassthroughUnsorted ->
	  increment anchor.unsorted -> append blindly as kv128
	- Unsorted write 15: getEntryUnsorted sees unsorted >= 15 -> forces a load ->
	  putPassthroughR re-encodes sorted -> resets unsorted = 0

	The unsorted count can never exceed 15 because the re-encode is forced
	before the 16th unsorted append can happen. With a max of 15, only 4 bits are
	actually needed. The 7 bits in the tag (max 127) have ample headroom - the operational
	invariant (flexdbUnsortedWriteQuota = 15) is far below the representational
	limit (0x7f = 127).

	The tag bit-width is not the safety mechanism. The quota check in getEntryUnsorted is.
*/
// rebuildAnchorsFromTags walks all FlexTree extents, finds anchor tags,
// and rebuilds the sparse index tree from scratch. Called by recovery()
// on open and by VacuumKV after compaction. Caller must hold topMutRW.
func (db *FlexDB) rebuildAnchorsFromTags(panicOnFailure bool) {
	type anchorInfo struct {
		key      string
		loff     uint64
		unsorted uint8
	}

	ffSize := db.ff.Size()
	if ffSize == 0 {
		db.tree = memSparseIndexTreeCreate()
		return
	}

	// Destroy old anchor tree, create fresh one with sentinel.
	db.tree = memSparseIndexTreeCreate()

	var anchors []anchorInfo
	kvbuf := make([]byte, slottedPageMaxSize)
	fh := db.ff.GetHandler(0)

	for fh.Valid() && fh.Loff() < ffSize {
		tag, err := fh.GetTag()
		if err == nil && flexdbTagIsAnchor(tag) {
			loff := fh.Loff()
			unsorted := flexdbTagUnsorted(tag)
			kv, ok := flexdbReadKVFromHandler(fh, kvbuf, panicOnFailure)
			if ok {
				var anchorKey string
				if loff > 0 {
					anchorKey = kv.Key
				}
				anchors = append(anchors, anchorInfo{key: anchorKey, loff: loff, unsorted: unsorted})
			} else {
				if panicOnFailure {
					alwaysPrintf("rebuildAnchorsFromTags: corrupt anchor at loff=%d tag=0x%04x: flexdbReadKVFromHandler could not read first key (anchor would be lost, orphaning all keys in this interval)", loff, tag)
					panicf("rebuildAnchorsFromTags: corrupt anchor at loff=%d tag=0x%04x: flexdbReadKVFromHandler could not read first key (anchor would be lost, orphaning all keys in this interval)", loff, tag)
				} else {
					alwaysPrintf("rebuildAnchorsFromTags: WARNING: skipping unreadable anchor at loff=%d tag=0x%04x during crash recovery (data may have been lost in crash)", loff, tag)
				}
			}
		}
		fh.ForwardExtent()
	}

	// Build sparse index tree from collected anchors (in order).
	var nh memSparseIndexTreeHandler
	db.tree.findAnchorPos("", &nh)
	lastAnchorLoff := uint64(0)

	for _, ai := range anchors {
		if ai.loff == 0 {
			nh.node.anchors[nh.idx].unsorted = ai.unsorted
		} else {
			prevAnchor := nh.node.anchors[nh.idx]
			actualPrevLoff := uint64(prevAnchor.loff) + uint64(nh.shift)
			prevAnchor.psize = uint32(ai.loff - actualPrevLoff)

			nh.idx++
			newAnchor := nh.handlerInsert(ai.key, ai.loff, 0)
			newAnchor.unsorted = ai.unsorted
			nh.idx--

			db.tree.findAnchorPos(ai.key, &nh)
		}
		lastAnchorLoff = ai.loff
	}

	// Set last anchor's psize - the tail fragment from lastAnchorLoff to ffSize.
	// It is inherently variable-sized and may exceed slottedPageMaxSize; that's normal.
	if nh.node != nil && nh.idx < nh.node.count {
		last := nh.node.anchors[nh.idx]
		last.psize = uint32(ffSize - lastAnchorLoff)
	}
}

func (db *FlexDB) recovery() error {
	db.topMutRW.Lock()
	defer db.topMutRW.Unlock()

	ffSize := db.ff.Size()
	needRecount := ffSize > 0
	if ffSize > 0 {
		db.rebuildAnchorsFromTags(false)
	}

	// Replay the MEMWAL of a memtable that was frozen, and being flushed,
	// when the process stopped. It is the older generation, so it goes
	// first (NEW_LOCKING.md, rule W4).
	frozenReplayed, err := db.recoverFrozenMemWAL()
	if err != nil {
		return err
	}
	if frozenReplayed {
		needRecount = true
	}

	// Replay WAL.
	treeVer := db.ff.tree.PersistentVersion

	// Replay current WAL (FLEXDB.MEMWAL).
	walSize, err := db.mt.memWalSize()
	if err != nil {
		return fmt.Errorf("flexdb: recovery inspect memwal: %w", err)
	}
	walHdr := db.mt.memWalDataOffset()
	skipWal := false
	if db.ff.omitRedoLog {
		v, err := db.mt.logTreeVersion()
		if err != nil {
			return fmt.Errorf("flexdb: recovery read memwal tree version: %w", err)
		}
		if v > 0 && v < treeVer {
			skipWal = true
		}
	}
	if walSize > walHdr && !skipWal {
		if err := db.logRedo(db.mt.memWalFD, walSize); err != nil {
			return fmt.Errorf("flexdb: recovery: %w", err)
		}
		if err := db.cache.flushDirtyPages(); err != nil {
			return fmt.Errorf("flexdb: recovery flush dirty pages: %w", err)
		}
		needRecount = true
	}
	if needRecount {
		db.recomputeKeyCountsLocked()
		db.persistCounters()
	}

	db.ff.Sync()
	if err := db.removeFrozenMemWAL(nil); err != nil {
		return fmt.Errorf("flexdb: recovery: %w", err)
	}
	return nil
}

// flexdbReadKVFromHandler reads the first KV (key only needed for anchor)
// from a handler's current position (does NOT advance the handler).
// Handles both slotted page and kv128 formats.
// If panicOnFailure is true, any read/decode failure panics immediately
// (used after VacuumKV where data must be intact). If false, failures
// are logged and the caller handles the ok=false return (used during
// crash recovery where incomplete WAL replay may leave partial extents).
func flexdbReadKVFromHandler(fh FlexSpaceHandler, buf []byte, panicOnFailure bool) (KV, bool) {
	// NOTE: FlexSpaceHandler.Read does NOT advance the handler position.
	// We must call fh.Forward() after each Read to advance past consumed bytes.

	// Read the 16-byte magic prefix.
	var magic [slottedPageMagicSize]byte
	n, err := fh.Read(magic[:], slottedPageMagicSize)
	if n < slottedPageMagicSize || err != nil {
		alwaysPrintf("flexdbReadKVFromHandler: magic read fail at loff=%d n=%d err=%v", fh.Loff(), n, err)
		if panicOnFailure {
			panicf("flexdbReadKVFromHandler: magic read fail at loff=%d n=%d err=%v", fh.Loff(), n, err)
		}
		return KV{}, false
	}

	if slottedPageHasMagic(magic[:]) {
		// Slotted page format: the header includes the magic, so we read
		// from the start of the extent (no Forward needed - Read is non-advancing
		// and we want to re-read from offset 0 including the magic).
		extentBytes := int(fh.fp.node.Extents[fh.fp.Idx].Len - fh.fp.Diff)
		readLen := min(len(buf), extentBytes)
		needFirstKeyPrefix := slottedPageHeaderSize + 4 + 1
		if readLen < needFirstKeyPrefix {
			alwaysPrintf("flexdbReadKVFromHandler: slotted extent too small at loff=%d readLen=%d need=%d", fh.Loff(), readLen, needFirstKeyPrefix)
			if panicOnFailure {
				panicf("flexdbReadKVFromHandler: slotted extent too small at loff=%d readLen=%d need=%d", fh.Loff(), readLen, needFirstKeyPrefix)
			}
			return KV{}, false
		}
		nr, err2 := fh.Read(buf[:readLen], uint64(readLen))
		if nr < needFirstKeyPrefix || err2 != nil {
			alwaysPrintf("flexdbReadKVFromHandler: slotted first-key read fail at loff=%d nr=%d need=%d err=%v", fh.Loff(), nr, needFirstKeyPrefix, err2)
			if panicOnFailure {
				panicf("flexdbReadKVFromHandler: slotted first-key read fail at loff=%d nr=%d need=%d err=%v", fh.Loff(), nr, needFirstKeyPrefix, err2)
			}
			return KV{}, false
		}
		key, ok := slottedPageFirstKey(buf[:nr])
		if !ok {
			alwaysPrintf("flexdbReadKVFromHandler: slottedPageFirstKey fail at loff=%d datalen=%d header=%x", fh.Loff(), nr, buf[:min(nr, 32)])
			if panicOnFailure {
				panicf("flexdbReadKVFromHandler: slottedPageFirstKey fail at loff=%d datalen=%d header=%x", fh.Loff(), nr, buf[:min(nr, 32)])
			}
			return KV{}, false
		}
		return KV{Key: key}, true
	}

	// kv128 format is no longer written to KV.SLOT_BLOCKS.
	alwaysPrintf("flexdbReadKVFromHandler: unexpected format at loff=%d magic=%x (expected slotted page)", fh.Loff(), magic[:])
	if panicOnFailure {
		panicf("flexdbReadKVFromHandler: unexpected format at loff=%d magic=%x (expected slotted page, kv128 no longer supported in KV.SLOT_BLOCKS)", fh.Loff(), magic[:])
	}
	return KV{}, false
}

// logRedo replays the current 20-byte-header MEMWAL, applying typed
// GreenMEMWAL records to FlexSpace. Standalone MEMWAL_KV records are treated as
// already committed. KVs bracketed by MEMWAL_BEGIN_TXN/MEMWAL_COMMIT_TXN are
// replayed as a group only if the commit record is present. Replay stops at
// the first record that is not whole and of the header's generation: a torn
// tail, or what earlier generations left in the file (errMEMWALEnd). A record
// of the generation that does not decode is reported as corruption.
func (db *FlexDB) logRedo(fd vfs.File, fileSize int64) error {
	if fileSize == 0 {
		return nil
	}
	if fileSize < memWalHeaderSize {
		return fmt.Errorf("flexdb: logRedo: short WAL header in %s: size=%d, want at least %d", fd.Name(), fileSize, memWalHeaderSize)
	}

	var hdrBuf [memWalHeaderSize]byte
	n, err := fd.ReadAt(hdrBuf[:], 0)
	if err != nil || n != memWalHeaderSize {
		return fmt.Errorf("flexdb: logRedo: read WAL header from %s: n=%d err=%v", fd.Name(), n, err)
	}
	if !memWalHeaderValid(hdrBuf[:]) {
		return fmt.Errorf("flexdb: logRedo: corrupt 20-byte WAL header in %s", fd.Name())
	}

	var nh memSparseIndexTreeHandler
	applyKV := func(kv KV) error {
		if err := validateKV128RecordSize(kv); err != nil {
			return fmt.Errorf("invalid MEMWAL KV key=%q: %w", kv.Key, err)
		}
		return db.putPassthrough(kv, &nh)
	}

	offset := int64(memWalHeaderSize)
	reader := bufio.NewReaderSize(io.NewSectionReader(fd, offset, fileSize-offset), 1<<20)
	ts := binary.BigEndian.Uint64(hdrBuf[:8])
	inTxn := false
	var pending []KV

	for offset < fileSize {
		g, n, err := LoadMEMWAL(reader, ts)
		if err != nil {
			if errors.Is(err, errMEMWALEnd) {
				break
			}
			return fmt.Errorf("flexdb: logRedo: corrupt GreenMEMWAL record at offset %d: %w", offset, err)
		}
		if n <= 0 {
			return fmt.Errorf("flexdb: logRedo: corrupt zero-length GreenMEMWAL record at offset %d", offset)
		}
		offset += int64(n)

		switch g.WalRecordType {
		case MEMWAL_KV:
			var kv KV
			g.toKV(&kv)
			if inTxn {
				pending = append(pending, kv)
				continue
			}
			if err := applyKV(kv); err != nil {
				vv("flexdb: logRedo: putPassthrough error at offset %d: %v", offset-int64(n), err)
				return fmt.Errorf("flexdb: logRedo: replay at offset %d: %w", offset-int64(n), err)
			}
		case MEMWAL_BATCH_KV, MEMWAL_BATCH_KV_HLC, MEMWAL_BATCH_KV_HLC_VALUE_IS_KEY:
			var kvs []KV
			if g.WalRecordType == MEMWAL_BATCH_KV_HLC {
				kvs, err = compactBatchHLCPayloadToKVs(g.InlineVal, kvs)
			} else if g.WalRecordType == MEMWAL_BATCH_KV_HLC_VALUE_IS_KEY {
				kvs, err = compactBatchHLCValueIsKeyPayloadToKVs(g.InlineVal, kvs)
			} else {
				kvs, err = compactBatchPayloadToKVs(g.InlineVal, kvs)
			}
			if err != nil {
				return fmt.Errorf("flexdb: logRedo: decode batch at offset %d: %w", offset-int64(n), err)
			}
			if inTxn {
				pending = append(pending, kvs...)
				continue
			}
			for i := range kvs {
				if err := applyKV(kvs[i]); err != nil {
					vv("flexdb: logRedo: putPassthrough error in batch at offset %d: %v", offset-int64(n), err)
					return fmt.Errorf("flexdb: logRedo: replay batch at offset %d: %w", offset-int64(n), err)
				}
			}
		case MEMWAL_BEGIN_TXN:
			if inTxn {
				return fmt.Errorf("flexdb: logRedo: nested MEMWAL_BEGIN_TXN at offset %d", offset-int64(n))
			}
			inTxn = true
			pending = pending[:0]
		case MEMWAL_COMMIT_TXN:
			if !inTxn {
				return fmt.Errorf("flexdb: logRedo: MEMWAL_COMMIT_TXN without MEMWAL_BEGIN_TXN at offset %d", offset-int64(n))
			}
			for i := range pending {
				if err := applyKV(pending[i]); err != nil {
					vv("flexdb: logRedo: putPassthrough error committing tx at offset %d: %v", offset-int64(n), err)
					return fmt.Errorf("flexdb: logRedo: replay committed transaction ending at offset %d: %w", offset-int64(n), err)
				}
			}
			pending = pending[:0]
			inTxn = false
		default:
			return fmt.Errorf("flexdb: logRedo: unknown GreenMEMWAL record type %d at offset %d", g.WalRecordType, offset-int64(n))
		}
	}
	if inTxn {
		//vv("flexdb: logRedo: discarding incomplete GreenMEMWAL transaction with %d pending KVs", len(pending))
	}
	return nil
}

// ====================== Flush worker ======================

func (db *FlexDB) flushWorker() {

	ticker := time.NewTicker(db.cfg.BackgroundFlushInterval)
	defer func() {
		ticker.Stop()
		db.flushHalt.ReqStop.Close()
		db.flushHalt.Done.Close()
	}()

	for {
		select {
		case <-db.flushHalt.ReqStop.Chan:
			return
		case <-db.flushTrigger:
			db.safeDoFlush()
		case <-ticker.C:
			db.safeDoFlush()
		}
	}
}

// update: just hides bugs. not sure this is a good idea! off for now.
// safeDoFlush wraps doFlush with a recover so that a panic in the
// background flush goroutine does not crash the entire process.
// This is critical for fuzz testing where 48+ worker subprocesses
// share the process; an uncaught goroutine panic kills them all.
func (db *FlexDB) safeDoFlush() {
	if false { // off for now.
		defer func() {
			if r := recover(); r != nil {
				alwaysPrintf("flushWorker: recovered panic in doFlush: %v", r)
			}
		}()
	}
	if err := db.doFlush(); err != nil {
		panicf("flushWorker: doFlush: %v", err)
	}
}

func (db *FlexDB) startFlushWorkerLocked() {
	if db.cfg.DisableBackgroundFlush || db.closed {
		return
	}
	if db.flushWorkerStarted.CompareAndSwap(false, true) {
		go db.flushWorker()
	}
}

func (db *FlexDB) autoVacuumWorkerLocked() {
	defer db.topMutRW.Unlock()
	if err := db.doAutoVacuumLocked(); err != nil {
		alwaysPrintf("autoVacuumWorker: %v", err)
	}
}

func (db *FlexDB) doAutoVacuumLocked() error {
	start := time.Now()

	if db.closed || !db.autoVacuumShouldRunLocked() {
		return nil
	}
	if err := db.drainFrozenXLocked(); err != nil {
		return fmt.Errorf("autovacuum finish flush: %w", err)
	}

	var err error
	if atomic.LoadInt64(&db.autoVacuumVLOGDeletedBytes) > 0 && db.vlog != nil {
		_, err = db.vacuumVLOGXLocked()
		if err != nil {
			db.autoVacuumLastErr = err.Error()
			return fmt.Errorf("autovacuum VacuumVLOG: %w", err)
		}
	}
	_, err = db.vacuumKVLocked()
	if err != nil {
		db.autoVacuumLastErr = err.Error()
		return fmt.Errorf("autovacuum VacuumKV: %w", err)
	}

	atomic.StoreInt64(&db.autoVacuumDeletedBytes, 0)
	atomic.StoreInt64(&db.autoVacuumVLOGDeletedBytes, 0)
	db.autoVacuumNextCheck.Store(0)
	db.autoVacuumNextDeferred.Store(db.autoVacuumDeferred.Load() + autoVacuumDeferredStep)
	atomic.StoreInt64(&db.autoVacuumLastDurMs, time.Since(start).Milliseconds())
	atomic.AddInt64(&db.autoVacuumRuns, 1)
	db.autoVacuumLastErr = ""
	return nil
}

// only called by the flushWorker goroutine.
//
// doFlush rotates the active memtable into the frozen position and installs
// the frozen memtable into FlexSpace a chunk at a time (memtable_frozen.go).
// It holds flushMu throughout, which keeps Views and maintenance out; it
// stops the writers only for the rotation, and the point reads only for
// one chunk at a time. NEW_LOCKING.md section 6, "Flush".
func (db *FlexDB) doFlush() (err error) {
	db.topMutRW.lockFlush()
	return db.doFlushHeld(nil)
}

// doFlushHeld is doFlush for a caller that holds flushMu, which it lets
// go. stop, if not nil, is asked before anything is flushed, and again
// each time flushMu was let go to a waiter and taken back: if it says so,
// nothing more is flushed. A Sync flushes so until its own writes are in
// FlexSpace, and not the memtable rotated after that.
func (db *FlexDB) doFlushHeld(stop func() bool) (err error) {
	L := &db.topMutRW

flush:
	if stop != nil && stop() {
		L.unlockFlush()
		return nil
	}
	if db.frozen == nil {
		L.flusherStopWriters()
		if !db.canRotateXLocked() {
			// Nothing to rotate, or a state in which the memtable must
			// be flushed with everyone held out. Views too: the
			// exclusive lock is taken from the start, viewGate first
			// (it ranks below flushMu); doFlushExclusive looks at the
			// state again under it. With nothing to do there, the
			// flusher does not take it: Lock waits for the open Views.
			idle := db.flushExclusiveIdle()
			L.flusherResumeWriters()
			L.unlockFlush()
			if idle {
				return nil
			}
			L.Lock()
			return db.doFlushExclusive()
		}
		nm, err := db.rotatePrepare()
		if err == nil {
			L.sweepR()
			db.rotateSwap(nm)
			L.unsweepR()
		}
		L.flusherResumeWriters()
		if err != nil {
			L.unlockFlush()
			return fmt.Errorf("doFlush rotate: %w", err)
		}
	}

	fz := db.frozen
	if !db.frozenGraced {
		// G2: no reader whose snapshot may be below fz's versions is
		// left before the install starts. Holds flushMu only, and lets
		// it go to a View, maintenance operation or WriteTx waiting for
		// it: one may be inside a View this grace period waits for
		// (GraceYield.tla, FYieldGrace).
		for spins := 0; !db.mvcc.graceEndedSince(db.frozenE); spins++ {
			if L.flushAwaited.Load() > 0 {
				db.flushYields.Add(1)
				L.yieldFlush()
				goto flush
			}
			graceBackoff(spins)
		}
		db.frozenGraced = true
	}
	// Put fz in key order now, with the readers going, not in the first
	// chunk: a sort of the whole memtable.
	fz.ensureOrdered(false)
	for {
		t0 := time.Now()
		sawReaders := L.sweepRSawReaders()
		done, err := db.installChunkDeferred(fz)
		pause := L.flusherMayPause(sawReaders)
		L.unsweepR()
		db.ff.finishDeferred() // with the readers going
		if err != nil {
			L.unlockFlush()
			return fmt.Errorf("doFlush flush memtable: %w", err)
		}
		if done {
			break
		}
		if testHookBetweenChunks != nil {
			testHookBetweenChunks()
		}
		if L.flushAwaited.Load() > 0 {
			// A View or a maintenance operation waits for flushMu: it
			// goes next, and the flush resumes after it. A maintenance
			// operation may have finished the frozen memtable itself.
			db.flushYields.Add(1)
			L.yieldFlush()
			goto flush
		}
		if !pause {
			runtime.Gosched()
			continue
		}
		// The readers get as long as the chunk took them, unless a View
		// or maintenance operation starts waiting for flushMu: it is let
		// in at once, before the next chunk (FPause).
		db.flushPauses.Add(1)
		L.flusherPause(min(time.Since(t0), flushPauseMax))
		if L.flushAwaited.Load() > 0 {
			db.flushYields.Add(1)
			L.yieldFlush()
			goto flush
		}
	}
	if err := db.finishFrozenFlush(); err != nil {
		L.unlockFlush()
		return fmt.Errorf("doFlush: %w", err)
	}
	if db.cfg.PiggybackGC_on_SyncOrFlush {
		L.sweepR()
		db.maybePiggybackGC()
		L.unsweepR()
	}
	L.unlockFlush()
	db.maybeKickAutoVacuum()
	return nil
}

// installChunkDeferred is flushMemtableChunk for the flusher, which holds
// the read sweep: a FlexSpace block that fills up is not written to disk
// in it but left pending (blockManager.pend), for the flusher to write
// once it lets the readers go.
func (db *FlexDB) installChunkDeferred(fz *memtable) (done bool, err error) {
	bm := db.ff.bm
	bm.deferWrite = true
	defer func() { bm.deferWrite = false }()
	return db.flushMemtableChunk(fz, false, flushChunkBudget)
}

// flushExclusiveIdle reports that doFlushExclusive would find nothing to
// do: nothing to flush, no snapshot root to publish, no auto-vacuum due.
// This is every tick of the flusher on a database that is not being
// written, a snapshot under way or not.
// The flusher then stays out of the exclusive lock, which waits for the
// open view group to close and keeps new Views, and whoever else passes
// the turnstile (a Batch commit), out until it has: an idle flusher held
// them all up for as long as one View stayed open, and held viewGate
// with no View open (viewsOpen). Caller holds flushMu and has stopped the
// writers, as for canRotateXLocked, which reads the same state.
func (db *FlexDB) flushExclusiveIdle() bool {
	if db.closed || db.snapshotFault != nil || db.restoreID != "" {
		return true
	}
	if db.snap != nil {
		// forceSnapshot publishes nothing if nothing was written since
		// it last did.
		if db.snapshotRootNow() != db.snap.durable {
			return false
		}
	} else if !db.mt.empty.Load() {
		return false
	}
	return db.cfg.AutoVacuumPct <= 0 || !db.autoVacuumShouldRunShared()
}

// doFlushExclusive is doFlush for the states that cannot rotate. The caller
// holds every lock, and they are released (or handed to an auto-vacuum)
// here.
func (db *FlexDB) doFlushExclusive() (err error) {
	autoVacuumHandoff := false
	defer func() {
		if err == nil {
			autoVacuumHandoff = db.maybeStartAutoVacuumXLocked()
		}
		if !autoVacuumHandoff {
			db.topMutRW.Unlock()
		}
	}()

	if db.closed || db.snapshotFault != nil || db.restoreID != "" {
		return nil
	}
	if db.snap != nil {
		// Retry ordinary storage failures on the next barrier. forceSnapshot
		// fences ambiguous publications and explicit barriers report the error.
		_ = db.forceSnapshot()
		return nil
	}
	if db.mt.empty.Load() {
		return nil
	}
	if !db.allowReads.Load() && db.mt.bulk.count > 0 {
		// During the read-disabled bulk-load phase, background flushes can turn
		// a pristine initial load into repeated reload merges. Keep this phase
		// under explicit user control: Sync flushes it, and AllowReads performs
		// the required transition.
		return nil
	}
	return db.flushWholeXLocked()
}

// flushWholeXLocked flushes the active memtable into FlexSpace in one step,
// with everyone else held out. Used when the memtable cannot be rotated.
func (db *FlexDB) flushWholeXLocked() error {
	const x = true

	// Flush WAL to disk
	if err := db.mt.logFlush(); err != nil {
		return fmt.Errorf("doFlush flush memwal: %w", err)
	}
	if err := db.mt.memWalFD.Sync(); err != nil {
		return fmt.Errorf("doFlush sync memwal: %w", err)
	}
	atomic.AddInt64(&db.MemWALFsyncs, 1)

	// Flush memtable to FlexSpace
	if err := db.flushMemtable(x); err != nil {
		return fmt.Errorf("doFlush flush memtable: %w", err)
	}
	if err := db.cache.flushDirtyPages(); err != nil {
		return fmt.Errorf("doFlush flush dirty pages: %w", err)
	}
	db.persistCounters()
	db.ff.Sync()
	db.maybePiggybackGC()

	// Truncate WAL (always use 20-byte versioned header for consistent disk format)
	ts := uint64(time.Now().UnixNano())
	if err := db.mt.logRestartSyncWithVersion(ts, db.ff.tree.PersistentVersion); err != nil {
		return fmt.Errorf("doFlush restart memwal: %w", err)
	}

	// Clear the memtable
	db.mt.clearData(x)
	db.flushSeq++
	return nil
}

func (db *FlexDB) flushMemtable(x bool) error {
	// The frozen memtable is older than the active one: it goes first.
	if err := db.drainFrozenXLocked(); err != nil {
		return err
	}
	m := db.mt
	if !db.allowReads.Load() && m.bulk.count > 0 && db.ff.Size() > 0 {
		// This path does not apply the deferred key-count corrections
		// itself (flushMemtableByAnchor does): apply them before FlexSpace
		// changes.
		db.foldPendingKeyStatesXLocked()
		return db.mergeReloadBulkXLocked()
	}
	if ok, err := db.flushMemtableBulkInitial(m, x); ok || err != nil {
		return err
	}
	if m.bulk.count > 0 {
		return fmt.Errorf("flexdb: unmaterialized initial bulk data reached normal memtable flush; call AllowReads before general writes")
	}
	return db.flushMemtableByAnchor(m, x)
}

func (db *FlexDB) flushMemtableByAnchor(m *memtable, x bool) error {
	_, err := db.flushMemtableChunk(m, x, 0)
	return err
}

// flushMemtableChunk writes entries of m into FlexSpace in key order, a
// group of neighbors under one anchor at a time. With a budget it stops
// after the first group that ends past the budget and returns done=false;
// the next call continues after the last key written. Only an immutable
// (frozen) memtable is resumed; any other is written from its first key.
func (db *FlexDB) flushMemtableChunk(m *memtable, x bool, budget time.Duration) (done bool, err error) {
	if db.tree == nil || db.tree.root == nil {
		return true, nil
	}
	var deadline time.Time
	if budget > 0 {
		deadline = time.Now().Add(budget)
	}
	resume := m.immutable.Load() && m.flushAny
	start := ""
	if resume {
		start = m.flushThrough
	}

	// The group buffer outlives the chunk: the flush worker installs a
	// memtable in many short chunks, and a group grows to
	// flexdbSparseIntervalCount entries. Clear it on the way out so it
	// does not keep the memtable's keys and values alive.
	group := db.flushGroupBuf[:0]
	if cap(group) == 0 {
		group = make([]KV, 0, memtableFlushBatch)
	}
	defer func() {
		clear(group[:cap(group)])
		db.flushGroupBuf = group[:0]
	}()
	var groupEnd string
	var haveGroupEnd bool
	stopped := false

	nextAnchorKey := func(nh *memSparseIndexTreeHandler) (string, bool) {
		if nh == nil || nh.node == nil {
			return "", false
		}
		if nh.idx+1 < nh.node.count {
			anchor := nh.node.anchors[nh.idx+1]
			return anchor.key, anchor != nil
		}
		for node := nh.node.next; node != nil; node = node.next {
			if node.count == 0 {
				continue
			}
			anchor := node.anchors[0]
			return anchor.key, anchor != nil
		}
		return "", false
	}

	startGroup := func(item KV) {
		group = append(group[:0], item)
		var nh memSparseIndexTreeHandler
		db.tree.treeNodeHandlerNextAnchor(&nh, item.Key)
		groupEnd, haveGroupEnd = nextAnchorKey(&nh)
	}

	flushGroup := func() bool {
		if len(group) == 0 {
			return true
		}
		// Deferred key-count corrections for this group, read from the
		// page before the group is merged into it (pending_keystate.go).
		db.correctFlushGroupCountsLocked(m, group)
		var nh memSparseIndexTreeHandler
		if err = db.putPassthroughBatch(group, &nh); err != nil {
			return false
		}
		db.flushGroups.Add(1)
		db.flushKeys.Add(int64(len(group)))
		m.flushThrough = group[len(group)-1].Key
		m.flushAny = true
		group = group[:0]
		groupEnd = ""
		haveGroupEnd = false
		return true
	}

	m.ascend(start, x, func(item KV) bool {
		if resume && item.Key <= start {
			return true // written by an earlier chunk
		}
		if len(group) == 0 {
			startGroup(item)
			return true
		}
		if len(group) >= flushGroupMax || (haveGroupEnd && item.Key >= groupEnd) {
			if !flushGroup() {
				return false
			}
			// A chunk ends at a group boundary when its budget is
			// spent, or as soon as a View or maintenance operation
			// waits for flushMu: it then waits only for this group.
			if budget > 0 && (time.Now().After(deadline) || db.topMutRW.flushAwaited.Load() > 0) {
				stopped = true
				return false
			}
			startGroup(item)
			return true
		}
		group = append(group, item)
		return true
	})
	if err != nil {
		return false, err
	}
	if stopped {
		return false, nil
	}
	if !flushGroup() {
		return false, err
	}
	m.flushAny = false
	m.flushThrough = ""
	return true, nil
}

func (db *FlexDB) putPassthroughBatch(kvs []KV, nh *memSparseIndexTreeHandler) error {
	if len(kvs) == 0 {
		return nil
	}
	if len(kvs) == 1 {
		return db.putPassthrough(kvs[0], nh)
	}

	db.tree.treeNodeHandlerNextAnchor(nh, kvs[0].Key)
	anchor := nh.node.anchors[nh.idx]
	if anchor == nil || anchor.psize == 0 {
		return db.putPassthroughBatchFallback(kvs)
	}
	anchorLoff := uint64(anchor.loff + nh.shift)
	partition := db.cache.getPartition(anchor)
	fce, err := partition.getEntry(anchor, anchorLoff, db)
	if err != nil {
		partition.releaseEntry(fce)
		return err
	}

	var merged []KV
	var size int
	if fce.count > 0 && kvs[0].Key > fce.kvs[fce.count-1].Key {
		// Every key goes after the interval's last (keys appended in
		// order, which a flush feeds an interval flushGroupMax at a
		// time): append them in place, as cacheEntryInsert does,
		// rather than copying the interval for each group. Past
		// fce.count the backing array is unused.
		merged = append(fce.kvs[:fce.count], kvs...)
		size = fce.size
		for i := range kvs {
			size += kvSizeApprox(&kvs[i])
		}
	} else {
		merged, size = intervalCacheEntryMergeUpsertSorted(fce.kvs[:fce.count], kvs)
	}
	fitTarget := int(anchor.psize)
	if fitTarget < slottedPageMaxSize {
		fitTarget = slottedPageMaxSize
	}
	encodedSize := slottedPageEncodedLen(merged)

	if len(merged) <= flexdbSparseIntervalCount && encodedSize <= fitTarget {
		partition.replaceEntryContents(fce, merged, size)
		db.putPassthroughMarkDirty(nh, anchor, fce)
		for i := range kvs {
			db.rememberKeyBloomLocked(kvs[i].Key)
		}
		partition.releaseEntry(fce)
		return nil
	}

	if len(merged) <= flexdbSparseIntervalCount*2 {
		leftCount := len(merged) - len(merged)/2
		if slottedPageEncodedLen(merged[:leftCount]) <= slottedPageMaxSize &&
			slottedPageEncodedLen(merged[leftCount:]) <= slottedPageMaxSize {
			partition.replaceEntryContents(fce, merged, size)
			if err := db.treeInsertAnchor(nh, partition, fce); err != nil {
				partition.releaseEntry(fce)
				return err
			}
			db.putPassthroughMarkDirty(nh, anchor, fce)
			for i := range kvs {
				db.rememberKeyBloomLocked(kvs[i].Key)
			}
			partition.releaseEntry(fce)
			return nil
		}
	}

	partition.releaseEntry(fce)
	return db.putPassthroughBatchFallback(kvs)
}

func (db *FlexDB) putPassthroughBatchFallback(kvs []KV) error {
	var nh memSparseIndexTreeHandler
	for _, kv := range kvs {
		if err := db.putPassthrough(kv, &nh); err != nil {
			return fmt.Errorf("putPassthrough key=%q: %w", kv.Key, err)
		}
	}
	return nil
}

func intervalCacheEntryMergeUpsertSorted(existing []KV, pending []KV) ([]KV, int) {
	out := make([]KV, 0, len(existing)+len(pending))
	i, j := 0, 0
	for i < len(existing) && j < len(pending) {
		switch {
		case existing[i].Key < pending[j].Key:
			out = append(out, existing[i])
			i++
		case existing[i].Key > pending[j].Key:
			out = append(out, pending[j])
			j++
		default:
			out = append(out, pending[j])
			i++
			j++
		}
	}
	out = append(out, existing[i:]...)
	out = append(out, pending[j:]...)
	size := 0
	for i := range out {
		size += kvSizeApprox(&out[i])
	}
	return out, size
}

func (db *FlexDB) flushMemtableBulkInitial(m *memtable, x bool) (bool, error) {
	if !db.bulkInitialFastPathEligibleLocked(m) || db.tree == nil || db.tree.root != db.tree.leafHead ||
		!db.tree.root.isLeaf || db.tree.root.count != 1 ||
		db.tree.root.anchors[0] == nil || db.tree.root.anchors[0].key != "" ||
		db.tree.root.anchors[0].psize != 0 {
		return false, nil
	}

	tag := flexdbTagGenerate(true, 0)
	bulkPageCount := flexdbSparseIntervalCount
	if bulkPageCount < 1 {
		bulkPageCount = 1
	}
	allSmallInlineZeroVtyp := m.bulk.count > 0 && m.bulk.allSmallInlineZeroVtyp
	allValuesAliasKeys := allSmallInlineZeroVtyp && m.bulk.allValuesAliasKeys
	page := make([]KV, 0, 128)
	var pageBase HLC
	pageSmallInlineZeroVtyp := true
	pageValuesAliasKeys := allValuesAliasKeys
	pageSize := 0
	pageApproxSize := 0
	cacheOwnsPageOnFlush := false
	var nh memSparseIndexTreeHandler
	nh.node = db.tree.root
	nh.idx = db.tree.root.count

	flushPageItems := func(pageItems []KV, itemsBase HLC, itemsSize int, itemsApproxSize int, cacheOwnsItems bool, itemsValuesAliasKeys bool) error {
		if len(pageItems) == 0 {
			return nil
		}
		if itemsSize > slottedPageMaxSize {
			return fmt.Errorf("bulk initial flush built overlarge slotted page: size=%d max=%d count=%d firstKey=%q",
				itemsSize, slottedPageMaxSize, len(pageItems), pageItems[0].Key)
		}
		ff := db.ff
		ff.gc.writeBetweenStages = true
		ff.globalEpoch++
		if !ff.bm.blockFit(uint64(itemsSize)) {
			ff.bm.nextBlock(false)
		}
		loff := ff.Size()
		poff := ff.bm.offset()
		start := ff.bm.blkoff
		dst := ff.bm.buf[start:start]
		var buf []byte
		if itemsValuesAliasKeys {
			buf = slottedPageEncodeKnownSizeSmallInlineZeroVtypValueIsKey(dst, pageItems, itemsBase, itemsSize)
		} else if pageSmallInlineZeroVtyp {
			buf = slottedPageEncodeKnownSizeSmallInlineZeroVtyp(dst, pageItems, itemsBase, itemsSize)
		} else {
			buf = slottedPageEncodeKnownSize(dst, pageItems, itemsBase, itemsSize)
		}
		if len(buf) != itemsSize {
			return fmt.Errorf("bulk initial flush encoded size mismatch: got=%d want=%d count=%d firstKey=%q",
				len(buf), itemsSize, len(pageItems), pageItems[0].Key)
		}
		ff.bm.blkoff += uint64(itemsSize)
		ff.bm.updateBlkUsage(ff.bm.blkid, int32(itemsSize))
		if ff.bm.blkoff == FLEXSPACE_BLOCK_SIZE {
			ff.bm.nextBlock(false)
		}
		atomic.AddInt64(&ff.insertCount, 1)
		atomic.AddInt64(&ff.insertBytes, int64(itemsSize))
		if r := ff.tree.InsertWTagAppend(poff, uint32(itemsSize), tag); r != 0 {
			return fmt.Errorf("bulk initial flush tree append loff=%d poff=%d psize=%d firstKey=%q failed",
				loff, poff, itemsSize, pageItems[0].Key)
		}
		if !ff.omitRedoLog {
			ff.logWrite(flexOpTreeInsert, loff, poff, uint64(itemsSize))
			if tag != 0 {
				ff.logWrite(flexOpSetTag, loff, uint64(tag), 0)
			}
			if ff.logFull() {
				ff.Sync()
			}
		}
		var anchor *dbAnchor
		if loff == 0 {
			anchor = db.tree.root.anchors[0]
			anchor.psize = uint32(len(buf))
			anchor.unsorted = 0
			nh.node = db.tree.root
			nh.idx = db.tree.root.count
			nh.shift = 0
		} else {
			anchor = nh.handlerAppend(pageItems[0].Key, loff, uint32(len(buf)))
			if anchor == nil {
				return fmt.Errorf("bulk initial flush append anchor returned nil loff=%d psize=%d firstKey=%q",
					loff, len(buf), pageItems[0].Key)
			}
		}
		if anchor != nil && db.cache != nil {
			if cacheOwnsItems {
				db.cache.getPartition(anchor).installCleanEntryOwnedWithSize(anchor, pageItems, itemsBase, len(buf), itemsApproxSize)
			} else {
				db.cache.getPartition(anchor).installCleanEntryWithSize(anchor, pageItems, itemsBase, len(buf), itemsApproxSize)
			}
		}
		return nil
	}

	flushPage := func() error {
		if err := flushPageItems(page, pageBase, pageSize, pageApproxSize, cacheOwnsPageOnFlush, pageValuesAliasKeys); err != nil {
			return err
		}
		if cacheOwnsPageOnFlush {
			page = make([]KV, 0, 128)
		} else {
			page = page[:0]
		}
		pageSize = 0
		pageApproxSize = 0
		pageBase = 0
		pageSmallInlineZeroVtyp = true
		pageValuesAliasKeys = allValuesAliasKeys
		return nil
	}

	var err error
	consumeItem := func(item KV) bool {
		itemSmallInlineZeroVtyp := allSmallInlineZeroVtyp
		if item.isTombstone() {
			itemSmallInlineZeroVtyp = false
		} else if !allSmallInlineZeroVtyp {
			itemSmallInlineZeroVtyp = slottedKVSmallInlineZeroVtyp(item)
		}
		itemValuesAliasKeys := itemSmallInlineZeroVtyp && allValuesAliasKeys
		if len(page) == 0 {
			pageBase = item.Hlc
			pageSize = slottedPageHeaderSize + slottedPageCRCSize
			pageSmallInlineZeroVtyp = true
			pageValuesAliasKeys = itemValuesAliasKeys
		}
		if len(page) > 0 && len(page) >= bulkPageCount {
			if err = flushPage(); err != nil {
				return false
			}
			pageBase = item.Hlc
			pageSize = slottedPageHeaderSize + slottedPageCRCSize
			pageSmallInlineZeroVtyp = true
			pageValuesAliasKeys = itemValuesAliasKeys
		}
		itemSize := 0
		if itemValuesAliasKeys {
			itemSize = slottedKVEncodedSizeSmallInlineZeroVtypValueIsKey(item, pageBase)
		} else if itemSmallInlineZeroVtyp {
			itemSize = slottedKVEncodedSizeSmallInlineZeroVtypKnown(item, pageBase)
		} else {
			itemSize = slottedKVEncodedSize(item, pageBase)
		}
		if len(page) > 0 && item.Hlc < pageBase {
			newBase := item.Hlc
			newPageSize := 0
			if pageValuesAliasKeys {
				newPageSize = intervalCacheEntrySlottedKVsSizeSmallInlineZeroVtypValueIsKey(page, newBase)
			} else if pageSmallInlineZeroVtyp {
				newPageSize = intervalCacheEntrySlottedKVsSizeSmallInlineZeroVtyp(page, newBase)
			} else {
				newPageSize = intervalCacheEntrySlottedKVsSize(page, newBase)
			}
			if itemValuesAliasKeys {
				itemSize = slottedKVEncodedSizeSmallInlineZeroVtypValueIsKey(item, newBase)
			} else if itemSmallInlineZeroVtyp {
				itemSize = slottedKVEncodedSizeSmallInlineZeroVtypKnown(item, newBase)
			} else {
				itemSize = slottedKVEncodedSize(item, newBase)
			}
			if newPageSize+itemSize > slottedPageMaxSize {
				if err = flushPage(); err != nil {
					return false
				}
				pageBase = item.Hlc
				pageSize = slottedPageHeaderSize + slottedPageCRCSize
				pageSmallInlineZeroVtyp = true
				pageValuesAliasKeys = itemValuesAliasKeys
				if itemValuesAliasKeys {
					itemSize = slottedKVEncodedSizeSmallInlineZeroVtypValueIsKey(item, pageBase)
				} else if itemSmallInlineZeroVtyp {
					itemSize = slottedKVEncodedSizeSmallInlineZeroVtypKnown(item, pageBase)
				} else {
					itemSize = slottedKVEncodedSize(item, pageBase)
				}
			} else {
				pageBase = newBase
				pageSize = newPageSize
			}
		} else if len(page) > 0 && pageSize+itemSize > slottedPageMaxSize {
			if err = flushPage(); err != nil {
				return false
			}
			pageBase = item.Hlc
			pageSize = slottedPageHeaderSize + slottedPageCRCSize
			pageSmallInlineZeroVtyp = true
			pageValuesAliasKeys = itemValuesAliasKeys
			if itemValuesAliasKeys {
				itemSize = slottedKVEncodedSizeSmallInlineZeroVtypValueIsKey(item, pageBase)
			} else if itemSmallInlineZeroVtyp {
				itemSize = slottedKVEncodedSizeSmallInlineZeroVtypKnown(item, pageBase)
			} else {
				itemSize = slottedKVEncodedSize(item, pageBase)
			}
		}
		page = append(page, item)
		if !itemSmallInlineZeroVtyp {
			pageSmallInlineZeroVtyp = false
		}
		if !itemValuesAliasKeys {
			pageValuesAliasKeys = false
		}
		pageSize += itemSize
		if itemValuesAliasKeys {
			pageApproxSize += 24 + len(item.Key)
		} else {
			pageApproxSize += kvSizeApprox(&item)
		}
		return true
	}
	consumeAliasKey := func(key string, hlc HLC) bool {
		if len(page) == 0 {
			pageBase = hlc
			pageSize = slottedPageHeaderSize + slottedPageCRCSize
			pageSmallInlineZeroVtyp = true
			pageValuesAliasKeys = true
		}
		if len(page) > 0 && len(page) >= bulkPageCount {
			if err = flushPage(); err != nil {
				return false
			}
			pageBase = hlc
			pageSize = slottedPageHeaderSize + slottedPageCRCSize
			pageSmallInlineZeroVtyp = true
			pageValuesAliasKeys = true
		}
		itemSize := 4 + uvarintLen64(uint64(hlc-pageBase)) + len(key)
		if len(page) > 0 && hlc < pageBase {
			newBase := hlc
			newPageSize := intervalCacheEntrySlottedKVsSizeSmallInlineZeroVtypValueIsKey(page, newBase)
			itemSize = 4 + uvarintLen64(uint64(hlc-newBase)) + len(key)
			if newPageSize+itemSize > slottedPageMaxSize {
				if err = flushPage(); err != nil {
					return false
				}
				pageBase = hlc
				pageSize = slottedPageHeaderSize + slottedPageCRCSize
				pageSmallInlineZeroVtyp = true
				pageValuesAliasKeys = true
				itemSize = 4 + uvarintLen64(uint64(hlc-pageBase)) + len(key)
			} else {
				pageBase = newBase
				pageSize = newPageSize
			}
		} else if len(page) > 0 && pageSize+itemSize > slottedPageMaxSize {
			if err = flushPage(); err != nil {
				return false
			}
			pageBase = hlc
			pageSize = slottedPageHeaderSize + slottedPageCRCSize
			pageSmallInlineZeroVtyp = true
			pageValuesAliasKeys = true
			itemSize = 4 + uvarintLen64(uint64(hlc-pageBase)) + len(key)
		}
		page = append(page, valueIsKeyKV(key, hlc))
		pageSize += itemSize
		pageApproxSize += 24 + len(key)
		return true
	}
	if m.bulk.count > 0 {
		if m.bulk.sorted && !m.bulk.sortedHasDuplicates && allSmallInlineZeroVtyp {
			pageSmallInlineZeroVtyp = true
			for si := range m.bulk.segments {
				seg := &m.bulk.segments[si]
				for start, segLen := 0, seg.len(); start < segLen; {
					first := seg.kv(start)
					chunkBase := first.Hlc
					chunkSize := slottedPageHeaderSize + slottedPageCRCSize
					chunkApproxSize := 0
					end := start
					for end < segLen && end-start < bulkPageCount {
						item := seg.kv(end)
						if end > start && item.Hlc < chunkBase {
							break
						}
						itemSize := 0
						if allValuesAliasKeys {
							itemSize = slottedKVEncodedSizeSmallInlineZeroVtypValueIsKey(item, chunkBase)
						} else {
							itemSize = slottedKVEncodedSizeSmallInlineZeroVtypKnown(item, chunkBase)
						}
						if end > start && chunkSize+itemSize > slottedPageMaxSize {
							break
						}
						chunkSize += itemSize
						chunkApproxSize += kvSizeApprox(&item)
						end++
					}
					if end == start {
						item := first
						if allValuesAliasKeys {
							chunkSize += slottedKVEncodedSizeSmallInlineZeroVtypValueIsKey(item, chunkBase)
						} else {
							chunkSize += slottedKVEncodedSizeSmallInlineZeroVtypKnown(item, chunkBase)
						}
						chunkApproxSize += kvSizeApprox(&item)
						end++
					}
					var chunk []KV
					if len(seg.aliasKeys) > 0 {
						chunk = make([]KV, end-start)
						for i := range chunk {
							chunk[i] = seg.kv(start + i)
						}
					} else {
						chunk = seg.kvs[start:end:end]
					}
					if err = flushPageItems(chunk, chunkBase, chunkSize, chunkApproxSize, true, allValuesAliasKeys); err != nil {
						break
					}
					start = end
				}
				if err != nil {
					break
				}
			}
		} else if m.bulk.sorted {
			var best KV
			haveBest := false
			flushBest := func() bool {
				if !haveBest {
					return true
				}
				return consumeItem(best)
			}
			for si := range m.bulk.segments {
				seg := &m.bulk.segments[si]
				for ki, segLen := 0, seg.len(); ki < segLen; ki++ {
					item := seg.kv(ki)
					if !haveBest {
						best = item
						haveBest = true
						continue
					}
					if best.Key == item.Key {
						if item.Hlc >= best.Hlc {
							best = item
						}
						continue
					}
					if !flushBest() {
						break
					}
					best = item
				}
				if err != nil {
					break
				}
			}
			if err == nil && !flushBest() {
				// consumeItem records the real error in err.
			}
		} else {
			order := m.bulk.buildOrder()
			keys := m.bulk.keys
			cacheOwnsPageOnFlush = allValuesAliasKeys
			if fixedKeyLen := m.bulk.fixedKeyLen; fixedKeyLen > 0 {
				last := fixedKeyLen - 1
				for i := 0; i < len(order); {
					best := order[i]
					j := i + 1
					firstKey := keys[i]
					for j < len(order) && firstKey[last] == keys[j][last] && firstKey == keys[j] {
						cand := order[j]
						if m.bulk.hlc(cand) >= m.bulk.hlc(best) {
							best = cand
						}
						j++
					}
					if allValuesAliasKeys {
						if !consumeAliasKey(firstKey, m.bulk.hlc(best)) {
							break
						}
					} else if !consumeItem(m.bulk.kv(best)) {
						break
					}
					i = j
				}
			} else {
				for i := 0; i < len(order); {
					best := order[i]
					j := i + 1
					firstKey := keys[i]
					for j < len(order) && bulkIngestKeysEqual(firstKey, keys[j]) {
						cand := order[j]
						if m.bulk.hlc(cand) >= m.bulk.hlc(best) {
							best = cand
						}
						j++
					}
					if allValuesAliasKeys {
						if !consumeAliasKey(firstKey, m.bulk.hlc(best)) {
							break
						}
					} else if !consumeItem(m.bulk.kv(best)) {
						break
					}
					i = j
				}
			}
		}
	} else {
		m.ascend("", x, consumeItem)
	}
	if err != nil {
		return true, err
	}
	if err := flushPage(); err != nil {
		return true, err
	}
	m.bulk.reset()
	db.recomputeKeyCountsLocked()
	return true, nil
}

// syncDir opens the directory at path and fsyncs it so that newly
// created or renamed files have durable directory entries.
// syncDir syncs the directory at path and all its ancestor directories
// up to and including the root. This ensures that newly created files and
// subdirectories have durable directory entries at every level of the path.
func syncDir(fs vfs.FS, path string) error {
	for {
		dir, err := fs.OpenDir(path)
		if err != nil {
			return err
		}
		err = dir.Sync()
		dir.Close()
		if err != nil {
			return err
		}
		parent := filepath.Dir(path)
		if parent == path {
			break
		}
		if parent == "." {
			// Sync the root directory too.
			dir, err := fs.OpenDir(parent)
			if err != nil {
				return err
			}
			err = dir.Sync()
			dir.Close()
			return err
		}
		path = parent
	}
	return nil
}

// AllowReads transitions the database from its read-disabled load phase to
// general-purpose reads and writes. The first effective call flushes and syncs
// any pending batch load while reads are still disabled, which lets empty
// databases use the optimized direct bulk-to-FlexSpace path. For a reopened
// non-empty database, pre-AllowReads batches are kept as a sorted reload run
// and merged into the existing FlexSpace at this transition.
//
// Before AllowReads, the only supported data-loading sequence is:
//
//	b := db.NewBatch()
//	b.Set(key, value, vtyp) // or b.SetBytes(...)
//	b.Delete(key)
//	b.Commit(doFsync)
//
// Additional batches and explicit db.Sync calls are also allowed before
// AllowReads, but callers do not need to call Sync before AllowReads. All
// reads, transactions, single-key Put/Delete, DeleteRange, Clear, Merge,
// vacuum, and integrity operations require AllowReads first and will panic if
// used during the initial load phase.
//
// Idempotent. The second call is ignored.
func (db *FlexDB) AllowReads() {
	if db.allowReads.Load() {
		// already done
		return
	}

	// Must grab the write lock because the first AllowReads call is the
	// transition from read-disabled bulk loading into normal readable mode.
	db.lockMaint()
	defer db.topMutRW.Unlock()

	if db.allowReads.Load() {
		return
	}
	if err := db.writeLockHeldSyncCheckpoint(); err != nil {
		panicf("db.AllowReads(): %v", err)
	}
	db.allowReads.Store(true)
	db.startFlushWorkerLocked()
}

// flushVLOGBuf writes buffered VLOG appends to the file (no fsync).
func (db *FlexDB) flushVLOGBuf() error {
	if db.vlog == nil {
		return nil
	}
	// A batch commit's VLOG fsync may still be running (startSync): the
	// values it covers must be durable before anything pointing at them
	// is written.
	if err := db.vlog.waitSync(); err != nil {
		return err
	}
	return db.vlog.flushBuf()
}

// installVLOGOrderingHooks makes the memtable WAL and FlexSpace push buffered
// VLOG appends to the OS before they persist anything that may reference
// them. The hooks read db.vlog / db.ff at call time, so they survive VLOG
// vacuum and snapshot restore swapping those objects; reinstall after
// replacing db.ff.
func (db *FlexDB) installVLOGOrderingHooks() {
	db.mt.beforeWALWrite = db.flushVLOGBuf
	if db.ff != nil {
		db.ff.beforeSync = func() { panicOn(db.flushVLOGBuf()) }
	}
}
