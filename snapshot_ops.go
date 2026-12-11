package yogadb

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"sync/atomic"
)

const (
	snapPut byte = iota + 1
	snapReset
	snapCommit
	snapshotRecordLimit = MaxKeySize + 128
)

func snapshotRecord(kv KV) []byte {
	b := []byte{snapPut}
	b = binary.LittleEndian.AppendUint64(b, kv.Vptr.Length)
	b = binary.LittleEndian.AppendUint64(b, kv.Vptr.Offset)
	b = binary.LittleEndian.AppendUint64(b, uint64(kv.Hlc))
	b = binary.LittleEndian.AppendUint64(b, kv.Vtyp())
	b = binary.LittleEndian.AppendUint16(b, uint16(len(kv.Key)))
	b = append(b, kv.Key...)
	if !kv.HasVPtr() && !kv.isTombstone() {
		b = append(b, kv.Value...)
	}
	return b
}

func parseSnapshotKV(b []byte) (KV, error) {
	if len(b) < 35 || b[0] != snapPut {
		return KV{}, errors.New("invalid snapshot KV")
	}
	kv := KV{Vptr: VPtr{Length: binary.LittleEndian.Uint64(b[1:]), Offset: binary.LittleEndian.Uint64(b[9:])}, Hlc: HLC(binary.LittleEndian.Uint64(b[17:]))}
	typ := binary.LittleEndian.Uint64(b[25:])
	n := int(binary.LittleEndian.Uint16(b[33:]))
	if n == 0 || n > MaxKeySize || len(b) < 35+n {
		return KV{}, errors.New("invalid snapshot key length")
	}
	kv.Key = string(b[35 : 35+n])
	b = b[35+n:]
	switch {
	case kv.HasVPtr():
		if len(b) != 0 {
			return KV{}, errors.New("trailing large snapshot KV data")
		}
		if err := validateVPtrForRead(kv.Vptr); err != nil {
			return KV{}, err
		}
		if typ != 0 {
			kv.Value = make([]byte, 8)
			putUint64(kv.Value, typ)
		}
	case kv.isTombstone():
		if len(b) != 0 || typ != 0 {
			return KV{}, errors.New("invalid snapshot tombstone")
		}
	default:
		if uint64(len(b)) != kv.Vptr.Length || typ != kv.Vptr.Offset {
			return KV{}, errors.New("invalid snapshot inline value")
		}
		kv.Value = b
	}
	return kv, validateKV128RecordSize(kv)
}

func (s *activeSnapshot) recordAt(addr int64) (KV, error) {
	b, err := readSnapshotFrame(io.NewSectionReader(s.changes, addr-1, snapshotRecordLimit+8), snapshotRecordLimit)
	if err != nil {
		return KV{}, err
	}
	return parseSnapshotKV(b)
}

func (s *activeSnapshot) seek(key string, strict, reverse bool) (KV, bool, error) {
	e, ok, err := s.idx.seek(s.root.Address, key, strict, reverse)
	if !ok || err != nil {
		return KV{}, false, err
	}
	kv, err := s.recordAt(e.addr)
	if err == nil && kv.Key != e.key {
		err = errors.New("snapshot index key mismatch")
	}
	return kv, err == nil, err
}
func (s *activeSnapshot) mustSeek(key string, strict, reverse bool) (KV, bool) {
	kv, ok, err := s.seek(key, strict, reverse)
	if err != nil {
		iterIOPanic(err)
	}
	return kv, ok
}

func (db *FlexDB) snapshotLookup(key string) (KV, bool, error) {
	s := db.snap
	kv, ok, err := s.seek(key, false, false)
	if err != nil || ok && kv.Key == key {
		return kv, ok, err
	}
	if s.root.Hidden || db.ff.Size() == 0 {
		return KV{}, false, nil
	}
	return db.getPassthroughKV(key, true)
}

// Append directly from the caller buffer. Large values can span many
// segments without a second value-sized allocation.
func (db *FlexDB) snapshotAppendValue(value []byte, hlc HLC, old VPtr, force bool) (VPtr, error) {
	vl := db.vlog
	digest := blake3checksum32(value)
	if old.Length == uint64(len(value)) {
		previous, err := vl.readBlake3(old)
		if err != nil {
			return VPtr{}, err
		}
		if previous == digest {
			return old, nil
		}
	}
	if int64(len(value)) > math.MaxInt64-vlogEntryHeaderSize-vl.tail {
		return VPtr{}, errors.New("snapshot VLOG exceeds file address space")
	}
	_, stored, codec := vlogStore(nil, value, vl.codec)
	var hdr [vlogEntryHeaderSize]byte
	encodeVLOGHeader(hdr[:], len(value), stored, codec, hlc, digest)
	values := db.snap.values
	start, err := values.write(hdr[:])
	if err == nil {
		_, err = values.write(stored)
	}
	if err != nil {
		values.rewind(start)
		return VPtr{}, err
	}
	vp := VPtr{uint64(vl.tail), uint64(len(value))}
	written := int64(len(stored)) + vlogEntryHeaderSize
	vl.tail += written

	if force {
		err = values.sync()
	}
	return vp, err
}

func (db *FlexDB) appendSnapshotKV(key string, value []byte, typ uint64, del bool, hlc HLC, forceValue bool) error {
	if err := validateUserKey(key); err != nil {
		return err
	}
	old, found, err := db.snapshotLookup(key)
	if err != nil {
		return err
	}
	kv := KV{Key: key, Hlc: hlc, Vptr: VPtr{Offset: typ, Length: uint64(len(value))}, Value: value}
	if del {
		kv.Vptr = VPtr{Length: rawVlenTombstone}
		kv.Value = nil
	} else if len(value) > vlogInlineThreshold {
		var oldPtr VPtr
		if found && old.HasVPtr() {
			oldPtr = old.Vptr
		}
		kv.Vptr, err = db.snapshotAppendValue(value, hlc, oldPtr, forceValue)
		if err != nil {
			return err
		}
		kv.Value = nil
		if typ != 0 {
			kv.Value = make([]byte, 8)
			putUint64(kv.Value, typ)
		}
	}
	if err := validateKV128RecordSize(kv); err != nil {
		return err
	}
	s := db.snap
	off, err := s.changes.write(snapshotFrame(snapshotRecord(kv)))
	if err != nil {
		return err
	}
	root, err := s.idx.insert(s.root.Address, snapshotEntry{key, off + 1})
	if err != nil {
		return err
	}
	s.root.Address = root
	s.root.Traffic += int64(len(key) + len(value) + 128)
	db.mt.empty.Store(false)
	oldState := ksNotExists
	if found {
		oldState = kvToState(old)
	}
	db.adjustKeyCounters(oldState, kvToState(kv))
	db.noteAutoVacuumObsoleteKV(old, found, kv)
	atomic.AddInt64(&db.LogicalBytesWritten, int64(len(key)+len(value)))
	return nil
}

func (db *FlexDB) commitSnapshotGroup(force bool) error {
	s := db.snap
	group := s.root.Groups + 1
	if _, err := s.changes.write(snapshotFrame(binary.LittleEndian.AppendUint64([]byte{snapCommit}, uint64(group)))); err != nil {
		return err
	}
	s.root.Groups = group
	s.root.Changes = s.changes.length()
	if force {
		return db.forceSnapshot()
	}
	return nil
}

func (db *FlexDB) snapshotPut(key string, v []byte, typ uint64, del bool, hook func() error) (HLC, error) {
	if hook != nil {
		if err := hook(); err != nil {
			return 0, err
		}
	}
	old := db.snapshotSavepoint()
	h := db.hlc.CreateSendOrLocalEvent()
	err := db.appendSnapshotKV(key, v, typ, del, h, !db.cfg.OmitMemWalFsync)
	if err == nil && hook == nil {
		err = db.commitSnapshotGroup(false)
	}
	if err != nil {
		db.restoreSnapshotRoot(old)
		return 0, err
	}
	return h, nil
}

func (b *Batch) snapshotCommit(force, metrics bool) (HLCInterval, *Metrics, error) {
	db := b.db
	old := db.snapshotSavepoint()
	tail := db.vlog.tail
	b.materializeAliasKeys()
	h := db.hlc.CreateSendOrLocalEvent()
	for _, kv := range b.puts {
		if err := db.appendSnapshotKV(kv.Key, kv.Value, kv.Vptr.Offset, kv.isTombstone(), h, false); err != nil {
			db.restoreSnapshotRoot(old)
			return HLCInterval{}, nil, err
		}
	}
	if !force && !db.cfg.OmitMemWalFsync && db.vlog.tail != tail {
		if err := db.snap.values.sync(); err != nil {
			db.restoreSnapshotRoot(old)
			return HLCInterval{}, nil, err
		}
	}
	if err := db.commitSnapshotGroup(force); err != nil {
		db.restoreSnapshotRoot(old)
		return HLCInterval{}, nil, err
	}
	b.Reset()
	var m *Metrics
	if metrics {
		m = db.writeLockHeldSessionMetrics()
	}
	return HLCInterval{Begin: h, Endx: h + 1}, m, nil
}

func (db *FlexDB) snapshotClearAll() error {
	s := db.snap
	old := db.snapshotSavepoint()
	if _, err := s.changes.write(snapshotFrame([]byte{snapReset})); err != nil {
		s.changes.rewind(old.Changes)
		return err
	}
	s.root.Address = 0
	s.root.Hidden = true
	s.root.Traffic += 128
	db.tree = memSparseIndexTreeCreate()
	db.mt.empty.Store(true)
	db.mt.resetPendingKeyStatesLocked()
	db.liveBigKeys, db.liveSmallKeys, db.liveKeys = 0, 0, 0
	atomic.StoreInt64(&db.autoVacuumDeletedBytes, 0)
	atomic.StoreInt64(&db.autoVacuumVLOGDeletedBytes, 0)
	db.hlc.CreateSendOrLocalEvent()
	db.flushSeq++
	if err := db.commitSnapshotGroup(true); err != nil {
		db.restoreSnapshotRoot(old)
		return err
	}
	return nil
}

func (db *FlexDB) snapshotDeleteRange(hook func() error, large bool, lo, hi string, li, ri bool) (n int64, all bool, err error) {
	defer snapshotIOError(&err)
	it := Iter{db: db, x: true}
	defer it.Close()
	if large {
		it.SeekFirst()
		covers := !it.Valid() || deleteRangeInBounds(it.Key(), lo, hi, li, ri)
		if covers {
			it.SeekLast()
			covers = !it.Valid() || deleteRangeInBounds(it.Key(), lo, hi, li, ri)
		}
		if covers {
			return 0, true, db.snapshotClearAll()
		}
	}
	saved := db.snapshotSavepoint()
	ownGroup := hook == nil
	if ownGroup {
		hook = func() error { return nil }
	}
	defer func() {
		if err != nil {
			db.restoreSnapshotRoot(saved)
			n = 0
		}
	}()
	defer snapshotIOError(&err)
	it.Seek(lo)
	for it.Valid() {
		key := it.Key()
		if deleteRangePastEnd(key, hi, ri) {
			break
		}
		if deleteRangeInBounds(key, lo, hi, li, ri) && (large || !it.Large()) {
			if _, err := db.snapshotPut(key, nil, 0, true, hook); err != nil {
				return n, false, err
			}
			n++
		}
		it.Next()
	}
	if ownGroup && n > 0 {
		err = db.commitSnapshotGroup(false)
	}
	return n, false, err
}

// Raw merge cursor includes tombstones and gives the overlay precedence.
type snapshotMergeCursor struct {
	base   mergeCursor
	s      *activeSnapshot
	last   string
	cached KV
	have   bool
}

func (c *snapshotMergeCursor) peek() (KV, bool, error) {
	if c.have {
		return c.cached, true, nil
	}
	a, ok, err := c.s.seek(c.last, c.last != "", false)
	if err != nil {
		return KV{}, false, err
	}
	b, bok, err := c.base.peek()
	if err != nil {
		return KV{}, false, err
	}
	if bok && (!ok || b.Key <= a.Key) {
		if !ok || b.Key < a.Key {
			a = b
		}
		_, _, err = c.base.next()
		if err != nil {
			return KV{}, false, err
		}
		ok = true
	}
	c.cached, c.have = a, ok
	return a, ok, nil
}
func (c *snapshotMergeCursor) next() (KV, bool, error) {
	kv, ok, err := c.peek()
	if ok {
		c.last = kv.Key
		c.have = false
	}
	return kv, ok, err
}

func (db *FlexDB) snapshotMerge(src *FlexDB, c mergeCursor, opts MergeOptions) (*MergeStats, error) {
	saved := db.snapshotSavepoint()
	stats := &MergeStats{MaxMergedSourceHLC: src.hlc.Aload()}
	for {
		kv, ok, err := c.next()
		if err != nil {
			db.restoreSnapshotRoot(saved)
			return nil, err
		}
		if !ok {
			break
		}
		stats.SourceKeys++
		stats.MaxMergedSourceHLC = max(stats.MaxMergedSourceHLC, kv.Hlc)
		if kv.isTombstone() {
			stats.SourceTombstones++
		}
		old, found, err := db.snapshotLookup(kv.Key)
		if err != nil {
			db.restoreSnapshotRoot(saved)
			return nil, err
		}
		if found && !mergeSourceWinsConflict(old, kv, opts) {
			stats.DestinationWinners++
			continue
		}
		v := kv.Value
		if kv.HasVPtr() {
			v, _, _, err = src.resolveVPtr(kv, true)
		}
		if err == nil {
			err = db.appendSnapshotKV(kv.Key, v, kv.Vtyp(), kv.isTombstone(), kv.Hlc, false)
		}
		if err != nil {
			db.restoreSnapshotRoot(saved)
			return nil, err
		}
		stats.SourceWinners++
	}
	if stats.MaxMergedSourceHLC > 0 {
		db.hlc.ReceiveMessageWithHLC(stats.MaxMergedSourceHLC)
	}
	if err := db.commitSnapshotGroup(true); err != nil {
		db.restoreSnapshotRoot(saved)
		return nil, fmt.Errorf("snapshot merge: %w", err)
	}
	stats.ResultLiveBigKeys = db.liveBigKeys
	stats.ResultLiveSmallKeys = db.liveSmallKeys
	stats.ResultLiveKeys = db.liveKeys
	stats.MaxMergedResultHLC = db.hlc.Aload()
	return stats, nil
}

func (s *activeSnapshot) walk(key string, reverse bool, fn func(KV) bool) {
	strict := false
	for {
		kv, ok := s.mustSeek(key, strict, reverse)
		if !ok || !fn(kv) {
			return
		}
		key = kv.Key
		strict = true
	}
}

func (db *FlexDB) checkSnapshotOverlay() error {
	s := db.snap
	// Use a fresh page cache so this scan verifies the bytes on disk.
	checked := &activeSnapshot{root: s.root, changes: s.changes}
	checked.idx.pages = s.idx.pages
	cursor := snapshotMergeCursor{s: checked, base: newDBRawMergeCursor(db)}
	var big, small int64
	buf := make([]byte, 64<<10)
	for {
		kv, ok, err := cursor.next()
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		switch {
		case kv.isTombstone():
		case kv.HasVPtr():
			big++
			r := io.NewSectionReader(db.vlog.fd, int64(kv.Vptr.Offset), int64(kv.Vptr.Length)+vlogEntryHeaderSize)
			if _, err = validateSnapshotValue(r, io.Discard, kv.Vptr.Length, buf); err != nil {
				return err
			}
		default:
			small++
		}
	}
	if big != db.liveBigKeys || small != db.liveSmallKeys {
		return errors.New("snapshot key counts do not match the merged view")
	}
	return nil
}
