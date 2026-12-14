package yogadb

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync/atomic"

	"github.com/glycerine/vfs"
)

// Snapshot identifies the frozen checkpoint and the complete inventory to copy.
type Snapshot struct {
	ID    string
	Files []SnapshotFile
}

type SnapshotFile struct {
	AbsPath string
	Size    int64
}

var (
	ErrSnapshotActive       = errors.New("yogadb: snapshot active")
	ErrSnapshotEnding       = errors.New("yogadb: snapshot is ending")
	ErrNoSnapshot           = errors.New("yogadb: no snapshot")
	ErrSnapshotBaseMismatch = errors.New("yogadb: snapshot WAL does not match this checkpoint")
)

var snapshotFiles = [...]string{"FLEXSPACE.KV.SLOT_BLOCKS", "FLEXTREE.PAGES", "FLEXTREE.COMMIT", "FLEXSPACE.REDO.LOG", "FLEXDB.MEMWAL", "LARGE.VLOG"}

const snapshotStateName = "FLEXDB.SNAPSHOT.STATE"
const defaultSnapshotSegmentSize int64 = 256 << 20
const snapshotStampMagic = "YGSBASE1"

type snapshotState struct {
	StartClock               HLC
	AppliedID, AppliedDigest string
	WorkID                   string
	Phase                    string
	ID                       string
	SegmentSize              int64
	Segments                 int
	Digest                   string
	Base                     string
	Files                    []string
	RedoSize                 int64
	RedoDigest               string
	Sizes                    [6]int64
}

type snapshotRoot struct {
	Physical                                int64
	Traffic, AutoDeleted, AutoVLOG          int64
	ID                                      string
	Address, Pages, Values, Changes, Groups int64
	Hidden                                  bool
	Big, Small, Logical                     int64
	Clock                                   HLC
}

type activeSnapshot struct {
	valueLimit      int64
	resume          chan struct{}
	limit           int64
	state           snapshotState
	dir             string
	root            snapshotRoot
	durable         snapshotRoot
	idx             snapshotIndex
	changes, values *snapshotStream
	baseTree        *memSparseIndexTree
	baseVlog        int64
	claimed, ending bool
}

func snapshotDir(path, id string) string { return filepath.Join(path, ".yoga-snapshot-"+id) }
func (st snapshotState) workDir(path string) string {
	id := st.WorkID
	if id == "" {
		id = st.ID
	}
	return snapshotDir(path, id)
}
func freshSnapshotID() (string, error) {
	var nonce [16]byte
	_, err := rand.Read(nonce[:])
	return hex.EncodeToString(nonce[:]), err
}
func exportDir(path, id string) string { return filepath.Join(path, "YOGA-SNAPSHOT-WAL-"+id) }
func exportName(n int) string          { return fmt.Sprintf("%016x.snapwal", n) }
func validSnapshotID(id string) bool {
	if len(id) != 32 {
		return false
	}
	_, err := hex.DecodeString(id)
	return err == nil
}

func syncSnapshotDir(fs vfs.FS, dir string) error {
	fd, err := fs.OpenDir(dir)
	if err != nil {
		return err
	}
	return errors.Join(fd.Sync(), fd.Close())
}

func readSnapshotMeta(fs vfs.FS, path string, dst any) error {
	fd, err := fs.Open(path)
	if err != nil {
		return err
	}
	defer fd.Close()
	b, err := readSnapshotFrame(fd, 64<<10)
	if err != nil {
		return err
	}
	var extra [1]byte
	if n, e := fd.Read(extra[:]); n != 0 || e != io.EOF {
		return fmt.Errorf("snapshot metadata trailing bytes: %s", path)
	}
	if len(b) < 8 || string(b[:8]) != "YOGACTL1" {
		return errors.New("unsupported snapshot control version")
	}
	return json.Unmarshal(b[8:], dst)
}

// The boolean means the rename was attempted. An uncertain directory sync
// after publication requires resolving state on reopen before further writes.
func writeSnapshotMeta(fs vfs.FS, path string, src any) (bool, error) {
	b, err := json.Marshal(src)
	if err != nil {
		return false, err
	}
	tmp := path + ".tmp"
	fd, err := fs.Create(tmp, vfs.WriteCategoryUnspecified)
	if err != nil {
		return false, err
	}
	b = snapshotFrame(append([]byte("YOGACTL1"), b...))
	n, err := fd.Write(b)
	if err == nil && n != len(b) {
		err = io.ErrShortWrite
	}
	if err == nil {
		err = fd.Sync()
	}
	if err = errors.Join(err, fd.Close()); err != nil {
		return false, err
	}
	if err = fs.Rename(tmp, path); err != nil {
		return true, err
	}
	return true, syncSnapshotDir(fs, fs.PathDir(path))
}

func snapshotInventory(fs vfs.FS, path, id string) (Snapshot, error) {
	info := Snapshot{ID: id}
	for _, name := range snapshotFiles {
		p := fs.PathJoin(path, name)
		fi, err := fs.Stat(p)
		if err != nil {
			return Snapshot{}, err
		}
		info.Files = append(info.Files, SnapshotFile{p, fi.Size()})
	}
	return info, nil
}

func snapshotFingerprint(fs vfs.FS, path string, meta []byte) ([32]byte, error) {
	h := sha256.New()
	h.Write(meta)
	fd, err := fs.Open(fs.PathJoin(path, "FLEXDB.MEMWAL"))
	if err != nil {
		return [32]byte{}, err
	}
	var hdr [memWalHeaderSize]byte
	err = readAtFull(fd, hdr[:], 0, "snapshot base WAL")
	if err = errors.Join(err, fd.Close()); err != nil {
		return [32]byte{}, err
	}
	h.Write(hdr[:])
	info, err := snapshotInventory(fs, path, "")
	if err != nil {
		return [32]byte{}, err
	}
	for _, f := range info.Files {
		h.Write([]byte(filepath.Base(f.AbsPath)))
		h.Write(binary.LittleEndian.AppendUint64(nil, uint64(f.Size)))
	}
	var digest [32]byte
	copy(digest[:], h.Sum(nil))
	return digest, nil
}

// Reserve the next commit-ring slot without changing the ordinary checkpoint.
// The normal commit scanner ignores records with this magic.
func (db *FlexDB) stampSnapshot(id string) (string, error) {
	t := db.ff.tree
	off := t.metaNextOff - cowMetaSize
	if off < 0 {
		return "", errors.New("missing CoW checkpoint")
	}
	var meta [cowMetaSize]byte
	if err := readAtFull(t.metaFD, meta[:], off, "snapshot commit"); err != nil {
		return "", err
	}
	next := t.metaNextOff
	if next+cowMetaSize > t.metaFileCap {
		next = 0
	}
	if next == off {
		next = off + cowMetaSize
		t.metaFileCap = next + cowMetaSize
	}
	// MemFS preallocation can be a no-op. Extend before binding the file sizes.
	fi, err := t.metaFD.Stat()
	if err != nil {
		return "", err
	}
	if fi.Size() < next+cowMetaSize {
		if err = t.metaFD.Truncate(next + cowMetaSize); err != nil {
			return "", err
		}
	}
	digest, err := snapshotFingerprint(db.vfs, db.Path, meta[:])
	if err != nil {
		return "", err
	}
	var stamp [cowMetaSize]byte
	copy(stamp[:8], snapshotStampMagic)
	copy(stamp[8:40], id)
	copy(stamp[40:72], digest[:])
	binary.LittleEndian.PutUint32(stamp[124:], crc32.Checksum(stamp[:124], crc32cTable))
	if err := writeAtFull(t.metaFD, stamp[:], next, "snapshot stamp"); err != nil {
		return "", err
	}
	return hex.EncodeToString(digest[:]), t.metaFD.Sync()
}

func findSnapshotStamp(fs vfs.FS, path string) (id, base string, err error) {
	fd, err := fs.Open(fs.PathJoin(path, "FLEXTREE.COMMIT"))
	if errors.Is(err, os.ErrNotExist) {
		return "", "", nil
	}
	if err != nil {
		return "", "", err
	}
	defer fd.Close()
	fi, err := fd.Stat()
	if err != nil {
		return "", "", err
	}
	// A normal commit ring is 64 KiB. Read in blocks to avoid one syscall per slot.
	var selected, stamp [cowMetaSize]byte
	var version uint64
	var block [16 << 10]byte
	var latestOff int64 = -1
	for off := int64(0); off < fi.Size(); {
		n := min(int64(len(block)), fi.Size()-off)
		if err := readAtFull(fd, block[:n], off, "snapshot commit ring"); err != nil {
			return "", "", err
		}
		for i := int64(0); i+cowMetaSize <= n; i += cowMetaSize {
			slot := (*[cowMetaSize]byte)(block[i : i+cowMetaSize])
			if string(slot[:8]) == cowMetaMagic {
				m, e := decodeCowMeta(slot)
				if e == nil && (latestOff < 0 || m.Version > version) {
					version = m.Version
					latestOff = off + i
					selected = *slot
				}
			}
		}
		off += n
	}
	if latestOff < 0 {
		return "", "", nil
	}
	next := latestOff + cowMetaSize
	if next+cowMetaSize > fi.Size() {
		next = 0
	}
	if err := readAtFull(fd, stamp[:], next, "snapshot stamp"); err != nil {
		return "", "", err
	}
	if string(stamp[:8]) != snapshotStampMagic {
		return "", "", nil
	}
	if crc32.Checksum(stamp[:124], crc32cTable) != binary.LittleEndian.Uint32(stamp[124:]) {
		return "", "", errors.New("corrupt snapshot stamp")
	}
	id = string(stamp[8:40])
	if !validSnapshotID(id) {
		return "", "", errors.New("invalid snapshot stamp ID")
	}
	digest, err := snapshotFingerprint(fs, path, selected[:])
	if err != nil {
		return "", "", err
	}
	if !bytes.Equal(stamp[40:72], digest[:]) {
		return "", "", nil
	}
	return id, hex.EncodeToString(digest[:]), nil
}

func snapshotIOError(errp *error) {
	if r := recover(); r != nil {
		switch e := r.(type) {
		case iterIOErr:
			*errp = e.err
		case error:
			*errp = e
		case string:
			*errp = fmt.Errorf("snapshot engine: %s", e)
		default:
			panic(r)
		}
	}
}

func openSnapshotStorage(db *FlexDB, state snapshotState, root snapshotRoot) (*activeSnapshot, error) {
	// Snapshot machinery reads and wraps db.vlog.fd and db.vlog.tail directly.
	if err := db.flushVLOGBuf(); err != nil {
		return nil, err
	}
	if root.ID != state.ID || !validSnapshotID(state.ID) || state.SegmentSize <= 0 || state.SegmentSize > 1<<32 || root.Address < 0 || root.Address > root.Pages || root.Changes < 0 || root.Values < 0 || root.Pages < 0 || root.Groups < 0 || root.Big < 0 || root.Small < 0 {
		return nil, errors.New("invalid snapshot storage descriptor")
	}
	s := &activeSnapshot{state: state, dir: snapshotDir(db.Path, state.ID), baseTree: db.tree, baseVlog: db.vlog.tail, root: root, durable: root}
	stream := func(name string, n int64) *snapshotStream {
		return &snapshotStream{metrics: &db.snapshotIO, fs: db.vfs, dir: s.dir, id: state.ID, name: name, segmentSize: state.SegmentSize, end: n}
	}
	s.idx.pages = stream("index", root.Pages)
	s.values = stream("values", root.Values)
	s.changes = stream("changes", root.Changes)
	for _, f := range []*snapshotStream{s.idx.pages, s.values, s.changes} {
		if err := f.verify(); err != nil {
			return nil, err
		}
	}
	if root.Address != 0 {
		if _, err := s.idx.load(root.Address); err != nil {
			return nil, err
		}
	}
	if root.Values > math.MaxInt64-s.baseVlog {
		return nil, errors.New("snapshot VLOG overflow")
	}
	db.vlog.fd = &snapshotValueFile{db.vlog.fd, s.baseVlog, s.values}
	db.vlog.tail += root.Values
	db.snap = s
	db.mt.snapshot = s
	db.restoreSnapshotRoot(root)
	return s, nil
}

func (db *FlexDB) restoreSnapshotRoot(r snapshotRoot) {
	s := db.snap
	s.root = r
	s.changes.rewind(r.Changes)
	db.mt.empty.Store(r.Address == 0)
	if r.Hidden {
		db.tree = memSparseIndexTreeCreate()
	} else {
		db.tree = s.baseTree
	}
	db.mt.resetPendingKeyStatesLocked() // the counters below are exact
	db.liveBigKeys.Store(r.Big)
	db.liveSmallKeys.Store(r.Small)
	db.liveKeys.Store(r.Big + r.Small)
	atomic.StoreInt64(&db.LogicalBytesWritten, r.Logical-db.totalLogicalBase)
	atomic.StoreInt64(&db.autoVacuumDeletedBytes, r.AutoDeleted)
	atomic.StoreInt64(&db.autoVacuumVLOGDeletedBytes, r.AutoVLOG)
}

func (s *activeSnapshot) close() error {
	return errors.Join(s.idx.pages.close(), s.changes.close(), s.values.close())
}

// snapshotRootNow is the root that forceSnapshot would publish now.
// Caller holds the exclusive lock, or holds flushMu and has stopped the
// writers: in snapshot mode every write takes the exclusive lock.
func (db *FlexDB) snapshotRootNow() snapshotRoot {
	s := db.snap
	r := s.root
	r.Pages = s.idx.pages.length()
	r.Changes = s.changes.length()
	r.Values = s.values.length()
	r.Big = db.liveBigKeys.Load()
	r.Small = db.liveSmallKeys.Load()
	r.Clock = db.hlc.Aload()
	r.Physical = db.totalPhysicalBytesWrit()
	r.Logical = db.totalLogicalBytesWrit()
	r.AutoDeleted = atomic.LoadInt64(&db.autoVacuumDeletedBytes)
	r.AutoVLOG = atomic.LoadInt64(&db.autoVacuumVLOGDeletedBytes)
	return r
}

func (db *FlexDB) forceSnapshot() error {
	if db.snapshotFault != nil {
		return db.snapshotFault
	}
	s := db.snap
	r := db.snapshotRootNow()
	if r == s.durable {
		return nil
	}
	for _, f := range []*snapshotStream{s.values, s.changes, s.idx.pages} {
		if err := f.sync(); err != nil {
			return err
		}
	}
	if err := syncSnapshotDir(db.vfs, s.dir); err != nil {
		return err
	}
	pub, err := writeSnapshotMeta(db.vfs, filepath.Join(s.dir, "ROOT"), r)
	if err != nil {
		if pub {
			db.snapshotFault = err
		}
		return err
	}
	s.root = r
	s.durable = r
	return nil
}

func (db *FlexDB) snapshotSavepoint() snapshotRoot {
	r := db.snap.root
	r.Big = db.liveBigKeys.Load()
	r.Small = db.liveSmallKeys.Load()
	r.Physical = db.totalPhysicalBytesWrit()
	r.Logical = db.totalLogicalBytesWrit()
	r.AutoDeleted = atomic.LoadInt64(&db.autoVacuumDeletedBytes)
	r.AutoVLOG = atomic.LoadInt64(&db.autoVacuumVLOGDeletedBytes)
	r.Changes = db.snap.changes.length()
	return r
}

func (db *FlexDB) writeSnapshotState(st snapshotState) error {
	st.AppliedID, st.AppliedDigest = db.snapState.AppliedID, db.snapState.AppliedDigest
	if st.Phase == "importing" {
		st.AppliedID, st.AppliedDigest = st.ID, st.Digest
	}
	pub, err := writeSnapshotMeta(db.vfs, filepath.Join(db.Path, snapshotStateName), st)
	if err != nil {
		if pub {
			db.snapshotFault = err
		}
		return err
	}
	db.snapState = st
	return nil
}

// BeginSnapshot returns a caller-owned inventory of files frozen at one durable
// checkpoint. EndSnapshot releases the freeze after the caller has copied them.
func (db *FlexDB) BeginSnapshot() (info Snapshot, err error) {
	db.lockMaint()
	defer db.topMutRW.Unlock()
	defer snapshotIOError(&err)
	if db.closed || !db.allowReads.Load() {
		return info, errors.New("BeginSnapshot requires an open read-enabled database")
	}
	if db.snapshotFault != nil {
		return info, db.snapshotFault
	}
	if s := db.snap; s != nil {
		if s.ending {
			return info, ErrSnapshotEnding
		}
		if s.claimed {
			return info, ErrSnapshotActive
		}
		info, err = snapshotInventory(db.vfs, db.Path, s.state.ID)
		if err == nil {
			s.claimed = true
		}
		return
	}
	if err = db.prepareSnapshotMutation(); err != nil {
		return
	}
	old := db.cfg.PiggybackGC_on_SyncOrFlush
	db.cfg.PiggybackGC_on_SyncOrFlush = false
	func() {
		defer func() { db.cfg.PiggybackGC_on_SyncOrFlush = old }()
		defer snapshotIOError(&err)
		err = db.writeLockHeldSyncCheckpoint()
	}()
	if err != nil {
		db.snapshotFault = err
		return
	}
	if err = errors.Join(db.mt.memWalFD.Sync(), db.ff.fdKV128blocks.Sync(), db.ff.redoLogFD.Sync(), db.vlog.fd.Sync()); err != nil {
		db.snapshotFault = err
		return
	}
	id, err := freshSnapshotID()
	if err != nil {
		return Snapshot{}, err
	}
	base, err := db.stampSnapshot(id)
	if err != nil {
		return info, err
	}
	info, err = snapshotInventory(db.vfs, db.Path, id)
	if err != nil {
		return Snapshot{}, err
	}
	st := snapshotState{Phase: "active", StartClock: db.hlc.Aload(), ID: id, Base: base, SegmentSize: db.snapshotSegmentSize}
	dir := snapshotDir(db.Path, id)
	if err = db.vfs.MkdirAll(dir, 0700); err != nil {
		return Snapshot{}, err
	}
	_, liveBig, liveSmall := db.liveCounts()
	r := snapshotRoot{Physical: db.totalPhysicalBytesWrit(), AutoDeleted: atomic.LoadInt64(&db.autoVacuumDeletedBytes), AutoVLOG: atomic.LoadInt64(&db.autoVacuumVLOGDeletedBytes), ID: id, Big: liveBig, Small: liveSmall, Logical: db.totalLogicalBytesWrit(), Clock: db.hlc.Aload()}
	if _, err = writeSnapshotMeta(db.vfs, filepath.Join(dir, "ROOT"), r); err != nil {
		return Snapshot{}, err
	}
	if err = db.writeSnapshotState(st); err != nil {
		return Snapshot{}, err
	}
	if err = db.reopenSnapshotFiles(true); err != nil {
		db.snapshotFault = err
		return Snapshot{}, err
	}
	s, err := openSnapshotStorage(db, st, r)
	if err != nil {
		db.snapshotFault = err
		return Snapshot{}, err
	}
	s.claimed = true
	return info, nil
}

// Apply backpressure only while End is catching up. Never suspend a transaction
// inside its critical section. Every awakened writer rechecks the next window.
func (db *FlexDB) lockSnapshotWriter() {
	db.topMutRW.Lock()
	for {
		s := db.snap
		if s == nil || s.resume == nil || !s.admissionFull() {
			return
		}
		resume := s.resume
		db.topMutRW.Unlock()
		<-resume
		db.topMutRW.Lock()
	}
}
func (s *activeSnapshot) releaseAdmission() {
	if s.resume != nil {
		close(s.resume)
		s.resume = nil
	}
}
func (s *activeSnapshot) admissionFull() bool {
	return s.root.Traffic >= s.limit || s.values.length() >= s.valueLimit
}
func (s *activeSnapshot) advanceAdmission(limit int64) {
	s.valueLimit = s.values.length() + 4<<20
	s.releaseAdmission()
	s.limit = limit
	s.resume = make(chan struct{})
}
