package yogadb

import (
	"bufio"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"

	"github.com/glycerine/vfs"
)

func openSnapshotAwareDB(path string, cfg Config, fs vfs.FS) (db *FlexDB, err error) {
	lock, err := fs.Lock(fs.PathJoin(path, "FLEXDB.LOCK"))
	if err != nil {
		return nil, err
	}
	defer func() {
		if db == nil {
			lock.Close()
		}
	}()
	var st snapshotState
	err = readSnapshotMeta(fs, fs.PathJoin(path, snapshotStateName), &st)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if err == nil {
		if !validSnapshotID(st.ID) || st.WorkID != "" && !validSnapshotID(st.WorkID) {
			return nil, errors.New("invalid snapshot lifecycle ID")
		}
		switch st.Phase {
		case "installing", "importing":
			if err = finishSnapshotInstall(fs, path, &st, true); err != nil {
				return nil, err
			}
		case "exported", "applied":
			if st.Segments < 1 {
				return nil, errors.New("invalid snapshot receipt count")
			}
		case "validating":
			// A pre-decision import owns only its private scratch. Preserve the
			// recipient checkpoint and allow a new transfer after a crash.
			if err = fs.RemoveAll(st.workDir(path)); err != nil {
				return nil, err
			}
			st.Phase = "eligible"
			st.WorkID = ""
			if _, err = writeSnapshotMeta(fs, fs.PathJoin(path, snapshotStateName), st); err != nil {
				return nil, err
			}
		case "eligible", "active", "diverged":
		default:
			return nil, errors.New("unknown snapshot lifecycle phase")
		}
	}
	id, base, err := findSnapshotStamp(fs, path)
	if err != nil {
		return nil, err
	}
	active := st.Phase == "active"
	if (active || st.Phase == "eligible") && (id != st.ID || base != st.Base) {
		return nil, ErrSnapshotBaseMismatch
	}
	restore := id != "" && (st.ID != id || st.Phase == "eligible")
	engineFS := fs
	if active || restore {
		engineFS = frozenEngineFS{fs}
	}
	db, err = openFlexEngine(path, cfg, engineFS, active || restore)
	if err != nil {
		return nil, err
	}
	db.vfs = fs
	db.ff.vfs = fs
	db.ff.tree.fs = fs
	db.vlog.vfs = fs
	db.directoryLock = lock
	db.snapshotSegmentSize = defaultSnapshotSegmentSize
	db.snapState = st
	if active {
		var root snapshotRoot
		err = readSnapshotMeta(fs, fs.PathJoin(snapshotDir(path, id), "ROOT"), &root)
		if err == nil {
			_, err = openSnapshotStorage(db, st, root)
		}
		if err != nil {
			db.closeEngineFiles()
			return nil, err
		}
		db.hlc.ReceiveMessageWithHLC(root.Clock)
		db.totalPhysicalBase = root.Physical - db.sessionPhysicalBytes()
	} else if st.Phase == "exported" || st.Phase == "applied" {
		_ = fs.RemoveAll(st.workDir(path))
	}
	if restore {
		db.restoreID = id
		db.restoreFingerprint = base
	}
	return db, nil
}

// A copied, unmodified checkpoint may be queried, closed and reopened before
// ingest. Persist divergence before allowing an independent local mutation.
func (db *FlexDB) prepareSnapshotMutation() error {
	if db.snapshotFault != nil {
		return db.snapshotFault
	}
	if db.closed {
		return errors.New("database is closed")
	}
	if db.restoreID == "" {
		return nil
	}
	if err := db.reopenSnapshotFiles(false); err != nil {
		return err
	}
	if err := db.writeSnapshotState(snapshotState{Phase: "diverged", ID: db.restoreID, Base: db.restoreFingerprint}); err != nil {
		return err
	}
	db.restoreID = ""
	db.restoreFingerprint = ""
	return nil
}

// Route legacy engine opens through read-only OS/VFS descriptors until
// the checkpoint is released. All snapshot scratch lives on the original FS.
type frozenEngineFS struct{ vfs.FS }

// Some VFS implementations permit Truncate even on a read-only descriptor.
type frozenEngineFile struct{ vfs.File }

func (f frozenEngineFile) Write([]byte) (int, error)          { return 0, os.ErrPermission }
func (f frozenEngineFile) WriteAt([]byte, int64) (int, error) { return 0, os.ErrPermission }
func (f frozenEngineFile) Truncate(int64) error               { return os.ErrPermission }
func (f frozenEngineFile) Preallocate(int64, int64) error     { return os.ErrPermission }
func (f frozenEngineFile) Fd() uintptr                        { return vfs.InvalidFd }
func (f frozenEngineFS) Open(p string, opts ...vfs.OpenOption) (vfs.File, error) {
	fd, err := f.FS.Open(p, opts...)
	if err != nil {
		return nil, err
	}
	return frozenEngineFile{fd}, nil
}
func (f frozenEngineFS) OpenReadWrite(p string, _ vfs.DiskWriteCategory, opts ...vfs.OpenOption) (vfs.File, error) {
	return f.Open(p, opts...)
}
func (f frozenEngineFS) Create(string, vfs.DiskWriteCategory) (vfs.File, error) {
	return nil, os.ErrPermission
}
func (f frozenEngineFS) Remove(string) error         { return os.ErrPermission }
func (f frozenEngineFS) Rename(string, string) error { return os.ErrPermission }

func (db *FlexDB) reopenSnapshotFiles(readOnly bool) error {
	return db.bindSnapshotFiles(readOnly, true)
}
func (db *FlexDB) bindSnapshotFiles(readOnly, closeOld bool) error {
	if err := db.flushVLOGBuf(); err != nil {
		return err
	}
	targets := [...]*vfs.File{&db.ff.fdKV128blocks, &db.ff.tree.nodeFD, &db.ff.tree.metaFD, &db.ff.redoLogFD, &db.mt.memWalFD, &db.vlog.fd}
	var replacement [len(snapshotFiles)]vfs.File
	for i, name := range snapshotFiles {
		p := db.vfs.PathJoin(db.Path, name)
		var err error
		if readOnly {
			replacement[i], err = frozenEngineFS{db.vfs}.Open(p)
		} else {
			replacement[i], err = db.vfs.OpenReadWrite(p, vfs.WriteCategoryUnspecified)
		}
		if err != nil {
			for _, fd := range replacement[:i] {
				fd.Close()
			}
			return err
		}
	}
	var err error
	for i, t := range targets {
		old := *t
		*t = replacement[i]
		if closeOld {
			err = errors.Join(err, old.Close())
		}
	}
	db.mt.walWrote() // another MEMWAL file: nothing is known of it yet
	db.vlog.startMapping(db.vlog.fd)
	if err != nil {
		db.snapshotFault = err
	}
	return err
}
func (db *FlexDB) closeEngineFiles() error {
	var err error
	if db.snap != nil {
		err = db.snap.close()
	}
	db.vlog.dropMapping()
	return errors.Join(err, db.mt.memWalFD.Close(), db.vlog.fd.Close(), db.ff.fdKV128blocks.Close(), db.ff.redoLogFD.Close(), db.ff.tree.nodeFD.Close(), db.ff.tree.metaFD.Close())
}

func copySnapshotFile(fs vfs.FS, src, dst string) error {
	in, err := fs.Open(src)
	if err != nil {
		return err
	}
	out, err := fs.Create(dst, vfs.WriteCategoryUnspecified)
	if err != nil {
		in.Close()
		return err
	}
	_, err = io.Copy(out, in)
	return errors.Join(err, out.Sync(), out.Close(), in.Close())
}

func fileDigest(fs vfs.FS, p string) (string, error) {
	fd, err := fs.Open(p)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	_, err = io.Copy(h, fd)
	err = errors.Join(err, fd.Close())
	return hex.EncodeToString(h.Sum(nil)), err
}

type snapshotBuilder struct {
	stage   *FlexDB
	work    string
	groups  int64
	pending bool
	maxHLC  HLC
	buf     []byte
}

func newSnapshotBuilder(db *FlexDB, id, base, subdir string, sparse bool) (*snapshotBuilder, error) {
	fs := db.vfs
	work := fs.PathJoin(snapshotDir(db.Path, id), subdir)
	if err := fs.MkdirAll(work, 0700); err != nil {
		return nil, err
	}
	cfg := db.cfg
	cfg.AutoVacuumPct = 0
	cfg.PiggybackGC_on_SyncOrFlush = false
	cfg.DisableBackgroundFlush = true
	if sparse {
		var err error
		fs, err = newSnapshotStageFS(fs, base, work)
		if err != nil {
			return nil, err
		}
	} else {
		for _, name := range snapshotFiles {
			if err := copySnapshotFile(fs, fs.PathJoin(base, name), fs.PathJoin(work, name)); err != nil {
				return nil, err
			}
		}
	}
	if !sparse {
		tracking, err := newSnapshotDigestFS(fs, work)
		if err != nil {
			return nil, err
		}
		fs = tracking
	}
	stage, err := openFlexEngine(work, cfg, fs, true)
	if err != nil {
		if overlay, ok := fs.(*snapshotStageFS); ok {
			overlay.close()
		}
		if tracking, ok := fs.(*snapshotDigestFS); ok {
			tracking.close()
		}
		return nil, err
	}
	stage.allowReads.Store(true)
	return &snapshotBuilder{stage: stage, work: work, buf: make([]byte, 64<<10)}, nil
}
func (b *snapshotBuilder) close() error {
	if b.stage == nil {
		return nil
	}
	s := b.stage
	b.stage = nil
	err := s.closeEngineFiles()
	if tracking, ok := s.vfs.(*snapshotDigestFS); ok {
		err = errors.Join(err, tracking.close())
	}
	if overlay, ok := s.vfs.(*snapshotStageFS); ok {
		err = errors.Join(err, overlay.close())
	}
	return err
}
func (b *snapshotBuilder) apply(kv KV) error {
	db := b.stage
	prev, found := db.mt.put(kv, true)
	db.mt.empty.Store(false)
	if !found && db.ff.Size() != 0 && db.keyBloomMayExistLocked(kv.Key, true) {
		// May have a FlexSpace version: count optimistically, corrected at
		// flush (pending_keystate.go).
		db.deferKeyState(kv)
	} else {
		old := ksNotExists
		if found {
			old = kvToState(prev)
		}
		db.adjustKeyCounters(old, kvToState(kv))
	}
	db.rememberKeyBloomLocked(kv.Key)
	size := int64(len(kv.Key))
	if !kv.isTombstone() {
		size += int64(kv.Vptr.Length)
	}
	atomic.AddInt64(&db.LogicalBytesWritten, size)
	if db.mt.size.Load() >= 8<<20 {
		return db.writeLockHeldSyncCheckpoint()
	}
	return nil
}
func (b *snapshotBuilder) reset() error {
	// Outstanding source VPtrs keep their offsets across a logical reset.
	vl := b.stage.vlog
	b.stage.vlog = nil
	defer func() { b.stage.vlog = vl }()
	return b.stage.writeLockHeldDeleteAll()
}

// A nil stage is used to verify retries without changing an already applied DB.
func (b *snapshotBuilder) record(body []byte, values io.Reader, export *walExporter) error {
	switch body[0] {
	case snapCommit:
		if len(body) != 9 || int64(binary.LittleEndian.Uint64(body[1:])) != b.groups+1 {
			return errors.New("invalid snapshot WAL group sequence")
		}
		b.groups++
		b.pending = false
	case snapReset:
		if len(body) != 1 {
			return errors.New("invalid snapshot WAL reset")
		}
		b.pending = true
		if b.stage != nil {
			if err := b.reset(); err != nil {
				return err
			}
		}
	case snapPut:
		kv, err := parseSnapshotKV(body)
		if err != nil {
			return err
		}
		b.pending = true
		b.maxHLC = max(b.maxHLC, kv.Hlc)
		if kv.HasVPtr() {
			if export == nil && kv.Vptr.Offset != 0 {
				return errors.New("unexpected source VPtr in portable WAL")
			}
			if export != nil {
				// The caller's stream contains values, with no dependency on source offsets.
				portable := kv
				portable.Vptr.Offset = 0
				if _, err = export.Write(snapshotFrame(snapshotRecord(portable))); err != nil {
					return err
				}
				if _, err = validateSnapshotValue(values, export, kv.Vptr.Length, b.buf); err != nil {
					return err
				}
			} else {
				var w io.Writer = io.Discard
				if b.stage != nil {
					vl := b.stage.vlog
					kv.Vptr.Offset = uint64(vl.tail)
					w = io.NewOffsetWriter(vl.fd, vl.tail)
				}
				entryLen, err := validateSnapshotValue(values, w, kv.Vptr.Length, b.buf)
				if err != nil {
					return err
				}
				if b.stage != nil {
					b.stage.vlog.tail += entryLen
				}
			}
			if b.stage != nil {
				return b.apply(kv)
			}
			return nil
		}
		if b.stage != nil {
			if err = b.apply(kv); err != nil {
				return err
			}
		}
	default:
		return errors.New("unknown snapshot WAL operation")
	}
	if export != nil {
		_, err := export.Write(snapshotFrame(body))
		return err
	}
	return nil
}

func (b *snapshotBuilder) sourceRange(s *activeSnapshot, vl io.ReaderAt, w *walExporter, start, end, values int64) error {
	if tail := b.stage.vlog.tail - s.baseVlog; values > tail {
		dst := io.NewOffsetWriter(b.stage.vlog.fd, b.stage.vlog.tail)
		r := io.NewSectionReader(s.values, tail, values-tail)
		n, err := io.CopyBuffer(dst, r, b.buf)
		if err != nil {
			return err
		}
		if n != values-tail {
			return io.ErrUnexpectedEOF
		}
		b.stage.vlog.tail += n
	}
	// A covering Clear inside a transaction commits the reset immediately.
	// Look ahead to its commit marker before consuming a group's values so
	// superseded tentative puts (including their payloads) never leave the
	// source. The original bytes remain available to roll back a failed reset.
	section := io.NewSectionReader(s.changes, start, end-start)
	replay := bufio.NewReaderSize(section, 64<<10)
	scan := bufio.NewReaderSize(io.NewSectionReader(s.changes, start, end-start), 64<<10)
	var groupStart, effective, pos int64
	for pos < end-start {
		body, err := readSnapshotFrame(scan, snapshotRecordLimit)
		if err != nil {
			return err
		}
		if body[0] == snapReset {
			effective = pos
		}
		pos += int64(len(body)) + 8
		if body[0] != snapCommit {
			continue
		}
		if effective != groupStart {
			if _, err = section.Seek(effective, io.SeekStart); err != nil {
				return err
			}
			replay.Reset(section)
		}
		for effective < pos {
			body, err = readSnapshotFrame(replay, snapshotRecordLimit)
			if err != nil {
				return err
			}
			effective += int64(len(body)) + 8
			var payload io.Reader
			if body[0] == snapPut {
				kv, e := parseSnapshotKV(body)
				if e != nil {
					return e
				}
				if kv.HasVPtr() {
					payload = io.NewSectionReader(vl, int64(kv.Vptr.Offset), int64(kv.Vptr.Length)+vlogEntryHeaderSize)
				}
			}
			if err = b.record(body, payload, w); err != nil {
				return err
			}
		}
		groupStart = pos
	}
	if pos != end-start || groupStart != pos {
		return errors.New("unterminated private snapshot group")
	}
	if b.pending {
		return errors.New("unterminated snapshot change group")
	}
	return nil
}

func (b *snapshotBuilder) checkpoint(c walCut) error {
	if b.pending || b.groups != c.Groups || b.maxHLC > c.Clock {
		return errors.New("snapshot group count mismatch")
	}
	db := b.stage
	if _, big, small := db.liveCounts(); big != c.Big || small != c.Small {
		return fmt.Errorf("snapshot live count mismatch: have (%d,%d), expected (%d,%d)", big, small, c.Big, c.Small)
	}
	db.hlc.ReceiveMessageWithHLC(c.Clock)
	if err := db.writeLockHeldSyncCheckpoint(); err != nil {
		return err
	}
	return errors.Join(db.mt.memWalFD.Sync(), db.vlog.fd.Sync())
}

func exportPaths(path string, st snapshotState) []string {
	paths := make([]string, st.Segments)
	for i := range paths {
		paths[i] = filepath.Join(exportDir(path, st.ID), exportName(i))
	}
	return paths
}
func (db *FlexDB) reloadInstalled(st snapshotState, next *FlexDB) error {
	var err error
	if next == nil {
		next, err = openFlexEngine(db.Path, db.cfg, db.vfs, true)
	} else {
		// The builder already has the finished sparse anchors, block manager and
		// cache. Rebind them to the persistent names without rescanning the base.
		next.Path = db.Path
		next.vfs = db.vfs
		next.ff.Path = db.Path
		next.ff.vfs = db.vfs
		next.ff.tree.Path = db.Path
		next.ff.tree.fs = db.vfs
		next.vlog.vfs = db.vfs
		err = next.bindSnapshotFiles(false, false)
	}
	if err != nil {
		return err
	}
	if err = db.closeEngineFiles(); err != nil {
		next.closeEngineFiles()
		return err
	}
	db.ff, db.tree, db.cache, db.vlog = next.ff, next.tree, next.cache, next.vlog
	// The cache comes with what next left for its publishLower, which it
	// never ran: the views its interval splits held (holdView), which
	// would otherwise stay held, frozen as the build left them, for every
	// lock-free reader; and the anchors queued for publishLocs.
	db.heldViews = append(db.heldViews, next.heldViews...)
	next.heldViews = nil
	next.locMu.Lock()
	q := next.locQ
	next.locQ = nil
	next.locMu.Unlock()
	db.locMu.Lock()
	db.locQ = append(db.locQ, q...)
	db.locMu.Unlock()
	db.locGCGen = next.locGCGen
	db.installVLOGOrderingHooks()
	db.cache.db = db
	for i := range db.cache.partitions {
		db.cache.partitions[i].db = db
	}
	db.mt.snapshot = nil
	db.mt.clearData(true)
	db.mt.memWalFD = next.mt.memWalFD
	db.mt.walWrote() // another file: nothing is known of it yet
	db.mt.memWalTS = next.mt.memWalTS
	db.mt.memWalSeed.Store(next.mt.memWalSeed.Load())
	db.mt.memWalWriteOffset = memWalHeaderSize
	db.mt.memWalBuf = db.mt.memWalBuf[:0]
	db.keyBloom, db.keyBloomComplete = next.keyBloom, next.keyBloomComplete
	db.liveKeys.Store(next.liveKeys.Load())
	db.liveBigKeys.Store(next.liveBigKeys.Load())
	db.liveSmallKeys.Store(next.liveSmallKeys.Load())
	if st.Phase == "applied" {
		atomic.AddInt64(&db.LogicalBytesWritten, max(0, next.ff.tree.totalLogicalBytesWrit-db.totalLogicalBytesWrit()))
	}
	db.totalLogicalBase = next.ff.tree.totalLogicalBytesWrit - atomic.LoadInt64(&db.LogicalBytesWritten)
	db.totalPhysicalBase = next.ff.tree.totalPhysicalBytesWrit - db.sessionPhysicalBytes()
	db.hlc.ReceiveMessageWithHLC(next.hlc.Aload())
	db.flushSeq++
	db.snap = nil
	db.restoreID = ""
	db.restoreFingerprint = ""
	db.snapState = st
	return nil
}

func finishSnapshotInstall(fs vfs.FS, path string, st *snapshotState, recovery bool) error {
	dir := st.workDir(path)
	switch st.Phase {
	case "installing":
		if len(st.Files) != len(snapshotFiles) && len(st.Files) != 0 {
			return errors.New("invalid snapshot install inventory")
		}
		for i := range st.Files {
			name := snapshotFiles[i]
			src := fs.PathJoin(dir, "stage", name)
			dst := fs.PathJoin(path, name)
			_, err := fs.Stat(src)
			if errors.Is(err, os.ErrNotExist) {
				digest, err := snapshotInstallDigest(fs, dst)
				if err != nil {
					return err
				}
				if digest != st.Files[i] {
					return errors.New("snapshot install missing prepared file")
				}
				continue
			}
			if err != nil {
				return err
			}
			if recovery {
				h, err := snapshotInstallDigest(fs, src)
				if err != nil {
					return err
				}
				if h != st.Files[i] {
					return errors.New("staged snapshot checksum mismatch")
				}
			}
			if err = fs.Rename(src, dst); err != nil {
				return err
			}
		}
		if err := syncSnapshotDir(fs, path); err != nil {
			return err
		}
		if len(st.Files) > 0 {
			if err := syncSnapshotDir(fs, fs.PathJoin(dir, "stage")); err != nil {
				return err
			}
		}
		pending := fs.PathJoin(dir, "export")
		target := exportDir(path, st.ID)
		if _, err := fs.Stat(pending); err == nil {
			if err = fs.Rename(pending, target); err != nil {
				return err
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		} else if _, err = fs.Stat(target); err != nil {
			return err
		}
		st.Phase = "exported"
	case "importing":
		if err := installSnapshotRedo(fs, path, dir, st); err != nil {
			return err
		}
		st.Phase = "applied"
	}
	if err := syncSnapshotDir(fs, path); err != nil {
		return err
	}
	if err := syncSnapshotDir(fs, dir); err != nil {
		return err
	}
	st.Files = nil
	_, err := writeSnapshotMeta(fs, fs.PathJoin(path, snapshotStateName), st)
	return err
}

func (db *FlexDB) installSnapshot(st snapshotState, next *FlexDB) (err error) {
	if err := db.writeSnapshotState(st); err != nil {
		return err
	}
	st = db.snapState
	// From here recovery must finish the published decision before further IO.
	defer func() {
		if err != nil {
			db.snapshotFault = err
		}
	}()
	defer snapshotIOError(&err)
	if err := finishSnapshotInstall(db.vfs, db.Path, &st, false); err != nil {
		db.snapshotFault = err
		return err
	}
	if err := db.reloadInstalled(st, next); err != nil {
		db.snapshotFault = err
		return err
	}
	return nil
}

// endDBSnapshot is the body of SessionPerGoro.EndSnapshot.
func (db *FlexDB) endDBSnapshot() (absPaths []string, err error) {
	if !db.snapshotLifetime.TryLock() {
		return nil, ErrSnapshotEnding
	}
	defer db.snapshotLifetime.Unlock()
	var cleanupDir string
	var buildOnly bool
	defer func() {
		if cleanupDir == "" {
			return
		}
		if !buildOnly {
			_ = db.vfs.RemoveAll(cleanupDir)
			return
		}
		for _, name := range []string{"stage", "export"} {
			_ = db.vfs.RemoveAll(db.vfs.PathJoin(cleanupDir, name))
		}
	}()
	db.lockMaint()
	locked := true
	defer func() {
		if !locked {
			db.topMutRW.Lock()
		}
		s := db.snap
		if s != nil {
			if err != nil && s.ending && db.snapshotFault == nil && db.snapState.Phase == "active" {
				cleanupDir = s.dir
				buildOnly = true
			}
			s.releaseAdmission()
			s.ending = false
		}
		db.topMutRW.Unlock()
	}()
	defer snapshotIOError(&err)
	if db.closed || !db.allowReads.Load() {
		return nil, errors.New("EndSnapshot requires an open read-enabled database")
	}
	if db.snapshotFault != nil {
		return nil, db.snapshotFault
	}
	s := db.snap
	if s == nil {
		if db.snapState.Phase != "exported" {
			return nil, ErrNoSnapshot
		}
		paths := exportPaths(db.Path, db.snapState)
		for _, p := range paths {
			if _, err = db.vfs.Stat(p); err != nil {
				return nil, err
			}
		}
		return paths, nil
	}
	if err = db.forceSnapshot(); err != nil {
		return nil, err
	}
	s.ending = true
	r := s.root
	vl := db.vlog.fd
	st := s.state
	st.Phase = "installing"
	dir := db.vfs.PathJoin(s.dir, "export")
	// Rebuild a failed private export from its first byte. Caller-owned output is
	// published under a different name and is never reused.
	if err = db.vfs.RemoveAll(dir); err != nil {
		return nil, err
	}
	if err = db.vfs.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	w := &walExporter{fs: db.vfs, dir: dir, id: walIdentity{s.state.ID, s.state.Base}, limit: s.state.SegmentSize}
	defer w.close()
	var nextEngine *FlexDB
	if r.Groups != 0 || r.Values != 0 || r.Clock != st.StartClock {
		db.topMutRW.Unlock()
		locked = false
		b, e := newSnapshotBuilder(db, st.ID, db.Path, "stage", false)
		if e != nil {
			return nil, e
		}
		defer b.close()
		var pos int64
		for round := 0; ; round++ {
			if e = b.sourceRange(s, vl, w, pos, r.Changes, r.Values); e != nil {
				return nil, e
			}
			b.stage.totalPhysicalBase = r.Physical
			atomic.StoreInt64(&b.stage.LogicalBytesWritten, r.Logical-b.stage.totalLogicalBase)
			if e = b.checkpoint(walCut{r.Groups, r.Big, r.Small, r.Clock}); e != nil {
				return nil, e
			}
			st.Files, e = b.stage.vfs.(*snapshotDigestFS).digests(b.work)
			if e != nil {
				return nil, e
			}
			pos = r.Changes
			if locked {
				break
			}
			db.topMutRW.Lock()
			locked = true
			if err = db.forceSnapshot(); err != nil {
				return nil, err
			}
			next := s.root
			if next.Groups == r.Groups && next.Values == r.Values && next.Clock == r.Clock {
				r = next
				break
			}
			behind := max(next.Traffic-r.Traffic, next.Values-r.Values)
			r = next
			if behind <= 4<<20 {
				continue
			}
			// Once the initial stage exists, bound concurrent input to one more
			// window (and one indivisible operation). Readers continue normally.
			limit := r.Traffic + 4<<20
			if round >= 2 {
				limit = r.Traffic
			}
			s.advanceAdmission(limit)
			db.topMutRW.Unlock()
			locked = false
		}
		nextEngine = b.stage
		if e = b.close(); e != nil {
			return nil, e
		}
		if e = syncDir(db.vfs, b.work); e != nil {
			return nil, e
		}
	}
	if err = w.seal(true, walCut{r.Groups, r.Big, r.Small, r.Clock}); err != nil {
		return nil, err
	}
	if err = syncDir(db.vfs, dir); err != nil {
		return nil, err
	}
	st.Segments = w.count
	st.Digest = hex.EncodeToString(w.prev[:])
	s.releaseAdmission()
	if err = db.installSnapshot(st, nextEngine); err != nil {
		return nil, err
	}
	cleanupDir = s.dir
	return exportPaths(db.Path, st), nil
}

// injestSnapshotWAL is the body of SessionPerGoro.InjestSnapshotWAL.
func (db *FlexDB) injestSnapshotWAL(absPaths []string) (err error) {
	db.snapshotLifetime.Lock()
	defer db.snapshotLifetime.Unlock()
	var cleanupDir string
	defer func() {
		if cleanupDir != "" {
			_ = db.vfs.RemoveAll(cleanupDir)
		}
	}()
	db.lockMaint()
	defer db.topMutRW.Unlock()
	defer snapshotIOError(&err)
	if db.closed || !db.allowReads.Load() {
		return errors.New("InjestSnapshotWAL requires an open read-enabled database")
	}
	if db.snapshotFault != nil {
		return db.snapshotFault
	}
	if db.snap != nil {
		return ErrSnapshotActive
	}
	r := &walImportReader{fs: db.vfs, paths: absPaths}
	defer r.close()
	if err = r.open(); err != nil {
		return err
	}
	retry := db.snapState.AppliedID == r.id.ID
	if !retry && (db.restoreID != r.id.ID || db.restoreFingerprint != r.id.Base) {
		return ErrSnapshotBaseMismatch
	}
	b := &snapshotBuilder{buf: make([]byte, 64<<10)}
	var workID string
	if !retry {
		workID, err = freshSnapshotID()
		if err != nil {
			return err
		}
		if err = db.writeSnapshotState(snapshotState{Phase: "validating", ID: r.id.ID, Base: r.id.Base, WorkID: workID}); err != nil {
			return err
		}
		cleanupDir = snapshotDir(db.Path, workID)
		b, err = newSnapshotBuilder(db, workID, db.Path, "stage", true)
		if err != nil {
			return err
		}
		defer b.close()
	}
	for {
		body, e := readSnapshotFrame(r, snapshotRecordLimit)
		if e == io.EOF && r.finished {
			break
		}
		if e != nil {
			return e
		}
		if err = b.record(body, r, nil); err != nil {
			return err
		}
	}
	digest := hex.EncodeToString(r.prev[:])
	if b.pending || b.groups != r.cut.Groups || b.maxHLC > r.cut.Clock {
		return errors.New("incomplete snapshot WAL transaction")
	}
	if retry {
		if digest != db.snapState.AppliedDigest {
			return errors.New("snapshot WAL receipt digest mismatch")
		}
		return nil
	}
	if err = b.checkpoint(r.cut); err != nil {
		return err
	}
	st := snapshotState{Phase: "importing", WorkID: workID, ID: r.id.ID, Base: r.id.Base, Digest: digest, Segments: r.i}
	if err = b.stage.vfs.(*snapshotStageFS).prepare(&st); err != nil {
		return err
	}
	nextEngine := b.stage
	if err = b.close(); err != nil {
		return err
	}
	err = db.installSnapshot(st, nextEngine)
	if err != nil && db.snapshotFault != nil {
		cleanupDir = ""
	}
	return err
}
