package yogadb

import (
	"runtime"
	"sync"
	"sync/atomic"
)

// A scan reads values in key order. When they were written in the same
// order (a sequential load, or after VacuumVLOG) they sit together in the
// VLOG, and vlogReadahead serves them from large reads. When they were
// written in random key order they are scattered, and each is a read of
// its own: a scan of a million such values spends most of its time in a
// million reads, one after another. vlogScatter reads the values of the
// keys ahead of the scan instead, in chunks, on the database's long-lived
// VLOG readers (vlogReaderPool), which also check and decode them; the
// scan waits only for the chunk that has the value it wants, while the
// readers go on with the chunks after it. A chunk no reader has started
// when the scan needs it, the scan reads itself: waking a reader takes
// longer than reading a chunk.

const (
	// vlogScatterMin is the fewest values worth reading ahead; a scan
	// with fewer ahead reads them one at a time.
	vlogScatterMin = 16
	// vlogScatterFirstChunk and vlogScatterChunk are how many values the
	// first chunk of a batch, and each later one, has. The first is small
	// so that the scan waits little before it can go on.
	vlogScatterFirstChunk = 8
	vlogScatterChunk      = 32
	// vlogScatterMaxBatch is the most values a batch has: the rows of the
	// prefetch spans (iterPreFetchKeyCount), and as many again of a
	// merged scan's memtable rows among them.
	vlogScatterMaxBatch = 2 * iterPreFetchKeyCount
	// vlogScatterMaxChunks is the most chunks a batch is split into.
	vlogScatterMaxChunks = 1 + (vlogScatterMaxBatch-vlogScatterFirstChunk+vlogScatterChunk-1)/vlogScatterChunk
	// vlogScatterMaxReaders is the most long-lived readers a database has.
	vlogScatterMaxReaders = 8
	// vlogScatterMaxValue is the largest value read ahead this way; a
	// larger one is read on its own.
	vlogScatterMaxValue = 64 << 10
	// vlogScatterMisses is how many values in a row must have been out of
	// place for the readahead (not next to the one before) before a scan
	// reads ahead in parallel: one jump, between two runs that are each in
	// order, is no reason to.
	vlogScatterMisses = 2
	// vlogScatterSkip is how far past the next index take looks for a
	// value: a scan that does not fetch every row's value moves past the
	// others.
	vlogScatterSkip = 64
)

// vlogReaderPool is a database's long-lived VLOG readers. They are started
// when a scan first needs them, and stopped by Close.
type vlogReaderPool struct {
	jobs chan vlogScatterJob
	wg   sync.WaitGroup
}

// vlogScatterJob is one chunk of a batch to read.
type vlogScatterJob struct {
	s *vlogScatter
	c int
}

func newVLOGReaderPool(n int) *vlogReaderPool {
	p := &vlogReaderPool{jobs: make(chan vlogScatterJob, n*vlogScatterMaxChunks)}
	p.wg.Add(n)
	for range n {
		go func() {
			defer p.wg.Done()
			for j := range p.jobs {
				if j.s.claim(j.c) {
					j.s.readChunk(j.c)
				}
			}
		}()
	}
	return p
}

// stop returns once every job sent has been done.
func (p *vlogReaderPool) stop() {
	close(p.jobs)
	p.wg.Wait()
}

// vlogReaders returns the database's VLOG readers, starting them the first
// time; nil once the database is closing (the caller then reads on its own
// goroutine).
func (db *FlexDB) vlogReaders() *vlogReaderPool {
	db.vlogReadersMu.Lock()
	defer db.vlogReadersMu.Unlock()
	if db.vlogReadersStopped {
		return nil
	}
	if db.vlogReaderPool == nil {
		db.vlogReaderPool = newVLOGReaderPool(max(1, min(runtime.GOMAXPROCS(0), vlogScatterMaxReaders)))
	}
	return db.vlogReaderPool
}

// stopVLOGReaders stops the readers, after the chunks they were given.
func (db *FlexDB) stopVLOGReaders() {
	db.vlogReadersMu.Lock()
	p := db.vlogReaderPool
	db.vlogReaderPool, db.vlogReadersStopped = nil, true
	db.vlogReadersMu.Unlock()
	if p != nil {
		p.stop()
	}
}

// vlogScatterChunkBufs is one chunk's buffers, and its signal of being
// read.
type vlogScatterChunkBufs struct {
	arena   []byte // decoded values
	scratch []byte // one raw entry
	// claimed is set by whoever reads the chunk (a reader or the scan),
	// or cancels it; that one then marks it done.
	claimed atomic.Bool
	done    sync.WaitGroup
}

// vlogScatter holds a batch of values read ahead for an iterator. Only the
// iterator uses it, apart from the readers filling in its chunks: a chunk's
// results are read only after waiting for it. One per iterator.
type vlogScatter struct {
	vl     *valueLog
	gen    int64 // valueLog.gen the batch was read from
	limit  int64 // end of the VLOG bytes written, when the batch was made
	vps    []VPtr
	chunk  []uint8 // vals[i] is chunks[chunk[i]].arena[start[i]:end[i]]
	start  []int32
	end    []int32
	elen   []int32 // entry i's length in the VLOG (header and stored bytes)
	errs   []error
	next   int // the next index expected
	n      int // batch size; 0 when there is none
	nchunk int
	waited int // chunks [0, waited) are known to have been read
	lo     [vlogScatterMaxChunks + 1]int32
	chunks [vlogScatterMaxChunks]vlogScatterChunkBufs

	// misses counts the values in a row that the readahead found out of
	// place.
	misses int

	// toEnd: the batch runs to the end of the iterator's prefetch spans,
	// so the batch after it may be read ahead (Iter.scatterExtend).
	toEnd bool

	// vpsAhead is scratch for the iterator to gather the pointers in.
	vpsAhead []VPtr
}

// claim reports whether the caller is the one to read chunk c.
func (s *vlogScatter) claim(c int) bool {
	return s.chunks[c].claimed.CompareAndSwap(false, true)
}

// waitChunk returns once chunk c has been read, reading it here if no
// reader has started it.
func (s *vlogScatter) waitChunk(c int) {
	if s.claim(c) {
		s.readChunk(c)
		return
	}
	s.chunks[c].done.Wait()
}

// wait returns once no reader is working on the batch, which may then be
// dropped or replaced. Chunks no reader has started are not read.
func (s *vlogScatter) wait() {
	for ; s.waited < s.nchunk; s.waited++ {
		ch := &s.chunks[s.waited]
		if s.claim(s.waited) {
			ch.done.Done()
			continue
		}
		ch.done.Wait()
	}
}

// reset drops the batch, keeping its buffers.
func (s *vlogScatter) reset() {
	s.wait()
	s.n, s.next, s.nchunk, s.waited, s.toEnd = 0, 0, 0, 0, false
	clear(s.errs)
}

// take returns vp's value from the batch, if the batch has it at most
// vlogScatterSkip places after the next index, and the length of its
// entry in the VLOG, waiting for its chunk to be read. ok is false when
// the batch does not have it there: the value is then read on its own (it
// may be one the batch left out).
func (s *vlogScatter) take(vp VPtr, gen int64) (val []byte, entryLen int64, err error, ok bool) {
	if s.n == 0 {
		return nil, 0, nil, false
	}
	if s.gen != gen {
		s.reset()
		return nil, 0, nil, false
	}
	for i := s.next; i < min(s.n, s.next+vlogScatterSkip); i++ {
		if s.vps[i] != vp {
			continue
		}
		for s.waited < s.nchunk && int(s.lo[s.waited]) <= i {
			s.waitChunk(s.waited)
			s.waited++
		}
		s.next = i + 1
		if s.errs[i] != nil {
			return nil, 0, s.errs[i], true
		}
		return s.chunks[s.chunk[i]].arena[s.start[i]:s.end[i]], int64(s.elen[i]), nil, true
	}
	return nil, 0, nil, false
}

// read starts reading the values vps point to, in chunks, on the readers
// (or, without them, on this goroutine), and returns. Each value's error,
// if any, is kept with it, so a bad value is reported only when the scan
// gets to it. Every entry must start in the file already: below limit,
// the end of the bytes written (an entry's stored bytes may be fewer than
// its value's, so a read of the longest it can be stops at limit).
func (s *vlogScatter) read(vl *valueLog, pool *vlogReaderPool, vps []VPtr, gen, limit int64) {
	s.reset()
	n := len(vps)
	s.vl, s.gen, s.limit, s.n = vl, gen, limit, n
	s.vps = append(s.vps[:0], vps...)
	if cap(s.chunk) < n {
		s.chunk = make([]uint8, n)
		s.start = make([]int32, n)
		s.end = make([]int32, n)
		s.elen = make([]int32, n)
		s.errs = make([]error, n)
	}
	s.chunk, s.start, s.end, s.elen, s.errs = s.chunk[:n], s.start[:n], s.end[:n], s.elen[:n], s.errs[:n]
	clear(s.errs)

	s.nchunk = 0
	for lo, size := 0, vlogScatterFirstChunk; lo < n; lo, size = lo+size, vlogScatterChunk {
		s.lo[s.nchunk] = int32(lo)
		s.nchunk++
	}
	s.lo[s.nchunk] = int32(n)
	// A reader may still hold a job of an earlier batch for one of these
	// chunks: it claims the chunk of this batch and reads it, and the job
	// sent here then finds it claimed. So done is set before claimed is
	// cleared, and the batch's fields before either.
	for c := 0; c < s.nchunk; c++ {
		s.chunks[c].done.Add(1)
		s.chunks[c].claimed.Store(false)
	}
	for c := 0; c < s.nchunk; c++ {
		if pool != nil {
			pool.jobs <- vlogScatterJob{s: s, c: c}
		} else if s.claim(c) {
			s.readChunk(c)
		}
	}
}

// readChunk reads, checks and decodes the values of chunk c, then marks
// it read. The caller has claimed it.
func (s *vlogScatter) readChunk(c int) {
	ch := &s.chunks[c]
	defer ch.done.Done()
	arena, scratch := ch.arena[:0], ch.scratch
	// Every entry of the batch lies below limit.
	m := s.vl.mapFor(s.limit)
	if m != nil {
		defer m.release()
	}
	for i := int(s.lo[c]); i < int(s.lo[c+1]); i++ {
		vp := s.vps[i]
		s.chunk[i] = uint8(c)
		need := int(min(vlogEntryHeaderSize+int64(vp.Length), s.limit-int64(vp.Offset)))
		if cap(scratch) < need {
			scratch = make([]byte, need)
		}
		e := scratch[:need]
		from := len(arena)
		if err := s.vl.readFileFrom(m, e, int64(vp.Offset), "vlog scatter"); err != nil {
			s.errs[i] = err
		} else if out, elen, err := vlogAppendEntryValue(arena, e, vp); err != nil {
			s.errs[i] = err
		} else {
			arena = out
			s.elen[i] = int32(elen)
		}
		s.start[i], s.end[i] = int32(from), int32(len(arena))
	}
	ch.arena, ch.scratch = arena, scratch
}
