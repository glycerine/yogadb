package yogadb

import (
	"runtime"
	"sync"
)

// A scan reads values in key order. When they were written in the same
// order (a sequential load, or after VacuumVLOG) they sit together in the
// VLOG, and vlogReadahead serves them from large reads. When they were
// written in random key order they are scattered, and each is a pread of
// its own: a scan of a million such values spends most of its time in a
// million preads, one after another. vlogScatter reads the values of the
// keys ahead of the scan instead, on several goroutines at once, each of
// which also checks and decodes the values it read; the scan then copies
// them out one by one.

const (
	// vlogScatterMin is the fewest values worth reading on several
	// goroutines; a scan with fewer ahead reads them one at a time.
	vlogScatterMin = 16
	// vlogScatterMaxWorkers is the most goroutines one batch is read on.
	vlogScatterMaxWorkers = 8
	// vlogScatterPerWorker is the fewest values a goroutine is given.
	vlogScatterPerWorker = 16
	// vlogScatterMaxValue is the largest value read ahead this way; a
	// larger one is read on its own.
	vlogScatterMaxValue = 64 << 10
	// vlogScatterMisses is how many values in a row must have been out of
	// place for the readahead (not next to the one before) before a scan
	// reads ahead in parallel: one jump, between two runs that are each in
	// order, is no reason to.
	vlogScatterMisses = 2
)

// vlogScatter holds a batch of values read ahead for an iterator. Not safe
// for concurrent use: one per iterator.
type vlogScatter struct {
	gen    int64  // valueLog.gen the batch was read from
	vps    []VPtr // the values' pointers, in scan order
	worker []int32
	start  []int32 // vals[i] is arenas[worker[i]][start[i]:end[i]]
	end    []int32
	elen   []int32 // entry i's length in the VLOG (header and stored bytes)
	errs   []error
	next   int // the next index expected
	n      int // batch size; 0 when there is none

	arenas  [][]byte // per worker: decoded values
	scratch [][]byte // per worker: one raw entry

	// misses counts the values in a row that the readahead found out of
	// place.
	misses int

	// vpsAhead is scratch for the iterator to gather the pointers in.
	vpsAhead []VPtr
}

// reset drops the batch, keeping its buffers.
func (s *vlogScatter) reset() {
	s.n, s.next = 0, 0
	clear(s.errs)
}

// vlogScatterSkip is how far past the next index take looks for a value:
// a scan that does not fetch every row's value moves past the others.
const vlogScatterSkip = 64

// take returns vp's value from the batch, if the batch has it at most
// vlogScatterSkip places after the next index, and the length of its
// entry in the VLOG. ok is false when the batch does not have it there:
// the value is then read on its own (it may be one the batch left out).
func (s *vlogScatter) take(vp VPtr, gen int64) (val []byte, entryLen int64, err error, ok bool) {
	if s.n == 0 {
		return nil, 0, nil, false
	}
	if s.gen != gen {
		s.reset()
		return nil, 0, nil, false
	}
	for i := s.next; i < min(s.n, s.next+vlogScatterSkip); i++ {
		if s.vps[i] == vp {
			s.next = i + 1
			if s.errs[i] != nil {
				return nil, 0, s.errs[i], true
			}
			return s.arenas[s.worker[i]][s.start[i]:s.end[i]], int64(s.elen[i]), nil, true
		}
	}
	return nil, 0, nil, false
}

// read reads the values vps point to, and checks and decodes them, on
// several goroutines. Each value's error, if any, is kept with it, so a
// bad value is reported only when the scan gets to it. Every entry must
// start in the file already: below limit, the end of the bytes written
// (an entry's stored bytes may be fewer than its value's, so a read of
// the longest it can be stops at limit).
func (s *vlogScatter) read(vl *valueLog, vps []VPtr, gen, limit int64) {
	n := len(vps)
	s.gen, s.n, s.next = gen, n, 0
	s.vps = append(s.vps[:0], vps...)
	if cap(s.worker) < n {
		s.worker = make([]int32, n)
		s.start = make([]int32, n)
		s.end = make([]int32, n)
		s.elen = make([]int32, n)
		s.errs = make([]error, n)
	}
	s.worker, s.start, s.end, s.elen, s.errs = s.worker[:n], s.start[:n], s.end[:n], s.elen[:n], s.errs[:n]
	clear(s.errs)

	workers := max(1, min(runtime.GOMAXPROCS(0), vlogScatterMaxWorkers, n/vlogScatterPerWorker))
	for len(s.arenas) < workers {
		s.arenas = append(s.arenas, nil)
		s.scratch = append(s.scratch, nil)
	}
	per := (n + workers - 1) / workers
	work := func(w, lo, hi int) {
		arena, scratch := s.arenas[w][:0], s.scratch[w]
		for i := lo; i < hi; i++ {
			vp := s.vps[i]
			s.worker[i] = int32(w)
			need := int(min(vlogEntryHeaderSize+int64(vp.Length), limit-int64(vp.Offset)))
			if cap(scratch) < need {
				scratch = make([]byte, need)
			}
			e := scratch[:need]
			from := len(arena)
			if err := readAtFull(vl.fd, e, int64(vp.Offset), "vlog scatter"); err != nil {
				s.errs[i] = err
			} else if out, elen, err := vlogAppendEntryValue(arena, e, vp, Blake3_OnScan); err != nil {
				s.errs[i] = err
			} else {
				arena = out
				s.elen[i] = int32(elen)
			}
			s.start[i], s.end[i] = int32(from), int32(len(arena))
		}
		s.arenas[w], s.scratch[w] = arena, scratch
	}
	if workers == 1 {
		work(0, 0, n)
		return
	}
	var wg sync.WaitGroup
	for w, lo := 0, 0; lo < n; w, lo = w+1, lo+per {
		hi := min(lo+per, n)
		wg.Add(1)
		go func(w, lo, hi int) {
			defer wg.Done()
			work(w, lo, hi)
		}(w, lo, hi)
	}
	wg.Wait()
}
