package yogadb

// memCursor walks one memtable forward in key order, at snapshot S: it
// passes over keys with no version at or below S, and gives the others at
// that version. On a key-stable memtable (the default) it steps through
// the ordered index it took when it was positioned, one entry at a time;
// writers may run meanwhile (MVCC.md, step 3b). On any other kind, and on
// a snapshot overlay, each step seeks past the key before, which is valid
// while nobody writes to the memtable, or until the iterator's own write
// (which the iterator sees as an HLC change, and seeks again).
type memCursor struct {
	m    *memtable
	x    bool
	S    HLC
	ord  []memOrdEnt // non-nil: stepping through it; w is the index
	w    int
	cur  KV
	have bool
	// lf: a registered reader at a snapshot, which reads each entry with
	// no lock (slotAtLF), one at a time, as it steps.
	lf bool

	// The versions at S of ord[bw:bw+len(buf)], read ahead (fill).
	bw  int
	buf []KV
	bok []bool
}

// memCursorReadAhead bounds fill's window: the first window is small, so
// a seek that reads a few keys reads few, and each next one is twice as
// large up to this.
const memCursorReadAhead = 512

// seek positions c at m's first entry >= target (> target if strict).
// m may be nil: c then has nothing.
func (c *memCursor) seek(m *memtable, target string, strict, x bool, S HLC) {
	buf, bok := c.buf[:0], c.bok[:0] // kept for reuse
	*c = memCursor{m: m, x: x, S: S, buf: buf, bok: bok}
	if m == nil || m.empty.Load() {
		return
	}
	if m.snapshot == nil && m.kind == MemtableKeyStable {
		ord := m.ensureOrdered(x)
		w, found := ordSearch(ord, target)
		if strict && found {
			w++
		}
		c.ord, c.w = ord, w
		if c.ord == nil {
			c.ord = []memOrdEnt{}
		}
		// A View (the one reader with a snapshot and no lock) is
		// registered until it ends: no record it reaches is reused
		// under it, and the floor stays at or below S.
		c.lf = !x && S != hlcLatest
		c.load()
		return
	}
	c.cur, c.have = m.seekGE(target, strict, x, S)
}

// load sets cur to the entry at w, or the first after it, with a version
// at or below S.
func (c *memCursor) load() {
	if c.lf {
		for ; c.w < len(c.ord); c.w++ {
			e := &c.ord[c.w]
			ks := &c.m.shards[e.sh].ks
			// The entry's head, while its sub-table has had no change to
			// a head since: one read where the slot's would be two.
			hd := int32(0)
			if ks.ovw.Load() == uint64(e.hovw) {
				hd = e.hd
			}
			if v := ks.slotAtLF(int(e.slot), hd, c.S); v != nil {
				c.cur, c.have = *v, true
				return
			}
		}
		c.cur, c.have = KV{}, false
		return
	}
	for ; c.w < len(c.ord); c.w++ {
		i := c.w - c.bw
		if i < 0 || i >= len(c.buf) {
			c.fill()
			i = 0
		}
		if c.bok[i] {
			c.cur, c.have = c.buf[i], true
			return
		}
	}
	c.cur, c.have = KV{}, false
}

// fill reads the versions at S of a window of entries from ord[w], taking
// each sub-table's mutex once for all of the window's keys in it, rather
// than once a key. Each key is still read whole, under its mutex, and
// what a key reads at a snapshot S does not change later (cand_stable),
// so reading ahead gives what reading each key in its turn would.
func (c *memCursor) fill() {
	n := 2 * len(c.buf)
	n = max(n, 8)
	if c.S == hlcLatest {
		// Not a snapshot: what a key reads changes with the writes the
		// reader makes as it goes (a WriteTx's), so each is read in turn.
		n = 1
	}
	n = min(n, memCursorReadAhead, len(c.ord)-c.w)
	win := c.ord[c.w : c.w+n]
	c.bw = c.w
	if cap(c.buf) < n {
		c.buf = make([]KV, n, max(n, min(2*n, memCursorReadAhead)))
		c.bok = make([]bool, n, cap(c.buf))
	}
	c.buf, c.bok = c.buf[:n], c.bok[:n]
	m := c.m
	if c.x || m.immutable.Load() || n <= 2 {
		for i := range win {
			c.buf[i], c.bok[i] = m.ordKV(win[i], c.S, c.x)
		}
		return
	}
	// Group the window by sub-table: idx lists the window's indexes,
	// sub-table by sub-table; start[s] is where sub-table s's begin.
	var start [memShardCount + 1]uint16
	for i := range win {
		start[win[i].sh+1]++
	}
	for s := 1; s <= memShardCount; s++ {
		start[s] += start[s-1]
	}
	var idx [memCursorReadAhead]uint16
	pos := start
	for i := range win {
		sh := win[i].sh
		idx[pos[sh]] = uint16(i)
		pos[sh]++
	}
	for s := 0; s < memShardCount; s++ {
		lo, hi := start[s], start[s+1]
		if lo == hi {
			continue
		}
		ks := &m.shards[s].ks
		spinLock(&ks.mu)
		for _, i := range idx[lo:hi] {
			c.buf[i], c.bok[i] = ks.slotAt(int(win[i].slot), c.S, true)
		}
		ks.mu.Unlock()
	}
}

// next moves c to the entry after the current one.
func (c *memCursor) next() {
	if !c.have {
		return
	}
	if c.ord != nil {
		c.w++
		c.load()
		return
	}
	c.cur, c.have = c.m.seekGE(c.cur.Key, true, c.x, c.S)
}

// memCursors walks the active and frozen memtables together, as
// memSeekGE sees them: in key order, the active memtable's entry where
// both have a key.
type memCursors struct {
	a, f memCursor
}

func (mc *memCursors) seek(v memView, target string, strict, x bool, S HLC) {
	mc.a.seek(v.a, target, strict, x, S)
	mc.f.seek(v.f, target, strict, x, S)
}

// peek returns the current entry, or nil when there is none left.
func (mc *memCursors) peek() *KV {
	switch {
	case mc.a.have && (!mc.f.have || mc.a.cur.Key <= mc.f.cur.Key):
		return &mc.a.cur
	case mc.f.have:
		return &mc.f.cur
	}
	return nil
}

// next moves past the current key, in both memtables.
func (mc *memCursors) next(key string) {
	if mc.a.have && mc.a.cur.Key == key {
		mc.a.next()
	}
	if mc.f.have && mc.f.cur.Key == key {
		mc.f.next()
	}
}

// copyFrom makes mc a cursor at o's place that goes on by itself: o's
// read-ahead is not shared (mc reads its own), and mc keeps its buffers.
func (mc *memCursors) copyFrom(o *memCursors) {
	mc.a.copyFrom(&o.a)
	mc.f.copyFrom(&o.f)
}

func (c *memCursor) copyFrom(o *memCursor) {
	buf, bok := c.buf[:0], c.bok[:0]
	*c = *o
	c.buf, c.bok, c.bw = buf, bok, o.w
}

func (mc *memCursors) reset() {
	*mc = memCursors{}
}
