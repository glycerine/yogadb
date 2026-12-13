package yogadb

// memCursor walks one memtable forward in key order. On a key-stable
// memtable (the default) it steps through the memtable's ordered index,
// m.ord, one entry at a time; on any other kind, and on a snapshot
// overlay, each step seeks past the key before. Valid while nobody
// writes to the memtable: in a View, or until the iterator's own write
// (which the iterator sees as an HLC change, and seeks again).
type memCursor struct {
	m    *memtable
	x    bool
	ord  bool // stepping through m.ord; w is the index
	w    int
	cur  KV
	have bool
}

// seek positions c at m's first entry >= target (> target if strict).
// m may be nil: c then has nothing.
func (c *memCursor) seek(m *memtable, target string, strict, x bool) {
	*c = memCursor{m: m, x: x}
	if m == nil || m.empty.Load() {
		return
	}
	if m.snapshot == nil && m.kind == MemtableKeyStable {
		m.ensureOrdered(x)
		w, found := m.ordSearch(target)
		if strict && found {
			w++
		}
		c.ord, c.w = true, w
		c.load()
		return
	}
	c.cur, c.have = m.seekGE(target, strict, x)
}

func (c *memCursor) load() {
	if c.have = c.w < len(c.m.ord); c.have {
		c.cur = c.m.ordKV(c.m.ord[c.w])
	} else {
		c.cur = KV{}
	}
}

// next moves c to the entry after the current one.
func (c *memCursor) next() {
	if !c.have {
		return
	}
	if c.ord {
		c.w++
		c.load()
		return
	}
	c.cur, c.have = c.m.seekGE(c.cur.Key, true, c.x)
}

// memCursors walks the active and frozen memtables together, as
// memSeekGE sees them: in key order, the active memtable's entry where
// both have a key.
type memCursors struct {
	a, f memCursor
}

func (mc *memCursors) seek(db *FlexDB, target string, strict, x bool) {
	mc.a.seek(db.mt, target, strict, x)
	mc.f.seek(db.frozen, target, strict, x)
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

func (mc *memCursors) reset() {
	*mc = memCursors{}
}
