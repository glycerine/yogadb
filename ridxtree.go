package yogadb

// ridxTree is the reader index's tree (readerindex.go): a copy-on-write
// B+tree of anchors by key, insert only, built for a cold lookup.
//
// A lock-free reader's seek starts here, on a random key, so its cost is
// mostly cache misses. Nodes hold their keys and children inline (a node
// and its arrays are one object), and each node keeps its keys' common
// prefix and, per key, the 8 bytes that follow that prefix as a
// big-endian word (a window). A binary search compares windows, on the
// node's own lines, and reads a key's bytes only when the windows tie.
//
// The writer owns the nodes of its generation, and writes those in
// place; it copies any other node before writing it. IsoCopy publishes
// the tree as it is and starts a new generation, so no node a published
// copy reaches is written again.

const (
	ridxFan       = 64 // items in a leaf, children of an inner node, at most
	ridxMaxHeight = 8  // inner levels: 32^8 anchors at the least
)

type ridxLeaf struct {
	gen   uint64
	n     int
	skip  int    // len(pre)
	pre   string // the items' keys' common prefix
	win   [ridxFan]uint64
	items [ridxFan]ridxItem
}

type ridxInner struct {
	gen  uint64
	n    int // children
	skip int
	pre  string // the separators' common prefix
	win  [ridxFan - 1]uint64
	// keys[i] separates kid i from kid i+1: the least key under kid i+1.
	keys [ridxFan - 1]string
	kidI [ridxFan]*ridxInner // above inner nodes
	kidL [ridxFan]*ridxLeaf  // above leaves
}

type ridxTree struct {
	gen   uint64 // the writer's; 0 in a published copy
	h     int    // inner levels: 0 means the root is rootL
	rootI *ridxInner
	rootL *ridxLeaf
	count int
}

func newRidxTree() *ridxTree { return &ridxTree{gen: 1} }

// Len is the number of items.
func (t *ridxTree) Len() int { return t.count }

// IsoCopy returns a copy of t to publish: t's writer never writes a node
// the copy reaches.
func (t *ridxTree) IsoCopy() *ridxTree {
	c := *t
	c.gen = 0
	t.gen++
	return &c
}

// ridxWin is the window of k after skip bytes: the next 8 bytes, as a
// big-endian word, zero past k's end. For keys with a common prefix of
// skip bytes, unequal windows order them as the keys are ordered.
func ridxWin(k string, skip int) uint64 {
	if len(k) >= skip+8 {
		b := k[skip : skip+8]
		return uint64(b[0])<<56 | uint64(b[1])<<48 | uint64(b[2])<<40 | uint64(b[3])<<32 |
			uint64(b[4])<<24 | uint64(b[5])<<16 | uint64(b[6])<<8 | uint64(b[7])
	}
	var w uint64
	for i := 0; i < 8; i++ {
		w <<= 8
		if j := skip + i; j < len(k) {
			w |= uint64(k[j])
		}
	}
	return w
}

func ridxLCP(a, b string) int {
	n := min(len(a), len(b))
	i := 0
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

// ridxPreCmp places k against keys all with prefix pre: -1 if k is below
// them all, 1 if above them all, 0 if k has the prefix too.
func ridxPreCmp(k, pre string) int {
	kp := k
	if len(kp) > len(pre) {
		kp = kp[:len(pre)]
	}
	if kp == pre {
		return 0
	}
	if kp < pre {
		return -1
	}
	return 1
}

// upper is the number of items with key <= k.
func (l *ridxLeaf) upper(k string) int {
	if l.skip > 0 {
		if c := ridxPreCmp(k, l.pre); c != 0 {
			if c < 0 {
				return 0
			}
			return l.n
		}
	}
	w := ridxWin(k, l.skip)
	lo, hi := 0, l.n
	for lo < hi {
		m := int(uint(lo+hi) >> 1)
		if pw := l.win[m]; pw < w || pw == w && l.items[m].key <= k {
			lo = m + 1
		} else {
			hi = m
		}
	}
	return lo
}

// upper is the number of separators <= k: the child k is under.
func (in *ridxInner) upper(k string) int {
	ns := in.n - 1
	if in.skip > 0 {
		if c := ridxPreCmp(k, in.pre); c != 0 {
			if c < 0 {
				return 0
			}
			return ns
		}
	}
	w := ridxWin(k, in.skip)
	lo, hi := 0, ns
	for lo < hi {
		m := int(uint(lo+hi) >> 1)
		if pw := in.win[m]; pw < w || pw == w && in.keys[m] <= k {
			lo = m + 1
		} else {
			hi = m
		}
	}
	return lo
}

// fix recomputes the prefix and windows, after the items changed.
func (l *ridxLeaf) fix() {
	if l.n == 0 {
		l.skip, l.pre = 0, ""
		return
	}
	first := l.items[0].key
	s := ridxLCP(first, l.items[l.n-1].key)
	l.skip, l.pre = s, first[:s]
	for i := 0; i < l.n; i++ {
		l.win[i] = ridxWin(l.items[i].key, s)
	}
	for i := l.n; i < ridxFan; i++ {
		l.win[i] = 0
	}
}

func (in *ridxInner) fix() {
	ns := in.n - 1
	if ns <= 0 {
		in.skip, in.pre = 0, ""
		return
	}
	first := in.keys[0]
	s := ridxLCP(first, in.keys[ns-1])
	in.skip, in.pre = s, first[:s]
	for i := 0; i < ns; i++ {
		in.win[i] = ridxWin(in.keys[i], s)
	}
	for i := ns; i < ridxFan-1; i++ {
		in.win[i] = 0
	}
}

func (t *ridxTree) ownLeaf(l *ridxLeaf) *ridxLeaf {
	if l.gen == t.gen {
		return l
	}
	c := *l
	c.gen = t.gen
	return &c
}

func (t *ridxTree) ownInner(in *ridxInner) *ridxInner {
	if in.gen == t.gen {
		return in
	}
	c := *in
	c.gen = t.gen
	return &c
}

// Set inserts it, or replaces the item with its key.
func (t *ridxTree) Set(it ridxItem) {
	if t.gen == 0 {
		panic("ridxTree: Set on a published copy")
	}
	if t.rootL == nil && t.rootI == nil {
		l := &ridxLeaf{gen: t.gen, n: 1}
		l.items[0] = it
		l.fix()
		t.rootL, t.h, t.count = l, 0, 1
		return
	}
	if t.h == 0 {
		l, added, r := t.setLeaf(t.rootL, it)
		if added {
			t.count++
		}
		t.rootL = l
		if r != nil {
			root := &ridxInner{gen: t.gen, n: 2}
			root.kidL[0], root.kidL[1] = l, r
			root.keys[0] = r.items[0].key
			root.fix()
			t.rootI, t.rootL, t.h = root, nil, 1
		}
		return
	}
	in, added, r, sep := t.setInner(t.rootI, t.h, it)
	if added {
		t.count++
	}
	t.rootI = in
	if r != nil {
		if t.h == ridxMaxHeight {
			panic("ridxTree: too tall")
		}
		root := &ridxInner{gen: t.gen, n: 2}
		root.kidI[0], root.kidI[1] = in, r
		root.keys[0] = sep
		root.fix()
		t.rootI = root
		t.h++
	}
}

// setLeaf puts it in leaf l (or a copy of it, returned), and returns a
// new right sibling if l split.
func (t *ridxTree) setLeaf(l *ridxLeaf, it ridxItem) (*ridxLeaf, bool, *ridxLeaf) {
	l = t.ownLeaf(l)
	i := l.upper(it.key)
	if i > 0 && l.items[i-1].key == it.key {
		l.items[i-1] = it // same key: same window
		return l, false, nil
	}
	if l.n < ridxFan {
		copy(l.items[i+1:l.n+1], l.items[i:l.n])
		l.items[i] = it
		l.n++
		l.fix()
		return l, true, nil
	}
	const half = ridxFan / 2
	r := &ridxLeaf{gen: t.gen}
	r.n = copy(r.items[:], l.items[half:l.n])
	clear(l.items[half:l.n])
	l.n = half
	dst, j := l, i
	if i > half {
		dst, j = r, i-half
	}
	copy(dst.items[j+1:dst.n+1], dst.items[j:dst.n])
	dst.items[j] = it
	dst.n++
	l.fix()
	r.fix()
	return l, true, r
}

// setInner puts it under in (or a copy of it, returned), h levels above
// the leaves, and returns a new right sibling and its separator if in
// split.
func (t *ridxTree) setInner(in *ridxInner, h int, it ridxItem) (*ridxInner, bool, *ridxInner, string) {
	in = t.ownInner(in)
	c := in.upper(it.key)
	if h == 1 {
		l, added, r := t.setLeaf(in.kidL[c], it)
		in.kidL[c] = l
		if r == nil {
			return in, added, nil, ""
		}
		nr, sep := t.innerInsert(in, c, r.items[0].key, nil, r)
		return in, added, nr, sep
	}
	k, added, r, s := t.setInner(in.kidI[c], h-1, it)
	in.kidI[c] = k
	if r == nil {
		return in, added, nil, ""
	}
	nr, sep := t.innerInsert(in, c, s, r, nil)
	return in, added, nr, sep
}

// innerInsert puts child rI or rL, with separator sep, right of child c
// of in, which the writer owns. If in was full it splits, and the new
// right sibling and its separator are returned.
func (t *ridxTree) innerInsert(in *ridxInner, c int, sep string, rI *ridxInner, rL *ridxLeaf) (*ridxInner, string) {
	if in.n < ridxFan {
		ns := in.n - 1
		copy(in.keys[c+1:ns+1], in.keys[c:ns])
		in.keys[c] = sep
		copy(in.kidI[c+2:in.n+1], in.kidI[c+1:in.n])
		copy(in.kidL[c+2:in.n+1], in.kidL[c+1:in.n])
		in.kidI[c+1], in.kidL[c+1] = rI, rL
		in.n++
		in.fix()
		return nil, ""
	}
	// All ridxFan+1 children and ridxFan separators, then split them.
	var keys [ridxFan]string
	var kI [ridxFan + 1]*ridxInner
	var kL [ridxFan + 1]*ridxLeaf
	ns := in.n - 1
	copy(keys[:c], in.keys[:c])
	keys[c] = sep
	copy(keys[c+1:], in.keys[c:ns])
	copy(kI[:c+1], in.kidI[:c+1])
	copy(kL[:c+1], in.kidL[:c+1])
	kI[c+1], kL[c+1] = rI, rL
	copy(kI[c+2:], in.kidI[c+1:in.n])
	copy(kL[c+2:], in.kidL[c+1:in.n])

	const left = (ridxFan + 1 + 1) / 2 // children kept
	r := &ridxInner{gen: t.gen, n: ridxFan + 1 - left}
	in.n = left
	clear(in.keys[:])
	clear(in.kidI[:])
	clear(in.kidL[:])
	copy(in.keys[:], keys[:left-1])
	copy(in.kidI[:], kI[:left])
	copy(in.kidL[:], kL[:left])
	up := keys[left-1]
	copy(r.keys[:], keys[left:])
	copy(r.kidI[:], kI[left:])
	copy(r.kidL[:], kL[left:])
	in.fix()
	r.fix()
	return r, up
}

// floor returns the anchor with the greatest key <= k, or nil.
func (t *ridxTree) floor(k string) *dbAnchor {
	l := t.leafFor(k)
	if l == nil {
		return nil
	}
	if i := l.upper(k) - 1; i >= 0 {
		return l.items[i].a
	}
	return nil // k is below every key: its leaf is the first
}

// ceil returns the anchor with the least key >= k, or nil.
func (t *ridxTree) ceil(k string) *dbAnchor {
	var it ridxIter
	it.Reset(t)
	if it.Seek(k) {
		return it.Item().a
	}
	return nil
}

func (t *ridxTree) leafFor(k string) *ridxLeaf {
	if t.count == 0 {
		return nil
	}
	if t.h == 0 {
		return t.rootL
	}
	in := t.rootI
	for d := 1; d < t.h; d++ {
		in = in.kidI[in.upper(k)]
	}
	return in.kidL[in.upper(k)]
}

// Scan calls fn on each item in key order until fn returns false.
func (t *ridxTree) Scan(fn func(ridxItem) bool) {
	var it ridxIter
	it.Reset(t)
	for ok := it.First(); ok; ok = it.Next() {
		if !fn(it.Item()) {
			return
		}
	}
}

// ridxIter is a cursor over a ridxTree. A Next or Prev that fails leaves
// it where it was; a Floor that fails leaves it at no item.
type ridxIter struct {
	t    *ridxTree
	in   [ridxMaxHeight]*ridxInner
	ii   [ridxMaxHeight]int32
	leaf *ridxLeaf
	li   int
}

// Reset makes it a cursor over t, at no item.
func (it *ridxIter) Reset(t *ridxTree) {
	*it = ridxIter{t: t}
}

// Item is the item at the cursor.
func (it *ridxIter) Item() ridxItem {
	if it.leaf == nil {
		return ridxItem{}
	}
	return it.leaf.items[it.li]
}

// descend puts the cursor's path at the leaf for k.
func (it *ridxIter) descend(k string) *ridxLeaf {
	t := it.t
	if t == nil || t.count == 0 {
		return nil
	}
	if t.h == 0 {
		return t.rootL
	}
	in := t.rootI
	for d := 0; ; d++ {
		c := in.upper(k)
		it.in[d], it.ii[d] = in, int32(c)
		if d == t.h-1 {
			return in.kidL[c]
		}
		in = in.kidI[c]
	}
}

// Floor puts the cursor at the greatest key <= k.
func (it *ridxIter) Floor(k string) bool {
	l := it.descend(k)
	if l == nil {
		it.leaf = nil
		return false
	}
	i := l.upper(k) - 1
	if i < 0 {
		it.leaf = nil // below every key
		return false
	}
	it.leaf, it.li = l, i
	return true
}

// Seek puts the cursor at the least key >= k; failing, at the last key.
func (it *ridxIter) Seek(k string) bool {
	l := it.descend(k)
	if l == nil {
		it.leaf = nil
		return false
	}
	i := l.upper(k)
	if i > 0 && l.items[i-1].key == k {
		it.leaf, it.li = l, i-1
		return true
	}
	if i < l.n {
		it.leaf, it.li = l, i
		return true
	}
	it.leaf, it.li = l, l.n-1
	return it.Next()
}

// edge puts the cursor at the first (last) item under level d's node,
// whose path entry is set.
func (it *ridxIter) edge(d int, last bool) {
	h := it.t.h
	for ; d < h; d++ {
		in := it.in[d]
		c := it.ii[d]
		if d == h-1 {
			it.leaf = in.kidL[c]
			break
		}
		nx := in.kidI[c]
		it.in[d+1] = nx
		if last {
			it.ii[d+1] = int32(nx.n - 1)
		} else {
			it.ii[d+1] = 0
		}
	}
	if last {
		it.li = it.leaf.n - 1
	} else {
		it.li = 0
	}
}

// First puts the cursor at the least key.
func (it *ridxIter) First() bool {
	t := it.t
	if t == nil || t.count == 0 {
		return false
	}
	if t.h == 0 {
		it.leaf, it.li = t.rootL, 0
		return true
	}
	it.in[0], it.ii[0] = t.rootI, 0
	it.edge(0, false)
	return true
}

// Last puts the cursor at the greatest key.
func (it *ridxIter) Last() bool {
	t := it.t
	if t == nil || t.count == 0 {
		return false
	}
	if t.h == 0 {
		it.leaf, it.li = t.rootL, t.rootL.n-1
		return true
	}
	it.in[0], it.ii[0] = t.rootI, int32(t.rootI.n-1)
	it.edge(0, true)
	return true
}

// Next moves the cursor to the next key.
func (it *ridxIter) Next() bool {
	if it.leaf == nil {
		return false
	}
	if it.li+1 < it.leaf.n {
		it.li++
		return true
	}
	d := it.t.h - 1
	for d >= 0 && int(it.ii[d])+1 >= it.in[d].n {
		d--
	}
	if d < 0 {
		return false
	}
	it.ii[d]++
	it.edge(d, false)
	return true
}

// Prev moves the cursor to the previous key.
func (it *ridxIter) Prev() bool {
	if it.leaf == nil {
		return false
	}
	if it.li > 0 {
		it.li--
		return true
	}
	d := it.t.h - 1
	for d >= 0 && it.ii[d] == 0 {
		d--
	}
	if d < 0 {
		return false
	}
	it.ii[d]--
	it.edge(d, true)
	return true
}
