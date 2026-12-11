package yogadb

// The frozen memtable. See NEW_LOCKING.md.
//
// A background flush does not write the active memtable into FlexSpace
// while holding everyone else out. It first rotates: the active memtable
// becomes the frozen one, and a new, empty active memtable takes its place.
// The frozen memtable is never modified again. The flush then installs it
// into FlexSpace a chunk at a time, and drops it when every entry is
// installed and FlexSpace has been synced.
//
// So there are three layers, searched top-down; the first that has the key
// wins:
//
//	active memtable  ->  frozen memtable (if any)  ->  FlexSpace
//
// An entry installed into FlexSpace is identical to the frozen entry it
// came from, so a reader gets the same answer however much of the frozen
// memtable has been installed.

// memEmpty reports that neither memtable holds any data.
func (db *FlexDB) memEmpty() bool {
	return db.mt.empty.Load() && db.frozen == nil
}

// belowMayExist reports whether anything may exist below the active
// memtable, in the frozen memtable or in FlexSpace.
func (db *FlexDB) belowMayExist() bool {
	return db.frozen != nil || db.ff.Size() != 0
}

// memGet returns key's entry in the active memtable, or else in the frozen
// one.
func (db *FlexDB) memGet(key string, x bool) (KV, bool) {
	if !db.mt.empty.Load() {
		if kv, ok := db.mt.get(key, x); ok {
			return kv, true
		}
	}
	if fz := db.frozen; fz != nil {
		return fz.get(key, x)
	}
	return KV{}, false
}

// memSeekGE returns the entry with the smallest key >= target (> target if
// strict) in the two memtables. If both hold that key, the active
// memtable's entry is returned.
func (db *FlexDB) memSeekGE(target string, strict bool, x bool) (KV, bool) {
	fz := db.frozen
	if fz == nil {
		return db.mt.seekGE(target, strict, x)
	}
	a, okA := db.mt.seekGE(target, strict, x)
	f, okF := fz.seekGE(target, strict, x)
	if !okF || (okA && a.Key <= f.Key) {
		return a, okA
	}
	return f, true
}

// memSeekLE returns the entry with the largest key <= target (< target if
// strict) in the two memtables. An empty target means the largest key. If
// both hold that key, the active memtable's entry is returned.
func (db *FlexDB) memSeekLE(target string, strict bool, x bool) (KV, bool) {
	fz := db.frozen
	if fz == nil {
		return db.mt.seekLE(target, strict, x)
	}
	a, okA := db.mt.seekLE(target, strict, x)
	f, okF := fz.seekLE(target, strict, x)
	if !okF || (okA && a.Key >= f.Key) {
		return a, okA
	}
	return f, true
}
