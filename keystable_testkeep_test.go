package yogadb

// makeTestKeyStable is makeKeyStable for a test that uses a sub-table
// alone: it keeps sorted (testKeepSorted), with room for n keys (n <= 0:
// 256K), for the sub-table's own ordered reads (seekGE, Ascend, ...).
// Production never keeps it: the memtable orders its keys itself.
func makeTestKeyStable(n int) keyStable {
	if n <= 0 {
		n = 256 << 10
	}
	// As makeKeyStable's, plus sorted (a literal: no copy of a used one).
	return keyStable{testKeepSorted: true, sorted: make([]int, 0, n), mv: newPrivateMVCC()}
}

func newTestKeyStable(n int) *keyStable {
	s := makeTestKeyStable(n)
	return &s
}
