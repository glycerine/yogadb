package yogadb

import _ "unsafe" // go:linkname

// The runtime keeps procPin and procUnpin linkname-able (go.dev/issue/67401).
//
//go:linkname runtime_procPin runtime.procPin
func runtime_procPin() int

//go:linkname runtime_procUnpin runtime.procUnpin
func runtime_procUnpin()

// procHint is the index of the P the caller runs on now. The goroutine
// may move at once, so it is a hint: callers use it to pick a stripe that
// stays in this core's cache, and probe on when it is taken.
func procHint() uint32 {
	p := runtime_procPin()
	runtime_procUnpin()
	return uint32(p)
}
