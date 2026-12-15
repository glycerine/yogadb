package yogadb

import "sync"

// sess returns a new session for the calling goroutine. The tests that
// predate sessions call the database through it, one fresh session per
// call, which keeps what they test unchanged: such a session holds
// nothing, so none of the nesting checks apply to it. Tests of the
// sessions themselves make one session per goroutine and keep it.
func (db *FlexDB) sess() *SessionPerGoro { return db.NewSessionPerGoro() }

// must returns v, panicking on err: for the session calls whose results
// gained an error (LenExact, BeginView, the metrics, CheckIntegrity),
// in tests that cannot get one.
func must[T any](v T, err error) T {
	panicOn(err)
	return v
}

// must2 is must for two results.
func must2[A, B any](a A, b B, err error) (A, B) {
	panicOn(err)
	return a, b
}

// crossSess returns a session with SessionDebug's checks off, for a test
// that hands its handles to another goroutine on purpose: to hold a lock
// in one goroutine while another runs into it. Programs must not do this.
func (db *FlexDB) crossSess() *SessionPerGoro {
	s := db.NewSessionPerGoro()
	s.dbg.unregister()
	s.dbg = nil
	return s
}

// holdView opens a View on a goroutine of its own, as another user of
// the database would, and returns once it is open. letGo closes it and
// returns once it is closed; it may be called more than once.
func holdView(db *FlexDB) (letGo func()) {
	opened := make(chan struct{})
	release := make(chan struct{})
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		ro := must(db.NewSessionPerGoro().BeginView())
		close(opened)
		<-release
		ro.Close()
	}()
	<-opened
	var once sync.Once
	return func() {
		once.Do(func() { close(release) })
		<-closed
	}
}
