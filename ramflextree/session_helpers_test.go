package ramflextree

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
