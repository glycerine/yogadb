package ramflextree

// sess returns a new session for the calling goroutine. The tests that
// predate sessions call the database through it, one fresh session per
// call, which keeps what they test unchanged: such a session holds
// nothing, so none of the nesting checks apply to it. Tests of the
// sessions themselves make one session per goroutine and keep it.
func (db *FlexDB) sess() *SessionPerGoro { return db.NewSessionPerGoro() }
