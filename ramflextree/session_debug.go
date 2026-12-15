package ramflextree

import (
	"fmt"
	"os"
	"runtime"
	"strings"
	"sync"
	"weak"
)

// SessionDebug turns on run-time checks of how sessions are used (see
// SessionPerGoro). It is set from YOGADB_SESSION_DEBUG=1 at init, the
// same variable as yogadb's, so code switched between the two keeps its
// checks; tests may set it directly. A session reads it once, at
// NewSessionPerGoro, so changing it does not affect sessions that
// already exist.
//
// With it on:
//   - every call on a session, or on a transaction, Batch or Iter made
//     through one, panics if it comes from a goroutine
//     other than the one that made the session;
//   - a call that would wait for a View or WriteTx that any session of
//     the calling goroutine has open returns ErrNestedTx, not only one
//     open in the calling session;
//   - ErrNestedTx says where the open transaction began;
//   - closing a ReadOnlyTx twice panics;
//   - db.Close panics if a session of the calling goroutine has a View
//     or WriteTx open on that database.
//
// Each check reads the goroutine's number from runtime.Stack, about a
// microsecond: for tests and debugging, not production.
var SessionDebug bool

func init() {
	SessionDebug = os.Getenv("YOGADB_SESSION_DEBUG") == "1"
}

// sessionDebug is a session's debug state.
type sessionDebug struct {
	s    weak.Pointer[SessionPerGoro]
	db   *FlexDB
	goid int
	// ops is what the session has open, outermost first, with where
	// each began.
	ops []opRec
}

type opRec struct {
	op    sessOp
	stack string
}

func (d *sessionDebug) push(op sessOp) {
	if d != nil {
		d.ops = append(d.ops, opRec{op: op, stack: string(thisStack())})
	}
}

// pop removes the newest entry of kind op.
func (d *sessionDebug) pop(op sessOp) {
	if d == nil {
		return
	}
	for i := len(d.ops) - 1; i >= 0; i-- {
		if d.ops[i].op == op {
			d.ops = append(d.ops[:i], d.ops[i+1:]...)
			return
		}
	}
}

func (d *sessionDebug) chain() string {
	var b strings.Builder
	for i, r := range d.ops {
		if i > 0 {
			b.WriteString(" > ")
		}
		b.WriteString(r.op.String())
	}
	return b.String()
}

// sessionRegistry maps a goroutine's number to the debug state of its
// sessions.
var sessionRegistry struct {
	mu     sync.Mutex
	byGoro map[int]map[*sessionDebug]struct{}
}

func newSessionDebug(s *SessionPerGoro) *sessionDebug {
	d := &sessionDebug{s: weak.Make(s), db: s.db, goid: goroNumber()}
	sessionRegistry.mu.Lock()
	if sessionRegistry.byGoro == nil {
		sessionRegistry.byGoro = make(map[int]map[*sessionDebug]struct{})
	}
	m := sessionRegistry.byGoro[d.goid]
	if m == nil {
		m = make(map[*sessionDebug]struct{})
		sessionRegistry.byGoro[d.goid] = m
	}
	m[d] = struct{}{}
	sessionRegistry.mu.Unlock()
	// A session dropped without Close leaves the registry when it is
	// collected.
	runtime.AddCleanup(s, func(d *sessionDebug) { d.unregister() }, d)
	return d
}

func (d *sessionDebug) unregister() {
	if d == nil {
		return
	}
	sessionRegistry.mu.Lock()
	if m := sessionRegistry.byGoro[d.goid]; m != nil {
		delete(m, d)
		if len(m) == 0 {
			delete(sessionRegistry.byGoro, d.goid)
		}
	}
	sessionRegistry.mu.Unlock()
}

// othersHolding names what another session of this goroutine, on the
// same database, has open, or is "".
func (d *sessionDebug) othersHolding() string {
	if d == nil {
		return ""
	}
	for _, o := range goroSessions(d.goid) {
		if o == d || o.db != d.db {
			continue
		}
		if s := o.s.Value(); s != nil {
			if h := s.holding(); h != "" {
				return h + " of another session of this goroutine" + s.openedAt()
			}
		}
	}
	return ""
}

func goroSessions(goid int) []*sessionDebug {
	sessionRegistry.mu.Lock()
	defer sessionRegistry.mu.Unlock()
	var out []*sessionDebug
	for d := range sessionRegistry.byGoro[goid] {
		out = append(out, d)
	}
	return out
}

func (d *sessionDebug) doubleClose(op string) {
	if d == nil {
		return
	}
	panic(fmt.Sprintf("ramflextree SessionDebug: %s called twice on the same transaction", op))
}

// checkOwner panics, in debug mode, if the calling goroutine is not the
// one that made the session.
func (s *SessionPerGoro) checkOwner() {
	if s == nil || s.dbg == nil {
		return
	}
	if g := goroNumber(); g != s.dbg.goid {
		panic(fmt.Sprintf("ramflextree SessionDebug: a SessionPerGoro made by goroutine %d was used by goroutine %d: each goroutine must use its own session", s.dbg.goid, g))
	}
}

// openedAt says, in debug mode, where the session's innermost open
// transaction began.
func (s *SessionPerGoro) openedAt() string {
	if s == nil || s.dbg == nil || len(s.dbg.ops) == 0 {
		return ""
	}
	r := s.dbg.ops[len(s.dbg.ops)-1]
	return fmt.Sprintf(" (%s opened at:\n%s)", r.op, r.stack)
}

// sessionDebugCheckClose panics if a session of the calling goroutine
// has a transaction open on db: Close would wait for it.
func sessionDebugCheckClose(db *FlexDB) {
	if !SessionDebug {
		return
	}
	for _, d := range goroSessions(goroNumber()) {
		if d.db != db {
			continue
		}
		if s := d.s.Value(); s != nil {
			if h := s.holding(); h != "" {
				panic(fmt.Sprintf("ramflextree SessionDebug: db.Close called by a goroutine whose session has %s open: Close would wait for it%s", h, s.openedAt()))
			}
		}
	}
}
