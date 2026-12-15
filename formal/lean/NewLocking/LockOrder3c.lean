/-
The lock order as the code has it since MVCC.md step 3c (locks.go): Views
read the memtable at a snapshot. `LockOrder.lean` has the order of
NEW_LOCKING.md, in which a view group stops the writers and holds flushMu;
the code kept that order for the wormhole memtable until it was removed
(29c1bb4), and no longer has it. Here:

* `viewGate` is a lock of its own, between `viewMu` and `flushMu`. The view
  group holds it and nothing else; a maintenance operation takes it first.
* A writer takes no turnstile (1e9974c): a Put that waits for a write
  stripe, and an operation that waits for `writeMu`, would else hold every
  new View at the turnstile for as long as a WriteTx runs.
* A View reads published copies with no lock, and takes a read stripe for
  the two things it reads in place: an interval it must load, and the row
  it pins for a Find with LAZY_SMALL.
* A WriteTx may begin inside a View: it then takes `flushMu` and the locks
  after it while its thread holds `viewGate` for the group.

Part 1 proves each of these orders strictly increasing in rank, and so,
by `no_deadlock_except`, that no set of threads is deadlocked.

Part 2 is the guard of the lower layer's working copy (the sparse index
tree and the rows of a cached interval, which the flusher changes in
place). Whoever changes it holds `flushMu` and every read stripe; whoever
reads it in place holds `flushMu` or a read stripe. So a writer and a
reader in place always share a mutex. A View's Find with LAZY_SMALL read it
holding neither, until 30258a8: `viewFindLazy_old_unguarded`.
-/
import NewLocking.LockOrder

namespace NewLocking

/-- The locks of locks.go, with `W` write stripes, `S` read stripes and `N`
memtable shards. -/
inductive ZLock (W S N : Nat) where
  | viewTurn
  | viewMu
  | viewGate
  | flushMu
  | writeMu
  | wsweepGate
  | wstripe (i : Fin W)
  | readTurn
  | sweepGate
  | stripe (i : Fin S)
  | shard (j : Fin N)
  | leaf (c : Nat)

def ZLock.rank {W S N : Nat} : ZLock W S N → Nat
  | .viewTurn => 0
  | .viewMu => 1
  | .viewGate => 2
  | .flushMu => 3
  | .writeMu => 4
  | .wsweepGate => 5
  | .wstripe i => 6 + i.val
  | .readTurn => 6 + W
  | .sweepGate => 7 + W
  | .stripe i => 8 + W + i.val
  | .shard _ => 8 + W + S
  | .leaf _ => 9 + W + S

/-- Every write stripe, in index order. -/
def zallW (W S N : Nat) : List (ZLock W S N) := (List.finRange W).map ZLock.wstripe

/-- Every read stripe, in index order. -/
def zallS (W S N : Nat) : List (ZLock W S N) := (List.finRange S).map ZLock.stripe

/-- The operations. `i` is a write stripe, `r` a read stripe, `j` a shard,
`c` a leaf. -/
inductive Op3 (W S N : Nat) where
  /-- Put or Delete. On the slow path it passes the write-sweep gate. -/
  | put (i : Fin W) (j : Fin N) (c : Nat)
  /-- Merge: the old value is read under a read stripe. -/
  | merge (i : Fin W) (r : Fin S) (j : Fin N) (c : Nat)
  /-- Get, or Find(Exact), with a read stripe. -/
  | get (r : Fin S) (j : Fin N) (c : Nat)
  /-- Get, or Find(Exact), on the fast path: published copies only. -/
  | getFast
  /-- Batch commit, LenExact: the writers stopped, and one read stripe. -/
  | stopWriters (r : Fin S) (j : Fin N) (c : Nat)
  /-- The first View in: it opens the group. -/
  | viewOpen
  /-- A View joining an open group. -/
  | viewJoin
  /-- A View reading published copies, the group holding `viewGate`. -/
  | viewRead
  /-- A View reading the lower layer in place: an interval neither cached
  nor located (lfRows), or the row a Find with LAZY_SMALL pins
  (findZeroCopy). -/
  | viewRows (r : Fin S) (c : Nat)
  /-- A WriteTx begun inside a View. -/
  | viewUpdate
  /-- A WriteTx: from its begin, which may install and rotate, to its end. -/
  | writeTx
  /-- One chunk of a flush. -/
  | install
  /-- A rotation: doFlush's, or Sync's swap of the spare. -/
  | rotate
  | maintenance

open ZLock in
/-- The locks an operation takes, in the order it takes them. -/
def Op3.plan {W S N : Nat} : Op3 W S N → List (ZLock W S N)
  | .put i j c => [wsweepGate, wstripe i, shard j, leaf c]
  | .merge i r j c => [wsweepGate, wstripe i, readTurn, sweepGate, stripe r, shard j, leaf c]
  | .get r j c => [readTurn, sweepGate, stripe r, shard j, leaf c]
  | .getFast => []
  | .stopWriters r j c =>
      [writeMu, wsweepGate] ++ zallW W S N ++ [readTurn, sweepGate, stripe r, shard j, leaf c]
  | .viewOpen => [viewTurn, viewMu, viewGate]
  | .viewJoin => [viewTurn, viewMu]
  | .viewRead => [viewGate]
  | .viewRows r c => [viewGate, readTurn, sweepGate, stripe r, leaf c]
  | .viewUpdate =>
      [viewGate, flushMu, writeMu, wsweepGate] ++ zallW W S N ++ [readTurn, sweepGate] ++ zallS W S N
  | .writeTx =>
      [flushMu, writeMu, wsweepGate] ++ zallW W S N ++ [readTurn, sweepGate] ++ zallS W S N
  | .install => [flushMu, readTurn, sweepGate] ++ zallS W S N
  | .rotate =>
      [flushMu, writeMu, wsweepGate] ++ zallW W S N ++ [readTurn, sweepGate] ++ zallS W S N
  | .maintenance =>
      [viewTurn, viewGate, flushMu, writeMu, wsweepGate] ++ zallW W S N
        ++ [readTurn, sweepGate] ++ zallS W S N

/-! ## Part 1: every plan is rank-sorted -/

/-- A segment: a rank-sorted list whose ranks all lie in `[lo, hi)`. -/
def ZSeg {W S N : Nat} (lo hi : Nat) (l : List (ZLock W S N)) : Prop :=
  l.Pairwise (fun a b => a.rank < b.rank) ∧ ∀ a, a ∈ l → lo ≤ a.rank ∧ a.rank < hi

theorem ZSeg.nil {W S N : Nat} (lo hi : Nat) : ZSeg lo hi ([] : List (ZLock W S N)) :=
  ⟨List.Pairwise.nil, by intro a h; cases h⟩

theorem ZSeg.cons {W S N : Nat} {lo hi : Nat} (a : ZLock W S N) {l : List (ZLock W S N)}
    (hlo : lo ≤ a.rank) (h : ZSeg (a.rank + 1) hi l) (hhi : a.rank < hi) :
    ZSeg lo hi (a :: l) := by
  refine ⟨List.pairwise_cons.mpr ⟨?_, h.1⟩, ?_⟩
  · intro b hb
    have := (h.2 b hb).1
    omega
  · intro b hb
    rcases List.mem_cons.mp hb with rfl | hb
    · exact ⟨hlo, hhi⟩
    · have := h.2 b hb
      omega

theorem ZSeg.append {W S N : Nat} {lo mid hi : Nat} {l1 l2 : List (ZLock W S N)}
    (h1 : ZSeg lo mid l1) (h2 : ZSeg mid hi l2) (hlm : lo ≤ mid) (hmh : mid ≤ hi) :
    ZSeg lo hi (l1 ++ l2) := by
  refine ⟨List.pairwise_append.mpr ⟨h1.1, h2.1, ?_⟩, ?_⟩
  · intro a ha b hb
    have := (h1.2 a ha).2
    have := (h2.2 b hb).1
    omega
  · intro a ha
    rcases List.mem_append.mp ha with ha | ha
    · have := h1.2 a ha
      omega
    · have := h2.2 a ha
      omega

theorem zsegW (W S N : Nat) : ZSeg 6 (6 + W) (zallW W S N) := by
  refine ⟨?_, ?_⟩
  · unfold zallW
    rw [List.pairwise_map]
    exact (List.pairwise_lt_finRange W).imp (by intro a b hab; simp only [ZLock.rank]; omega)
  · intro l h
    unfold zallW at h
    obtain ⟨i, _, rfl⟩ := List.mem_map.mp h
    simp only [ZLock.rank]
    omega

theorem zsegS (W S N : Nat) : ZSeg (8 + W) (8 + W + S) (zallS W S N) := by
  refine ⟨?_, ?_⟩
  · unfold zallS
    rw [List.pairwise_map]
    exact (List.pairwise_lt_finRange S).imp (by intro a b hab; simp only [ZLock.rank]; omega)
  · intro l h
    unfold zallS at h
    obtain ⟨i, _, rfl⟩ := List.mem_map.mp h
    simp only [ZLock.rank]
    omega

theorem ZSeg.weaken {W S N : Nat} {lo hi lo' hi' : Nat} {l : List (ZLock W S N)}
    (h : ZSeg lo hi l) (hlo : lo' ≤ lo) (hhi : hi ≤ hi') : ZSeg lo' hi' l :=
  ⟨h.1, by intro a ha; have := h.2 a ha; omega⟩

theorem ZSeg.thenW {W S N : Nat} {lo hi : Nat} {l : List (ZLock W S N)}
    (h : ZSeg (6 + W) hi l) (hlo : lo ≤ 6) (hhi : 6 + W ≤ hi) :
    ZSeg lo hi (zallW W S N ++ l) :=
  ZSeg.append ((zsegW W S N).weaken hlo (Nat.le_refl _)) h (by omega) hhi

theorem ZSeg.thenS {W S N : Nat} {lo hi : Nat} {l : List (ZLock W S N)}
    (h : ZSeg (8 + W + S) hi l) (hlo : lo ≤ 8 + W) (hhi : 8 + W + S ≤ hi) :
    ZSeg lo hi (zallS W S N ++ l) :=
  ZSeg.append ((zsegS W S N).weaken hlo (Nat.le_refl _)) h (by omega) hhi

/-- Every plan is one segment. -/
theorem plan3_seg {W S N : Nat} (op : Op3 W S N) : ZSeg 0 (10 + W + S) op.plan := by
  cases op <;>
    simp only [Op3.plan, List.cons_append, List.nil_append, List.append_assoc] <;>
    repeat (first
      | exact ZSeg.nil _ _
      | exact (zsegW W S N).weaken (by simp only [ZLock.rank]; omega) (by omega)
      | exact (zsegS W S N).weaken (by simp only [ZLock.rank]; omega) (by omega)
      | refine ZSeg.thenW ?_ (by simp only [ZLock.rank]; omega) (by omega)
      | refine ZSeg.thenS ?_ (by simp only [ZLock.rank]; omega) (by omega)
      | refine ZSeg.cons _ (by simp only [ZLock.rank]; omega) ?_ (by simp only [ZLock.rank]; omega))

/-- **Every operation of the code obeys rule L1.** -/
theorem plan3_sorted {W S N : Nat} (op : Op3 W S N) :
    op.plan.Pairwise (fun a b => a.rank < b.rank) :=
  (plan3_seg op).1

variable {T : Type}

/-- A View leaving its group waits for `viewMu` while the group still
holds `viewGate`: the one out-of-order wait. -/
def ViewExit3 {W S N : Nat} (isViewer : T → Prop) (t : T) (l : ZLock W S N) : Prop :=
  isViewer t ∧ l = ZLock.viewMu

/-- **No deadlock among the locks of locks.go.** Every thread is running
one of the operations above; a blocked thread is blocked on a lock of its
plan and holds only locks that come earlier in it. The exception is a View
leaving its group, and for it we need that whoever holds `viewMu` is not
itself blocked: `ViewExitNeverWaits` in `formal/tla/ViewGate.tla`.

Not a lock, and so not here: the grace period a frozen memtable's install
waits for, which is a wait for the open Views. Whoever waits for one holds
`flushMu` alone and lets it go to a counted waiter (`ViewGate.tla`,
`NoGraceWaitHoldingLocks`, `TxBegins`). -/
theorem yoga3_no_deadlock {W S N : Nat} (s : LockState T (ZLock W S N))
    (op : T → Op3 W S N) (isViewer : T → Prop)
    (hpos : ∀ t l, s.waits t = some l → ViewExit3 isViewer t l ∨
      ∃ pre post, (op t).plan = pre ++ l :: post ∧ ∀ l', s.holder l' = some t → l' ∈ pre)
    (hexit : ∀ t u, isViewer t → s.waits t = some ZLock.viewMu →
      s.holder ZLock.viewMu = some u → s.waits u = none)
    (ts : List T) : ¬ Deadlocked s ts :=
  no_deadlock_except ZLock.rank (ViewExit3 isViewer) s
    (ordered_of_plans ZLock.rank (ViewExit3 isViewer) s (fun t => (op t).plan)
      (fun t => plan3_sorted (op t)) hpos)
    (by
      intro t l u hex hw hh
      obtain ⟨hv, rfl⟩ := hex
      exact hexit t u hv hw hh)
    ts

/-! ## Part 2: the guard of the lower layer's working copy -/

/-- The operation changes the lower layer's working copy: the sparse index
tree, the rows of a cached interval. -/
def Op3.writesLower {W S N : Nat} : Op3 W S N → Bool
  | .install | .rotate | .maintenance | .writeTx | .viewUpdate => true
  | _ => false

/-- The operation reads that working copy in place, not a published copy
of it. -/
def Op3.readsLower {W S N : Nat} : Op3 W S N → Bool
  | .merge _ _ _ _ | .get _ _ _ | .stopWriters _ _ _ | .viewRows _ _ => true
  | .install | .rotate | .maintenance | .writeTx | .viewUpdate => true
  | _ => false

theorem mem_zallS {W S N : Nat} (r : Fin S) : ZLock.stripe r ∈ zallS W S N :=
  List.mem_map.mpr ⟨r, List.mem_finRange r, rfl⟩

/-- Whoever changes the working copy holds `flushMu`. -/
theorem writer_holds_flushMu {W S N : Nat} (a : Op3 W S N) (h : a.writesLower = true) :
    ZLock.flushMu ∈ a.plan := by
  cases a <;> simp [Op3.writesLower] at h <;> simp [Op3.plan]

/-- Whoever changes the working copy holds every read stripe. -/
theorem writer_holds_stripes {W S N : Nat} (a : Op3 W S N) (h : a.writesLower = true)
    (r : Fin S) : ZLock.stripe r ∈ a.plan := by
  cases a <;> simp [Op3.writesLower] at h <;>
    simp only [Op3.plan, List.mem_append, List.mem_cons] <;>
    exact Or.inr (mem_zallS r)

/-- Whoever reads the working copy in place holds `flushMu` or a read
stripe. -/
theorem reader_holds_guard {W S N : Nat} (b : Op3 W S N) (h : b.readsLower = true) :
    ZLock.flushMu ∈ b.plan ∨ ∃ r : Fin S, ZLock.stripe r ∈ b.plan := by
  cases b <;> simp [Op3.readsLower] at h
  case merge i r j c => exact Or.inr ⟨r, by simp [Op3.plan]⟩
  case get r j c => exact Or.inr ⟨r, by simp [Op3.plan]⟩
  case stopWriters r j c => exact Or.inr ⟨r, by simp [Op3.plan]⟩
  case viewRows r c => exact Or.inr ⟨r, by simp [Op3.plan]⟩
  case viewUpdate => exact Or.inl (by simp [Op3.plan])
  case writeTx => exact Or.inl (by simp [Op3.plan])
  case install => exact Or.inl (by simp [Op3.plan])
  case rotate => exact Or.inl (by simp [Op3.plan])
  case maintenance => exact Or.inl (by simp [Op3.plan])

/-- **The working copy is guarded.** An operation that changes it and one
that reads it in place both hold some one mutex, so two threads are never
at those at once. -/
theorem lower_guarded {W S N : Nat} (a b : Op3 W S N)
    (ha : a.writesLower = true) (hb : b.readsLower = true) :
    ∃ l, l ∈ a.plan ∧ l ∈ b.plan := by
  rcases reader_holds_guard b hb with hf | ⟨r, hr⟩
  · exact ⟨ZLock.flushMu, writer_holds_flushMu a ha, hf⟩
  · exact ⟨ZLock.stripe r, writer_holds_stripes a ha r, hr⟩

/-- Reading only published copies takes no part in this: these operations
hold no lock that an install holds. -/
theorem published_readers_share_nothing {W S N : Nat} (l : ZLock W S N) :
    (l ∈ (Op3.getFast : Op3 W S N).plan → False) ∧
    (l ∈ (Op3.viewRead : Op3 W S N).plan → l ∉ (Op3.install : Op3 W S N).plan) := by
  refine ⟨by simp [Op3.plan], ?_⟩
  intro h
  simp only [Op3.plan, List.mem_singleton] at h
  subst h
  simp [Op3.plan, zallS]

/-- The bug of TestYogaDBAPI run 11, fixed in 30258a8. A View's Find with
LAZY_SMALL looked its key up in the working copy holding what a View holds,
`viewGate`: no lock of an install. -/
theorem viewFindLazy_old_unguarded {W S N : Nat} (l : ZLock W S N)
    (h : l ∈ ([ZLock.viewGate] : List (ZLock W S N))) :
    l ∉ (Op3.install : Op3 W S N).plan := by
  simp only [List.mem_singleton] at h
  subst h
  simp [Op3.plan, zallS]

end NewLocking
