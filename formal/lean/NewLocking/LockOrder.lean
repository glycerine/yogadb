/-
Rule L1 of NEW_LOCKING.md: locks are acquired in strictly increasing rank.

Part 1 proves, for any locks, threads and rank function, that this rule
leaves no deadlocked set of threads. It allows one kind of exception, needed
for the view group: a thread may wait out of order on a lock whose holder is
never itself blocked.

Part 2 lists the locks of section 4 and the acquisition order of every
operation in section 5, and proves each order is strictly increasing.
-/
namespace NewLocking

/-! ## Part 1: ranked acquisition cannot deadlock -/

/-- A snapshot of who holds which lock and who is blocked on which lock. -/
structure LockState (T L : Type) where
  holder : L → Option T
  waits : T → Option L

variable {T L : Type}

/-- Rule L1: a thread blocked on `l` holds only locks of lower rank. -/
def Ordered (rank : L → Nat) (s : LockState T L) : Prop :=
  ∀ t l l', s.waits t = some l → s.holder l' = some t → rank l' < rank l

/-- A deadlocked set: not empty, and every member is blocked on a lock held
by a member. -/
def Deadlocked (s : LockState T L) (ts : List T) : Prop :=
  ts ≠ [] ∧ ∀ t, t ∈ ts → ∃ l u, s.waits t = some l ∧ s.holder l = some u ∧ u ∈ ts

theorem exists_max (f : T → Nat) (ts : List T) (h : ts ≠ []) :
    ∃ t, t ∈ ts ∧ ∀ u, u ∈ ts → f u ≤ f t := by
  induction ts with
  | nil => exact absurd rfl h
  | cons a rest ih =>
    by_cases hr : rest = []
    · subst hr
      exact ⟨a, by simp, by intro u hu; simp at hu; subst hu; exact Nat.le_refl _⟩
    · obtain ⟨m, hm, hmax⟩ := ih hr
      by_cases hc : f m ≤ f a
      · refine ⟨a, by simp, ?_⟩
        intro u hu
        rcases List.mem_cons.mp hu with rfl | hu
        · exact Nat.le_refl _
        · exact Nat.le_trans (hmax u hu) hc
      · refine ⟨m, List.mem_cons_of_mem _ hm, ?_⟩
        intro u hu
        rcases List.mem_cons.mp hu with rfl | hu
        · omega
        · exact hmax u hu

/-- The rank of the lock a thread is blocked on (0 if it is not blocked). -/
def waitRank (rank : L → Nat) (s : LockState T L) (t : T) : Nat :=
  match s.waits t with
  | some l => rank l
  | none => 0

/-- **Ranked acquisition leaves no deadlocked set.** -/
theorem no_deadlock (rank : L → Nat) (s : LockState T L) (h : Ordered rank s)
    (ts : List T) : ¬ Deadlocked s ts := by
  intro ⟨hne, hdl⟩
  obtain ⟨t, ht, hmax⟩ := exists_max (waitRank rank s) ts hne
  obtain ⟨l, u, hw, hh, hu⟩ := hdl t ht
  obtain ⟨l2, u2, hw2, _, _⟩ := hdl u hu
  have hlt : rank l < rank l2 := h u l2 l hw2 hh
  have hle := hmax u hu
  simp only [waitRank, hw, hw2] at hle
  omega

/-- Rule L1 with exceptions. `Exempt t l` marks a wait that is allowed to
be out of rank order. -/
def OrderedExcept (rank : L → Nat) (Exempt : T → L → Prop) (s : LockState T L) : Prop :=
  ∀ t l l', s.waits t = some l → s.holder l' = some t → rank l' < rank l ∨ Exempt t l

/-- An exempt wait is safe when the holder of the awaited lock is not blocked. -/
def ExemptSafe (Exempt : T → L → Prop) (s : LockState T L) : Prop :=
  ∀ t l u, Exempt t l → s.waits t = some l → s.holder l = some u → s.waits u = none

/-- **Ranked acquisition with safe exceptions leaves no deadlocked set.** -/
theorem no_deadlock_except (rank : L → Nat) (Exempt : T → L → Prop) (s : LockState T L)
    (h : OrderedExcept rank Exempt s) (hsafe : ExemptSafe Exempt s)
    (ts : List T) : ¬ Deadlocked s ts := by
  intro ⟨hne, hdl⟩
  obtain ⟨t, ht, hmax⟩ := exists_max (waitRank rank s) ts hne
  obtain ⟨l, u, hw, hh, hu⟩ := hdl t ht
  obtain ⟨l2, v, hw2, hh2, hv⟩ := hdl u hu
  rcases h u l2 l hw2 hh with hlt | hex
  · have hle := hmax u hu
    simp only [waitRank, hw, hw2] at hle
    omega
  · have hnone := hsafe u l2 v hex hw2 hh2
    obtain ⟨l3, _, hw3, _, _⟩ := hdl v hv
    rw [hnone] at hw3
    cases hw3

/-- If every thread follows a rank-sorted plan (a list of locks it takes in
order, possibly releasing some early), apart from exempt waits, then rule
L1 holds apart from those waits. -/
theorem ordered_of_plans (rank : L → Nat) (Exempt : T → L → Prop) (s : LockState T L)
    (plan : T → List L)
    (hsorted : ∀ t, (plan t).Pairwise (fun a b => rank a < rank b))
    (hpos : ∀ t l, s.waits t = some l → Exempt t l ∨
      ∃ pre post, plan t = pre ++ l :: post ∧ ∀ l', s.holder l' = some t → l' ∈ pre) :
    OrderedExcept rank Exempt s := by
  intro t l l' hw hh
  rcases hpos t l hw with hex | ⟨pre, post, hplan, hheld⟩
  · exact Or.inr hex
  · have hs := hsorted t
    rw [hplan, List.pairwise_append] at hs
    exact Or.inl (hs.2.2 l' (hheld l' hh) l (by simp))

/-! ## Part 2: the locks and operations of NEW_LOCKING.md -/

/-- The locks of section 4, with `W` write stripes, `S` read stripes and
`N` memtable shards. -/
inductive YLock (W S N : Nat) where
  | viewTurn
  | viewMu
  | flushMu
  | writeMu
  | wsweepGate
  | wstripe (i : Fin W)
  /-- Rule R1. Not a mutex: it is "held" by the readers registered at the
  read gate, from when one registers until it has its stripe, and a
  sweeper of the read stripes waits for it to be free before it locks
  the gate. Like a lock of the view group, it is attributed to any one of
  the threads that hold it. -/
  | readTurn
  | sweepGate
  | stripe (i : Fin S)
  | shard (j : Fin N)
  | leaf (c : Nat)

/-- Ranks. All shards share one rank and all leaves share one rank, so rule
L1 also forbids holding two shards, or two leaves, at once (rule L4). -/
def YLock.rank {W S N : Nat} : YLock W S N → Nat
  | .viewTurn => 0
  | .viewMu => 1
  | .flushMu => 2
  | .writeMu => 3
  | .wsweepGate => 4
  | .wstripe i => 5 + i.val
  | .readTurn => 5 + W
  | .sweepGate => 6 + W
  | .stripe i => 7 + W + i.val
  | .shard _ => 7 + W + S
  | .leaf _ => 8 + W + S

/-- Every write stripe, in index order: a write-stripe sweep. -/
def allW (W S N : Nat) : List (YLock W S N) := (List.finRange W).map YLock.wstripe

/-- Every read stripe, in index order: a read-stripe sweep. -/
def allS (W S N : Nat) : List (YLock W S N) := (List.finRange S).map YLock.stripe

/-- The operations of section 5. `i` is a write stripe, `r` a read stripe,
`j` a shard, `c` a leaf. -/
inductive Op (W S N : Nat) where
  /-- Put or Delete: the VLOG append for a large value. -/
  | putVlog (i : Fin W) (c : Nat)
  /-- Put or Delete: the MEMWAL append and memtable insert. -/
  | put (i : Fin W) (j : Fin N) (c : Nat)
  | merge (i : Fin W) (r : Fin S) (j : Fin N) (c : Nat)
  | get (r : Fin S) (j : Fin N) (c : Nat)
  /-- Ordered Find, Len, Batch commit. -/
  | stopWriters (r : Fin S) (j : Fin N) (c : Nat)
  /-- The first View in: it opens the group. -/
  | viewOpen
  /-- A View joining an open group. -/
  | viewJoin
  /-- A View reading, holding the group's locks. -/
  | viewBody (j : Fin N) (c : Nat)
  /-- One chunk of a flush. Between two chunks the flusher may let `flushMu`
  go to a waiting View or maintenance operation and wait, holding nothing,
  until it has been taken (`FYield` in `NewLocking.tla`): right after a
  chunk, or at the end of the pause it gives readers, which a View that
  starts waiting cuts short (`FPause`). A chunk also ends early, at the next
  group, once one is waiting. The pause takes no lock and is bounded, so it
  adds nothing to this plan. Each chunk is an install of its own, and a View
  between chunks reads a partly installed frozen memtable, which
  `view_install` in `Layers.lean` shows reads the same as before the
  installs. -/
  | install
  | rotate
  | maintenance

open YLock in
/-- The locks an operation takes, in the order it takes them. A thread on a
slow path locks `viewTurn` first; a thread that sees a sweep announced locks
and unlocks the matching gate before its stripe, and at the read gate it
registers first (`readTurn`). A sweeper of the read stripes waits for
`readTurn` before the gate (rule R1). -/
def Op.plan {W S N : Nat} : Op W S N → List (YLock W S N)
  | .putVlog i c => [viewTurn, wsweepGate, wstripe i, leaf c]
  | .put i j c => [viewTurn, wsweepGate, wstripe i, shard j, leaf c]
  | .merge i r j c =>
      [viewTurn, wsweepGate, wstripe i, readTurn, sweepGate, stripe r, shard j, leaf c]
  | .get r j c => [readTurn, sweepGate, stripe r, shard j, leaf c]
  | .stopWriters r j c =>
      [viewTurn, writeMu, wsweepGate] ++ allW W S N
        ++ [readTurn, sweepGate, stripe r, shard j, leaf c]
  | .viewOpen => [viewTurn, viewMu, flushMu, writeMu, wsweepGate] ++ allW W S N
  | .viewJoin => [viewTurn, viewMu]
  | .viewBody j c => [flushMu, writeMu, wsweepGate] ++ allW W S N ++ [shard j, leaf c]
  | .install => [flushMu, readTurn, sweepGate] ++ allS W S N
  | .rotate =>
      [flushMu, writeMu, wsweepGate] ++ allW W S N ++ [readTurn, sweepGate] ++ allS W S N
  | .maintenance =>
      [viewTurn, flushMu, writeMu, wsweepGate] ++ allW W S N
        ++ [readTurn, sweepGate] ++ allS W S N

/-- A segment: a rank-sorted list whose ranks all lie in `[lo, hi)`. -/
def Seg {W S N : Nat} (lo hi : Nat) (l : List (YLock W S N)) : Prop :=
  l.Pairwise (fun a b => a.rank < b.rank) ∧ ∀ a, a ∈ l → lo ≤ a.rank ∧ a.rank < hi

theorem Seg.nil {W S N : Nat} (lo hi : Nat) : Seg lo hi ([] : List (YLock W S N)) :=
  ⟨List.Pairwise.nil, by intro a h; cases h⟩

theorem Seg.cons {W S N : Nat} {lo hi : Nat} (a : YLock W S N) {l : List (YLock W S N)}
    (hlo : lo ≤ a.rank) (h : Seg (a.rank + 1) hi l) (hhi : a.rank < hi) :
    Seg lo hi (a :: l) := by
  refine ⟨List.pairwise_cons.mpr ⟨?_, h.1⟩, ?_⟩
  · intro b hb
    have := (h.2 b hb).1
    omega
  · intro b hb
    rcases List.mem_cons.mp hb with rfl | hb
    · exact ⟨hlo, hhi⟩
    · have := h.2 b hb
      omega

theorem Seg.append {W S N : Nat} {lo mid hi : Nat} {l1 l2 : List (YLock W S N)}
    (h1 : Seg lo mid l1) (h2 : Seg mid hi l2) (hlm : lo ≤ mid) (hmh : mid ≤ hi) :
    Seg lo hi (l1 ++ l2) := by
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

/-- A write-stripe sweep is a segment. -/
theorem segW (W S N : Nat) : Seg 5 (5 + W) (allW W S N) := by
  refine ⟨?_, ?_⟩
  · unfold allW
    rw [List.pairwise_map]
    exact (List.pairwise_lt_finRange W).imp (by intro a b hab; simp only [YLock.rank]; omega)
  · intro l h
    unfold allW at h
    obtain ⟨i, _, rfl⟩ := List.mem_map.mp h
    simp only [YLock.rank]
    omega

/-- A read-stripe sweep is a segment. -/
theorem segS (W S N : Nat) : Seg (7 + W) (7 + W + S) (allS W S N) := by
  refine ⟨?_, ?_⟩
  · unfold allS
    rw [List.pairwise_map]
    exact (List.pairwise_lt_finRange S).imp (by intro a b hab; simp only [YLock.rank]; omega)
  · intro l h
    unfold allS at h
    obtain ⟨i, _, rfl⟩ := List.mem_map.mp h
    simp only [YLock.rank]
    omega

theorem Seg.weaken {W S N : Nat} {lo hi lo' hi' : Nat} {l : List (YLock W S N)}
    (h : Seg lo hi l) (hlo : lo' ≤ lo) (hhi : hi ≤ hi') : Seg lo' hi' l :=
  ⟨h.1, by intro a ha; have := h.2 a ha; omega⟩

theorem Seg.thenW {W S N : Nat} {lo hi : Nat} {l : List (YLock W S N)}
    (h : Seg (5 + W) hi l) (hlo : lo ≤ 5) (hhi : 5 + W ≤ hi) :
    Seg lo hi (allW W S N ++ l) :=
  Seg.append ((segW W S N).weaken hlo (Nat.le_refl _)) h (by omega) hhi

theorem Seg.thenS {W S N : Nat} {lo hi : Nat} {l : List (YLock W S N)}
    (h : Seg (7 + W + S) hi l) (hlo : lo ≤ 7 + W) (hhi : 7 + W + S ≤ hi) :
    Seg lo hi (allS W S N ++ l) :=
  Seg.append ((segS W S N).weaken hlo (Nat.le_refl _)) h (by omega) hhi

/-- Every plan is one segment. -/
theorem plan_seg {W S N : Nat} (op : Op W S N) : Seg 0 (9 + W + S) op.plan := by
  cases op <;>
    simp only [Op.plan, List.cons_append, List.nil_append, List.append_assoc] <;>
    repeat (first
      | exact Seg.nil _ _
      | exact (segW W S N).weaken (by simp only [YLock.rank]; omega) (by omega)
      | exact (segS W S N).weaken (by simp only [YLock.rank]; omega) (by omega)
      | refine Seg.thenW ?_ (by simp only [YLock.rank]; omega) (by omega)
      | refine Seg.thenS ?_ (by simp only [YLock.rank]; omega) (by omega)
      | refine Seg.cons _ (by simp only [YLock.rank]; omega) ?_ (by simp only [YLock.rank]; omega))

/-- **Every operation of section 5 obeys rule L1.** -/
theorem plan_sorted {W S N : Nat} (op : Op W S N) :
    op.plan.Pairwise (fun a b => a.rank < b.rank) :=
  (plan_seg op).1

/-- A View leaving its group waits for `viewMu` while the group still holds
its locks: the one out-of-order wait in the design. -/
def ViewExit {W S N : Nat} (isViewer : T → Prop) (t : T) (l : YLock W S N) : Prop :=
  isViewer t ∧ l = YLock.viewMu

/-- **No deadlock among the locks of NEW_LOCKING.md.** Every thread is
running one of the operations of section 5; a blocked thread is blocked on a
lock of its plan and holds only locks that come earlier in it. The exception
is a View leaving its group, and for it we need that whoever holds `viewMu`
is not itself blocked (it is another View joining or leaving, which blocks on
nothing while it holds `viewMu` and the group is open).

A lock held by a view group is attributed to any one of its members; the
theorem holds whichever is chosen. -/
theorem yoga_no_deadlock {W S N : Nat} (s : LockState T (YLock W S N))
    (op : T → Op W S N) (isViewer : T → Prop)
    (hpos : ∀ t l, s.waits t = some l → ViewExit isViewer t l ∨
      ∃ pre post, (op t).plan = pre ++ l :: post ∧ ∀ l', s.holder l' = some t → l' ∈ pre)
    (hexit : ∀ t u, isViewer t → s.waits t = some YLock.viewMu →
      s.holder YLock.viewMu = some u → s.waits u = none)
    (ts : List T) : ¬ Deadlocked s ts :=
  no_deadlock_except YLock.rank (ViewExit isViewer) s
    (ordered_of_plans YLock.rank (ViewExit isViewer) s (fun t => (op t).plan)
      (fun t => plan_sorted (op t)) hpos)
    (by
      intro t l u hex hw hh
      obtain ⟨hv, rfl⟩ := hex
      exact hexit t u hv hw hh)
    ts

end NewLocking
