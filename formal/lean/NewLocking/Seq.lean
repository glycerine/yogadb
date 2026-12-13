/-
Lock-free reads of an interval's bytes on disk (MVCC.md, section 8.1): a
Get that misses the interval cache reads the interval's page from the
place its anchor's published location names, with no lock, while the
flusher writes pages, moves them, and frees and reuses their space.

The writer stamps each location it publishes with a counter (in the code
the anchor's write sequence and the FlexSpace GC generation, which only
grow), and never writes a cell of a published location whose stamp is the
counter's value: to rewrite, move or free such a page it bumps the counter
first. A reader reads the counter, loads the location, copies its cells
one at a time (pread into its own buffer, with writes in between), and
reads the counter again; it keeps the copy only if both reads give the
location's stamp.

Theorem `accepted_reads_published`, for any number of readers and any
interleaving: a copy a reader keeps is the location's contents as
published. No grace period is needed for the space: a reader that may
have read reused space throws its copy away. Theorem
`installed_reads_current`: a kept copy checked again against the counter
is the page's contents now, so a reader may cache it.

No Mathlib; core Lean 4 only.
-/
set_option linter.unusedSectionVars false

namespace NewLocking.Seq

def setF {α β : Type} [DecidableEq α] (f : α → β) (a : α) (b : β) : α → β :=
  fun x => if x = a then b else f x

@[simp] theorem setF_same {α β : Type} [DecidableEq α] (f : α → β) (a : α) (b : β) :
    setF f a b a = b := by simp [setF]

@[simp] theorem setF_ne {α β : Type} [DecidableEq α] (f : α → β) {a x : α} (b : β)
    (h : x ≠ a) : setF f a b x = f x := by simp [setF, h]

/-- A published location: its cells, the stamp it was published with,
and (ghost) its contents then. -/
structure Loc where
  cells : List Nat
  stamp : Nat
  data : Nat → Nat

inductive RPh where
  | idle | loaded | copied | kept | dropped
deriving DecidableEq

/-- A reader: the counter it read first, the location it loaded, the
cells it has still to copy, and its copy. -/
structure Rd where
  ph : RPh
  c1 : Nat
  L : Loc
  todo : List Nat
  buf : Nat → Nat

structure St (R : Type) where
  mem : Nat → Nat
  c : Nat
  cur : Loc
  /-- (ghost) every location ever published -/
  pub : Loc → Prop
  r : R → Rd

variable {R : Type} [DecidableEq R]

inductive Step : St R → St R → Prop
  /-- Write cell `x`, in no published location stamped with the counter. -/
  | write (s : St R) (x v : Nat) :
      (∀ L, s.pub L → L.stamp = s.c → x ∉ L.cells) →
      Step s { s with mem := setF s.mem x v }
  /-- Bump the counter. -/
  | bump (s : St R) : Step s { s with c := s.c + 1 }
  /-- Publish a location of cells, stamped with the counter. -/
  | publish (s : St R) (cells : List Nat) :
      Step s { s with cur := ⟨cells, s.c, s.mem⟩,
                      pub := fun L => s.pub L ∨ L = ⟨cells, s.c, s.mem⟩ }
  /-- Read the counter, then load the location. (In code the two loads
  are separate steps; the location loaded later is published at a stamp
  at or above the counter read, and a stamp above it fails the check.) -/
  | rLoad (s : St R) (x : R) :
      (s.r x).ph = .idle →
      Step s { s with r := setF s.r x { s.r x with ph := .loaded, c1 := s.c, L := s.cur,
                                                    todo := s.cur.cells } }
  /-- Copy one cell. -/
  | rCopy (s : St R) (x : R) (y : Nat) (ys : List Nat) :
      (s.r x).ph = .loaded → (s.r x).todo = y :: ys →
      Step s { s with r := setF s.r x { s.r x with todo := ys,
                                                    buf := setF (s.r x).buf y (s.mem y) } }
  | rCopied (s : St R) (x : R) :
      (s.r x).ph = .loaded → (s.r x).todo = [] →
      Step s { s with r := setF s.r x { s.r x with ph := .copied } }
  /-- Read the counter again: keep the copy if it and the first read are
  the stamp. -/
  | rKeep (s : St R) (x : R) :
      (s.r x).ph = .copied → (s.r x).c1 = s.c → (s.r x).L.stamp = s.c →
      Step s { s with r := setF s.r x { s.r x with ph := .kept } }
  | rDrop (s : St R) (x : R) :
      (s.r x).ph = .copied → ¬ ((s.r x).c1 = s.c ∧ (s.r x).L.stamp = s.c) →
      Step s { s with r := setF s.r x { s.r x with ph := .dropped } }
  | rFin (s : St R) (x : R) :
      ((s.r x).ph = .kept ∨ (s.r x).ph = .dropped) →
      Step s { s with r := setF s.r x { s.r x with ph := .idle } }

/-- A copy so far: each cell copied holds the location's contents. -/
def Good (rd : Rd) : Prop :=
  ∀ y, y ∈ rd.L.cells → y ∉ rd.todo → rd.buf y = rd.L.data y

structure Inv (s : St R) : Prop where
  cur_pub : s.pub s.cur
  stamp_le : ∀ L, s.pub L → L.stamp ≤ s.c
  /-- A published location stamped with the counter holds its contents. -/
  intact : ∀ L, s.pub L → L.stamp = s.c → ∀ y, y ∈ L.cells → s.mem y = L.data y
  r_pub : ∀ x, (s.r x).ph ≠ .idle → s.pub (s.r x).L ∧ (s.r x).c1 ≤ s.c
  /-- A reader still in step with its stamp has copied good cells. -/
  r_good : ∀ x, ((s.r x).ph = .loaded ∨ (s.r x).ph = .copied ∨ (s.r x).ph = .kept) →
    (s.r x).c1 = s.c → (s.r x).L.stamp = s.c → Good (s.r x)
  r_todo : ∀ x, (s.r x).ph = .copied ∨ (s.r x).ph = .kept → (s.r x).todo = []
  r_kept : ∀ x, (s.r x).ph = .kept → Good (s.r x)

/-! A reader whose counter read or stamp is not the counter now never
comes back in step: the counter only grows. -/

theorem inv_reader {s : St R} (hi : Inv s) (x0 : R) (v : Rd)
    (h1 : v.ph ≠ .idle → s.pub v.L ∧ v.c1 ≤ s.c)
    (h2 : (v.ph = .loaded ∨ v.ph = .copied ∨ v.ph = .kept) → v.c1 = s.c → v.L.stamp = s.c → Good v)
    (h3 : v.ph = .copied ∨ v.ph = .kept → v.todo = [])
    (h4 : v.ph = .kept → Good v) :
    Inv { s with r := setF s.r x0 v } := by
  refine ⟨hi.cur_pub, hi.stamp_le, hi.intact, ?_, ?_, ?_, ?_⟩
  · intro x hx
    by_cases e : x = x0
    · subst e; simp only [setF_same] at hx ⊢; exact h1 hx
    · simp only [setF_ne _ _ e] at hx ⊢; exact hi.r_pub x hx
  · intro x hx
    by_cases e : x = x0
    · subst e; simp only [setF_same] at hx ⊢; exact h2 hx
    · simp only [setF_ne _ _ e] at hx ⊢; exact hi.r_good x hx
  · intro x hx
    by_cases e : x = x0
    · subst e; simp only [setF_same] at hx ⊢; exact h3 hx
    · simp only [setF_ne _ _ e] at hx ⊢; exact hi.r_todo x hx
  · intro x hx
    by_cases e : x = x0
    · subst e; simp only [setF_same] at hx ⊢; exact h4 hx
    · simp only [setF_ne _ _ e] at hx ⊢; exact hi.r_kept x hx

theorem inv_step {s s' : St R} (hi : Inv s) (hs : Step s s') : Inv s' := by
  cases hs with
  | write x v hx =>
    refine ⟨hi.cur_pub, hi.stamp_le, ?_, hi.r_pub, ?_, hi.r_todo, hi.r_kept⟩
    · intro L hL hst y hy
      have : y ≠ x := fun e => hx L hL hst (e ▸ hy)
      simp only [setF_ne _ _ this]; exact hi.intact L hL hst y hy
    · exact hi.r_good
  | bump =>
    refine ⟨hi.cur_pub, fun L hL => by have := hi.stamp_le L hL; dsimp only; omega,
      ?_, fun x hx => ?_, ?_, hi.r_todo, hi.r_kept⟩
    · intro L hL hst
      have := hi.stamp_le L hL
      dsimp only at hst; omega
    · have := hi.r_pub x hx; exact ⟨this.1, by dsimp only; omega⟩
    · intro x _ hc
      have := (hi.r_pub x (by intro h; simp_all)).2
      dsimp only at hc; omega
  | publish cells =>
    refine ⟨Or.inr rfl, ?_, ?_, ?_, hi.r_good, hi.r_todo, hi.r_kept⟩
    · intro L hL
      rcases hL with hL | hL
      · exact hi.stamp_le L hL
      · subst hL; exact Nat.le_refl _
    · intro L hL hst y hy
      rcases hL with hL | hL
      · exact hi.intact L hL hst y hy
      · subst hL; rfl
    · intro x hx
      have := hi.r_pub x hx
      exact ⟨Or.inl this.1, this.2⟩
  | rLoad x h1 =>
    refine inv_reader hi x _ (fun _ => ⟨hi.cur_pub, Nat.le_refl _⟩) ?_ (fun h => by simp at h)
      (fun h => by simp at h)
    intro _ _ _ y _ hy
    simp at hy
    exact absurd ‹y ∈ s.cur.cells› hy
  | rCopy x y ys h1 h2 =>
    have hp := hi.r_pub x (by rw [h1]; intro h; cases h)
    refine inv_reader hi x _ (fun _ => hp) ?_ (fun h => by simp at h; rw [h1] at h; simp at h)
      (fun h => by simp at h; rw [h1] at h; cases h)
    intro _ hc hst z hz hzt
    simp only at hc hst hzt hz ⊢
    have hg := hi.r_good x (Or.inl h1) hc hst
    by_cases e : z = y
    · subst e
      simp only [setF_same]
      exact hi.intact _ hp.1 hst z hz
    · simp only [setF_ne _ _ e]
      apply hg z hz
      rw [h2]; simp; exact ⟨e, hzt⟩
  | rCopied x h1 h2 =>
    have hp := hi.r_pub x (by rw [h1]; intro h; cases h)
    refine inv_reader hi x _ (fun _ => hp) ?_ (fun _ => h2) (fun h => by simp at h)
    intro _ hc hst
    exact hi.r_good x (Or.inl h1) hc hst
  | rKeep x h1 h2 h3 =>
    have hp := hi.r_pub x (by rw [h1]; intro h; cases h)
    have hg := hi.r_good x (Or.inr (Or.inl h1)) h2 h3
    exact inv_reader hi x _ (fun _ => hp) (fun _ _ _ => hg)
      (fun _ => hi.r_todo x (Or.inl h1)) (fun _ => hg)
  | rDrop x h1 _ =>
    have hp := hi.r_pub x (by rw [h1]; intro h; cases h)
    exact inv_reader hi x _ (fun _ => hp) (fun h => by simp at h) (fun h => by simp at h)
      (fun h => by simp at h)
  | rFin x _ =>
    exact inv_reader hi x _ (fun h => by simp at h) (fun h => by simp at h)
      (fun h => by simp at h) (fun h => by simp at h)

def Init (s : St R) : Prop :=
  s.pub = (fun L => L = s.cur) ∧ s.cur.stamp = s.c ∧
  (∀ y, y ∈ s.cur.cells → s.mem y = s.cur.data y) ∧ (∀ x, (s.r x).ph = .idle)

inductive Reachable : St R → Prop
  | init (s : St R) : Init s → Reachable s
  | step (s s' : St R) : Reachable s → Step s s' → Reachable s'

theorem inv_init {s : St R} (h : Init s) : Inv s := by
  obtain ⟨hp, hst, hm, hx⟩ := h
  refine ⟨by rw [hp], ?_, ?_, ?_, ?_, ?_, ?_⟩
  · intro L hL; rw [hp] at hL; subst hL; rw [hst]; exact Nat.le_refl _
  · intro L hL _ y hy; rw [hp] at hL; subst hL; exact hm y hy
  · intro x h; exact absurd (hx x) h
  · intro x h; rcases h with h | h | h <;> rw [hx x] at h <;> cases h
  · intro x h; rcases h with h | h <;> rw [hx x] at h <;> cases h
  · intro x h; rw [hx x] at h; cases h

theorem inv_reachable {s : St R} (h : Reachable s) : Inv s := by
  induction h with
  | init s hs => exact inv_init hs
  | step s s' _ hst ih => exact inv_step ih hst

/-- **A kept copy is the location's contents as published.** -/
theorem accepted_reads_published {s : St R} (h : Reachable s) {x : R}
    (hk : (s.r x).ph = .kept) :
    ∀ y, y ∈ (s.r x).L.cells → (s.r x).buf y = (s.r x).L.data y := by
  have hi := inv_reachable h
  intro y hy
  exact hi.r_kept x hk y hy (by rw [hi.r_todo x (Or.inr hk)]; simp)

/-- **A kept copy, installed while the counter is still the stamp, is the
page as it is now.** In the code a reader that read an evicted interval
caches the rows it read (`installRead`) under the partition lock, if the
anchor's sequence is still the one it read first and the location's: the
writer bumps it before it changes the page (it caches the interval
first), so the cached rows are the page's current contents, at any later
point the counter has not moved. -/
theorem installed_reads_current {s : St R} (h : Reachable s) {x : R}
    (hk : (s.r x).ph = .kept) (hc : (s.r x).L.stamp = s.c) :
    ∀ y, y ∈ (s.r x).L.cells → (s.r x).buf y = s.mem y := by
  have hi := inv_reachable h
  intro y hy
  rw [accepted_reads_published h hk y hy]
  exact (hi.intact _ (hi.r_pub x (by rw [hk]; intro h; cases h)).1 hc y hy).symm

end NewLocking.Seq
