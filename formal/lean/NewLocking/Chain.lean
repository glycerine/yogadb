/-
Lock-free reads of one memtable slot's version chain (MVCC.md, step 4).

A slot's versions live in records of an arena, newest first: the slot's
`head` names the newest record, and each record names the one before it
(`prev`). A writer (holding the slot's sub-table mutex, so one at a time)
pushes a version by filling a free record and making it the head; it never
changes a record a reader may be reading, except that it cuts records out of
the chain: a record `k` after a record `j` at or below the version floor is
unlinked (`j.prev := k.prev`) and goes to limbo, tagged with the epoch. A
record in limbo becomes free, to be filled again, only once a grace period
has ended after it was unlinked (`e < doneE`).

A reader takes no lock. It registers (records the epoch), takes its snapshot
`S`, loads the head, and walks back one record per step until a version at
or below `S`, or the end of the chain.

Theorems, for any number of readers and any interleaving:
* `reads_safe`: a walking reader's record is never free, and is still the
  record it loaded (the same generation): it is never read while refilled.
* `result_newest`: a reader that finishes returns the newest version at or
  below its snapshot of all the versions ever pushed (none if there is none).

The writers' side is as in the code: a push takes an HLC above the head's
and above every registered reader's snapshot (the watermark: a reader's `S`
is below every write still in flight) and above the floor.

No Mathlib; core Lean 4 only.
-/
set_option linter.unusedSectionVars false

namespace NewLocking.Chain

/-- `f` with `a` mapped to `b`. -/
def setF {α β : Type} [DecidableEq α] (f : α → β) (a : α) (b : β) : α → β :=
  fun x => if x = a then b else f x

@[simp] theorem setF_same {α β : Type} [DecidableEq α] (f : α → β) (a : α) (b : β) :
    setF f a b a = b := by simp [setF]

@[simp] theorem setF_ne {α β : Type} [DecidableEq α] (f : α → β) {a x : α} (b : β)
    (h : x ≠ a) : setF f a b x = f x := by simp [setF, h]

/-- A record's state. -/
inductive RSt where
  | free
  | used
  | limbo (e : Nat)
deriving DecidableEq

/-- A record of the arena: a version (its HLC `h`), the record before it,
and a generation, bumped each time the record is filled. -/
structure Rec where
  st : RSt
  h : Nat
  prev : Option Nat
  gen : Nat

inductive RPh where
  | idle | reg | walk | done
deriving DecidableEq

/-- A reader: its registration epoch `e`, snapshot `S`, position `pos`, the
generation `g` its record had when it got there, and its result. -/
structure Rd where
  ph : RPh
  e : Nat
  S : Nat
  pos : Option Nat
  g : Nat
  res : Option Nat

structure St (R : Type) where
  ar : Nat → Rec
  head : Option Nat
  /-- (ghost) every version ever pushed -/
  hist : Nat → Prop
  floor : Nat
  epoch : Nat
  /-- the epoch the last grace period ended at -/
  doneE : Nat
  r : R → Rd

/-- Record `k` can be reached from `p` by following `prev`. -/
inductive Reach (rec : Nat → Rec) : Option Nat → Nat → Prop
  | here (i : Nat) : Reach rec (some i) i
  | next {p : Option Nat} {j k : Nat} : Reach rec p j → (rec j).prev = some k → Reach rec p k

variable {R : Type} [DecidableEq R]

def genOf (rec : Nat → Rec) : Option Nat → Nat
  | some i => (rec i).gen
  | none => 0

def St.reg (s : St R) (x : R) : Prop := (s.r x).ph ≠ .idle

inductive Step : St R → St R → Prop
  /-- Fill free record `i` with version `h` and make it the head. -/
  | push (s : St R) (i h : Nat) :
      (s.ar i).st = .free →
      (∀ j, s.head = some j → (s.ar j).h < h) →
      (∀ x, s.reg x → (s.r x).S < h) →
      s.floor < h →
      Step s { s with
        ar := setF s.ar i ⟨.used, h, s.head, (s.ar i).gen + 1⟩,
        head := some i,
        hist := fun v => s.hist v ∨ v = h }
  /-- Unlink record `k`, the one after `j` in the chain, `j` being at or
  below the floor; `k` goes to limbo. -/
  | unlink (s : St R) (j k : Nat) :
      Reach s.ar s.head j → (s.ar j).prev = some k → (s.ar j).h ≤ s.floor →
      Step s { s with
        ar := setF (setF s.ar j { s.ar j with prev := (s.ar k).prev })
                 k { s.ar k with st := .limbo s.epoch } }
  /-- A record in limbo since before the last grace period ended is free. -/
  | reclaim (s : St R) (k e : Nat) :
      (s.ar k).st = .limbo e → e < s.doneE →
      Step s { s with ar := setF s.ar k { s.ar k with st := .free } }
  /-- A grace period: flip the epoch, ... -/
  | flip (s : St R) :
      Step s { s with epoch := s.epoch + 1 }
  /-- ... and end it once every registered reader registered after the
  flip. -/
  | graceEnd (s : St R) :
      (∀ x, s.reg x → (s.r x).e = s.epoch) →
      Step s { s with doneE := s.epoch }
  /-- Move the floor up, to at most every registered reader's snapshot. -/
  | raise (s : St R) (f : Nat) :
      s.floor ≤ f → (∀ x, s.reg x → f ≤ (s.r x).S) →
      Step s { s with floor := f }
  /-- Register, and take a snapshot (the watermark: at or above the floor). -/
  | rReg (s : St R) (x : R) (S : Nat) :
      (s.r x).ph = .idle → s.floor ≤ S →
      Step s { s with r := setF s.r x { s.r x with ph := .reg, e := s.epoch, S := S } }
  /-- Load the head. -/
  | rLoad (s : St R) (x : R) :
      (s.r x).ph = .reg →
      Step s { s with r := setF s.r x { s.r x with ph := .walk, pos := s.head,
                                                    g := genOf s.ar s.head } }
  /-- Read record `i`: a version above the snapshot; go on to the one before. -/
  | rNext (s : St R) (x : R) (i : Nat) :
      (s.r x).ph = .walk → (s.r x).pos = some i → (s.r x).S < (s.ar i).h →
      Step s { s with r := setF s.r x { s.r x with pos := (s.ar i).prev,
                                                    g := genOf s.ar (s.ar i).prev } }
  /-- Read record `i`: at or below the snapshot; that is the answer. -/
  | rHit (s : St R) (x : R) (i : Nat) :
      (s.r x).ph = .walk → (s.r x).pos = some i → (s.ar i).h ≤ (s.r x).S →
      Step s { s with r := setF s.r x { s.r x with ph := .done, res := some (s.ar i).h } }
  /-- The end of the chain: no version at or below the snapshot. -/
  | rEnd (s : St R) (x : R) :
      (s.r x).ph = .walk → (s.r x).pos = none →
      Step s { s with r := setF s.r x { s.r x with ph := .done, res := none } }
  /-- Unregister. -/
  | rFin (s : St R) (x : R) :
      (s.r x).ph = .done →
      Step s { s with r := setF s.r x { s.r x with ph := .idle } }

/-! ### Reachability -/

theorem reach_trans {rec : Nat → Rec} {p : Option Nat} {a b : Nat}
    (h1 : Reach rec p a) (h2 : Reach rec (some a) b) : Reach rec p b := by
  generalize hq : some a = q at h2
  induction h2 with
  | here i => cases hq; exact h1
  | next _ hp ih => exact Reach.next (ih hq) hp

/-- Reachability depends only on the `prev` of the records reached. -/
theorem reach_frame {rec rec' : Nat → Rec} {p : Option Nat}
    (hag : ∀ j, Reach rec p j → (rec' j).prev = (rec j).prev) {k : Nat}
    (h : Reach rec p k) : Reach rec' p k := by
  induction h with
  | here i => exact Reach.here i
  | next hj hp ih => exact Reach.next (ih hag) (by rw [hag _ hj]; exact hp)

theorem reach_frame' {rec rec' : Nat → Rec} {p : Option Nat}
    (hag : ∀ j, Reach rec p j → (rec' j).prev = (rec j).prev) {k : Nat}
    (h : Reach rec' p k) : Reach rec p k := by
  induction h with
  | here i => exact Reach.here i
  | next hj hp ih => exact Reach.next (ih hag) (by rw [← hag _ (ih hag)]; exact hp)

theorem reach_none {rec : Nat → Rec} {k : Nat} (h : Reach rec none k) : False := by
  generalize hp : (none : Option Nat) = p at h
  induction h with
  | here => cases hp
  | next _ _ ih => exact ih hp

/-- What is reached from `some i` is `i` or reached from `i`'s `prev`. -/
theorem reach_cases {rec : Nat → Rec} {i k : Nat} (h : Reach rec (some i) k) :
    k = i ∨ Reach rec (rec i).prev k := by
  generalize hp : some i = p at h
  induction h with
  | here j => cases hp; exact Or.inl rfl
  | next hj hpr ih =>
    rcases ih hp with e | r
    · subst e; exact Or.inr (by rw [hpr]; exact Reach.here _)
    · exact Or.inr (Reach.next r hpr)

/-- Links that go down in HLC along everything reached from `p`. -/
def Dec (rec : Nat → Rec) (p : Option Nat) : Prop :=
  ∀ k m, Reach rec p k → (rec k).prev = some m → (rec m).h < (rec k).h

/-- Along decreasing links, what is reached from `i` is at or below it. -/
theorem reach_le {rec : Nat → Rec} {p : Option Nat} (hd : Dec rec p) {i k : Nat}
    (hi : Reach rec p i) (h : Reach rec (some i) k) : (rec k).h ≤ (rec i).h := by
  generalize hq : some i = q at h
  induction h with
  | here j => cases hq; exact Nat.le_refl _
  | next hj hp ih =>
    subst hq
    have := hd _ _ (reach_trans hi hj) hp
    have := ih rfl
    omega

/-- Along decreasing links, the records reached from `p` form one chain. -/
theorem reach_linear {rec : Nat → Rec} {p : Option Nat} {a b : Nat}
    (ha : Reach rec p a) (hb : Reach rec p b) :
    Reach rec (some a) b ∨ Reach rec (some b) a := by
  induction hb with
  | here => exact Or.inr (by
      -- a is reached from p = some i, b = i
      exact ha)
  | next hj hp ih =>
    rcases ih ha with r | r
    · exact Or.inl (Reach.next r hp)
    · rcases reach_cases r with e | r'
      · subst e; exact Or.inl (Reach.next (Reach.here _) hp)
      · rw [hp] at r'; exact Or.inr r'

/-! ### The invariant -/

/-- Versions a reader at snapshot `S` starting from `p` will find: every
pushed version at or below `S` is under a record reached from `p` that is
itself at or below `S`. -/
def Covers (s : St R) (p : Option Nat) (S : Nat) : Prop :=
  ∀ v, s.hist v → v ≤ S → ∃ k, Reach s.ar p k ∧ v ≤ (s.ar k).h ∧ (s.ar k).h ≤ S

/-- What a walking reader may still read: not free, links going down, in
limbo only since it registered. -/
def Safe (s : St R) (p : Option Nat) (e : Nat) : Prop :=
  (∀ k, Reach s.ar p k → (s.ar k).st ≠ .free ∧ ∀ e', (s.ar k).st = .limbo e' → e ≤ e') ∧
  Dec s.ar p

structure Inv (s : St R) : Prop where
  head_used : ∀ k, Reach s.ar s.head k → (s.ar k).st = .used
  head_dec : Dec s.ar s.head
  /-- every version pushed is in the chain, or below a version in it at or
  below the floor -/
  hist_dom : ∀ v, s.hist v → ∃ k, Reach s.ar s.head k ∧ v ≤ (s.ar k).h ∧
    (v = (s.ar k).h ∨ (s.ar k).h ≤ s.floor)
  rec_hist : ∀ k, (s.ar k).st ≠ .free → s.hist (s.ar k).h
  done_le : s.doneE ≤ s.epoch
  epoch_le : ∀ x, s.reg x → s.doneE ≤ (s.r x).e ∧ (s.r x).e ≤ s.epoch
  floor_le : ∀ x, s.reg x → s.floor ≤ (s.r x).S
  walk_ok : ∀ x, (s.r x).ph = .walk →
    Safe s (s.r x).pos (s.r x).e ∧ genOf s.ar (s.r x).pos = (s.r x).g ∧
    Covers s (s.r x).pos (s.r x).S
  done_ok : ∀ x, (s.r x).ph = .done →
    (∀ v, s.hist v → v ≤ (s.r x).S → ∃ h, (s.r x).res = some h ∧ v ≤ h) ∧
    (∀ h, (s.r x).res = some h → s.hist h ∧ h ≤ (s.r x).S)

def init (R : Type) : St R where
  ar := fun _ => ⟨.free, 0, none, 0⟩
  head := none
  hist := fun _ => False
  floor := 0
  epoch := 0
  doneE := 0
  r := fun _ => ⟨.idle, 0, 0, none, 0, none⟩

theorem inv_init : Inv (init R) where
  head_used := fun _ h => (reach_none h).elim
  head_dec := fun _ _ h => (reach_none h).elim
  hist_dom := fun _ h => h.elim
  rec_hist := fun _ h => (h rfl).elim
  done_le := Nat.le_refl _
  epoch_le := fun _ h => (h rfl).elim
  floor_le := fun _ h => (h rfl).elim
  walk_ok := fun _ h => by cases h
  done_ok := fun _ h => by cases h

/-! ### Push -/

section push
variable {s : St R} {i h : Nat}

/-- The arena after a push into record `i`. -/
abbrev pushAr (s : St R) (i h : Nat) : Nat → Rec :=
  setF s.ar i ⟨.used, h, s.head, (s.ar i).gen + 1⟩

/-- From a start that does not reach `i`, a push changes nothing reached. -/
theorem push_frame {p : Option Nat} (hn : ∀ k, Reach s.ar p k → k ≠ i) {k : Nat} :
    Reach (pushAr s i h) p k ↔ Reach s.ar p k := by
  have hag : ∀ j, Reach s.ar p j → (pushAr s i h j).prev = (s.ar j).prev :=
    fun j hj => by simp [pushAr, setF_ne _ _ (hn j hj)]
  exact ⟨reach_frame' hag, reach_frame hag⟩

theorem push_head (hi : Inv s) (hf : (s.ar i).st = .free) {k : Nat} :
    Reach (pushAr s i h) (some i) k ↔ k = i ∨ Reach s.ar s.head k := by
  have hn : ∀ k, Reach s.ar s.head k → k ≠ i := fun k hk e => by
    subst e; have := hi.head_used _ hk; rw [hf] at this; cases this
  constructor
  · intro hk
    rcases reach_cases hk with e | r
    · exact Or.inl e
    · simp [pushAr] at r
      exact Or.inr ((push_frame hn).1 r)
  · rintro (e | r)
    · subst e; exact Reach.here _
    · have r' := (push_frame (h := h) hn).2 r
      cases hh : s.head with
      | none => rw [hh] at r; exact (reach_none r).elim
      | some j0 =>
        rw [hh] at r'
        have h0 : Reach (pushAr s i h) (some i) j0 :=
          Reach.next (Reach.here i) (by simp [pushAr, hh])
        exact reach_trans h0 r'

theorem inv_push (hi : Inv s) (hf : (s.ar i).st = .free)
    (hh : ∀ j, s.head = some j → (s.ar j).h < h) (hS : ∀ x, s.reg x → (s.r x).S < h)
    (hfl : s.floor < h) :
    Inv { s with ar := pushAr s i h, head := some i, hist := fun v => s.hist v ∨ v = h } := by
  have hn : ∀ k, Reach s.ar s.head k → k ≠ i := fun k hk e => by
    subst e; have := hi.head_used _ hk; rw [hf] at this; cases this
  constructor
  · -- head_used
    intro k hk
    rcases (push_head hi hf).1 hk with e | r
    · subst e; simp [pushAr]
    · simp only [pushAr, setF_ne _ _ (hn k r)]; exact hi.head_used k r
  · -- head_dec
    intro k m hk hp
    rcases (push_head hi hf).1 hk with e | r
    · subst e
      simp [pushAr] at hp
      have hm : m ≠ k := fun e => by
        subst e; exact hn _ (by rw [hp]; exact Reach.here _) rfl
      simp only [pushAr, setF_ne _ _ hm, setF_same]
      exact hh m hp
    · have hki := hn k r
      simp only [pushAr, setF_ne _ _ hki] at hp ⊢
      have hm : Reach s.ar s.head m := Reach.next r hp
      simp only [setF_ne _ _ (hn m hm)]
      exact hi.head_dec k m r hp
  · -- hist_dom
    intro v hv
    rcases hv with hv | e
    · obtain ⟨k, hk, h1, h2⟩ := hi.hist_dom v hv
      refine ⟨k, (push_head hi hf).2 (Or.inr hk), ?_⟩
      simp only [pushAr, setF_ne _ _ (hn k hk)]
      exact ⟨h1, h2⟩
    · subst e
      exact ⟨i, Reach.here _, by simp [pushAr]⟩
  · -- rec_hist
    intro k hk
    by_cases e : k = i
    · subst e; simp [pushAr]
    · simp only [pushAr, setF_ne _ _ e] at hk ⊢
      exact Or.inl (hi.rec_hist k hk)
  · exact hi.done_le
  · exact hi.epoch_le
  · exact hi.floor_le
  · -- walk_ok
    intro x hx
    obtain ⟨⟨hs, hd⟩, hg, hc⟩ := hi.walk_ok x hx
    have hnx : ∀ k, Reach s.ar (s.r x).pos k → k ≠ i := fun k hk e => by
      subst e; exact (hs k hk).1 hf
    have hreg : s.reg x := fun e => by
      have : (s.r x).ph = .walk := hx
      rw [e] at this; cases this
    refine ⟨⟨?_, ?_⟩, ?_, ?_⟩
    · intro k hk
      have hk' := (push_frame hnx).1 hk
      simp only [pushAr, setF_ne _ _ (hnx k hk')]
      exact hs k hk'
    · intro k m hk hp
      have hk' := (push_frame hnx).1 hk
      simp only [pushAr, setF_ne _ _ (hnx k hk')] at hp ⊢
      have hm := Reach.next hk' hp
      simp only [setF_ne _ _ (hnx m hm)]
      exact hd k m hk' hp
    · cases hp : (s.r x).pos with
      | none => simp [genOf, hp] at hg ⊢; exact hg
      | some j =>
        have hj : Reach s.ar (s.r x).pos j := by rw [hp]; exact Reach.here _
        simp only [genOf, hp] at hg ⊢
        simp only [pushAr, setF_ne _ _ (hnx j hj)]
        exact hg
    · intro v hv hvS
      rcases hv with hv | e
      · obtain ⟨k, hk, h1, h2⟩ := hc v hv hvS
        refine ⟨k, (push_frame hnx).2 hk, ?_⟩
        simp only [pushAr, setF_ne _ _ (hnx k hk)]
        exact ⟨h1, h2⟩
      · have h2 : v ≤ (s.r x).S := hvS
        have := hS x hreg; omega
  · -- done_ok
    intro x hx
    obtain ⟨h1, h2⟩ := hi.done_ok x hx
    have hreg : s.reg x := fun e => by
      have : (s.r x).ph = .done := hx
      rw [e] at this; cases this
    refine ⟨?_, ?_⟩
    · intro v hv hvS
      rcases hv with hv | e
      · exact h1 v hv hvS
      · have h2 : v ≤ (s.r x).S := hvS
        have := hS x hreg; omega
    · intro h' hr
      exact ⟨Or.inl (h2 h' hr).1, (h2 h' hr).2⟩

end push

/-! ### Unlink -/

section unlink
variable {s : St R} {j k : Nat}

/-- The arena after unlinking `k`, the record after `j`. -/
abbrev unlinkAr (s : St R) (j k : Nat) : Nat → Rec :=
  setF (setF s.ar j { s.ar j with prev := (s.ar k).prev }) k { s.ar k with st := .limbo s.epoch }

theorem unlink_prev (hjk : j ≠ k) (y : Nat) :
    (unlinkAr s j k y).prev = if y = j then (s.ar k).prev else (s.ar y).prev := by
  by_cases e : y = j
  · subst e; simp [unlinkAr, setF_ne _ _ hjk]
  · by_cases e' : y = k
    · subst e'; simp [unlinkAr, e]
    · simp [unlinkAr, setF_ne _ _ e', e]

theorem unlink_h (hjk : j ≠ k) (y : Nat) : (unlinkAr s j k y).h = (s.ar y).h := by
  by_cases e : y = j
  · subst e; simp [unlinkAr, setF_ne _ _ hjk]
  · by_cases e' : y = k
    · subst e'; simp [unlinkAr]
    · simp [unlinkAr, setF_ne _ _ e, setF_ne _ _ e']

theorem unlink_gen (hjk : j ≠ k) (y : Nat) : (unlinkAr s j k y).gen = (s.ar y).gen := by
  by_cases e : y = j
  · subst e; simp [unlinkAr, setF_ne _ _ hjk]
  · by_cases e' : y = k
    · subst e'; simp [unlinkAr]
    · simp [unlinkAr, setF_ne _ _ e, setF_ne _ _ e']

theorem unlink_st (hjk : j ≠ k) (y : Nat) :
    (unlinkAr s j k y).st = if y = k then .limbo s.epoch else (s.ar y).st := by
  by_cases e : y = k
  · subst e; simp [unlinkAr]
  · by_cases e' : y = j
    · subst e'; simp [unlinkAr, e]
    · simp [unlinkAr, setF_ne _ _ e', e]

/-- An unlink only takes away from what is reached. -/
theorem unlink_sub (hjk : j ≠ k) (hp : (s.ar j).prev = some k) {p : Option Nat} {y : Nat}
    (h : Reach (unlinkAr s j k) p y) : Reach s.ar p y := by
  induction h with
  | here i => exact Reach.here i
  | @next p z y _ hzy ih =>
    rw [unlink_prev hjk] at hzy
    by_cases e : z = j
    · subst e; simp at hzy
      exact Reach.next (Reach.next ih hp) hzy
    · simp [e] at hzy; exact Reach.next ih hzy

/-- What was reached still is, except `k` reached through `j`; then `j` is. -/
theorem unlink_keep (hjk : j ≠ k) (hp : (s.ar j).prev = some k) {p : Option Nat} {y : Nat}
    (h : Reach s.ar p y) :
    Reach (unlinkAr s j k) p y ∨ (y = k ∧ Reach (unlinkAr s j k) p j) := by
  induction h with
  | here i => exact Or.inl (Reach.here i)
  | @next p z y _ hzy ih =>
    rcases ih with r | ⟨e, r⟩
    · by_cases e : z = j
      · subst e; rw [hp] at hzy; cases hzy; exact Or.inr ⟨rfl, r⟩
      · exact Or.inl (Reach.next r (by rw [unlink_prev hjk]; simp [e]; exact hzy))
    · subst e
      exact Or.inl (Reach.next r (by rw [unlink_prev hjk]; simp; exact hzy))

theorem unlink_gone (hi : Inv s) (hj : Reach s.ar s.head j) (hp : (s.ar j).prev = some k) :
    ¬ Reach (unlinkAr s j k) s.head k := by
  have hkj := hi.head_dec j k hj hp
  have hjk : j ≠ k := fun e => by subst e; omega
  have hk : Reach s.ar s.head k := Reach.next hj hp
  intro h
  suffices H : ∀ q y, Reach (unlinkAr s j k) q y → q = s.head → y ≠ k from H _ _ h rfl rfl
  intro q y hr
  induction hr with
  | here i =>
    intro hq e
    subst e
    -- k would be the head; j, reached from it, would be at or below it
    have r : Reach s.ar (some i) j := by rw [hq]; exact hj
    have := reach_le hi.head_dec hk r
    omega
  | @next q z y hz hzy _ =>
    intro hq e
    subst e; subst hq
    rw [unlink_prev hjk] at hzy
    by_cases e : z = j
    · subst e; simp at hzy
      have := hi.head_dec y y hk hzy; omega
    · simp [e] at hzy
      have hz' := unlink_sub hjk hp hz
      have hzk := hi.head_dec z y hz' hzy
      -- z and j both lead to k in one chain: one reaches the other
      rcases reach_linear hz' hj with r | r
      · rcases reach_cases r with e' | r'
        · exact e e'.symm
        · rw [hzy] at r'
          have := reach_le hi.head_dec hk r'; omega
      · rcases reach_cases r with e' | r'
        · exact e e'
        · rw [hp] at r'
          have := reach_le hi.head_dec hk r'; omega

theorem inv_unlink (hi : Inv s) (hj : Reach s.ar s.head j) (hp : (s.ar j).prev = some k)
    (hjf : (s.ar j).h ≤ s.floor) :
    Inv { s with ar := unlinkAr s j k } := by
  have hkj := hi.head_dec j k hj hp
  have hjk : j ≠ k := fun e => by subst e; omega
  have hk : Reach s.ar s.head k := Reach.next hj hp
  have hgone := unlink_gone hi hj hp
  have hjin : Reach (unlinkAr s j k) s.head j := by
    rcases unlink_keep hjk hp hj with r | ⟨e, _⟩
    · exact r
    · exact (hjk e).elim
  -- links out of j now go where k's went: still down
  have hdown : ∀ m, (s.ar k).prev = some m → (s.ar m).h < (s.ar j).h := fun m hm => by
    have := hi.head_dec k m hk hm; omega
  constructor
  · intro y hy
    have hy' := unlink_sub hjk hp hy
    have hyk : y ≠ k := fun e => by subst e; exact hgone hy
    simp only [unlink_st hjk, hyk, ite_false]
    exact hi.head_used y hy'
  · intro y m hy hym
    have hy' := unlink_sub hjk hp hy
    simp only [unlink_h hjk]
    rw [unlink_prev hjk] at hym
    by_cases e : y = j
    · subst e; simp at hym; exact hdown m hym
    · simp [e] at hym; exact hi.head_dec y m hy' hym
  · intro v hv
    obtain ⟨w, hw, h1, h2⟩ := hi.hist_dom v hv
    rcases unlink_keep hjk hp hw with r | ⟨e, _⟩
    · exact ⟨w, r, by simp only [unlink_h hjk]; exact ⟨h1, h2⟩⟩
    · subst e
      refine ⟨j, hjin, ?_⟩
      simp only [unlink_h hjk]
      exact ⟨by omega, Or.inr hjf⟩
  · intro y hy
    simp only [unlink_h hjk]
    simp only [unlink_st hjk] at hy
    by_cases e : y = k
    · subst e; exact hi.rec_hist y (by rw [hi.head_used y hk]; intro h; cases h)
    · simp [e] at hy; exact hi.rec_hist y hy
  · exact hi.done_le
  · exact hi.epoch_le
  · exact hi.floor_le
  · intro x hx
    obtain ⟨⟨hs, hd⟩, hg, hc⟩ := hi.walk_ok x hx
    have hreg : s.reg x := fun e => by
      have : (s.r x).ph = .walk := hx
      rw [e] at this; cases this
    refine ⟨⟨?_, ?_⟩, ?_, ?_⟩
    · intro y hy
      have hy' := unlink_sub hjk hp hy
      simp only [unlink_st hjk]
      by_cases e : y = k
      · subst e; simp
        exact (hi.epoch_le x hreg).2
      · simp [e]; exact hs y hy'
    · intro y m hy hym
      have hy' := unlink_sub hjk hp hy
      simp only [unlink_h hjk]
      rw [unlink_prev hjk] at hym
      by_cases e : y = j
      · subst e; simp at hym; exact hdown m hym
      · simp [e] at hym; exact hd y m hy' hym
    · cases hq : (s.r x).pos with
      | none => simp [genOf, hq] at hg ⊢; exact hg
      | some q => simp only [genOf, hq, unlink_gen hjk] at hg ⊢; exact hg
    · intro v hv hvS
      obtain ⟨w, hw, h1, h2⟩ := hc v hv hvS
      rcases unlink_keep hjk hp hw with r | ⟨e, r⟩
      · exact ⟨w, r, by simp only [unlink_h hjk]; exact ⟨h1, h2⟩⟩
      · subst e
        have := hi.floor_le x hreg
        exact ⟨j, r, by simp only [unlink_h hjk]; constructor <;> omega⟩
  · exact hi.done_ok

end unlink

/-! ### Reclaim, grace periods, the floor -/

theorem inv_reclaim {s : St R} (hi : Inv s) {k e : Nat} (hl : (s.ar k).st = .limbo e)
    (he : e < s.doneE) :
    Inv { s with ar := setF s.ar k { s.ar k with st := .free } } := by
  let ar' := setF s.ar k { s.ar k with st := .free }
  have hag : ∀ p y, Reach s.ar p y → (ar' y).prev = (s.ar y).prev := fun p y _ => by
    by_cases e : y = k
    · subst e; simp [ar']
    · simp [ar', setF_ne _ _ e]
  have hreach : ∀ p y, Reach ar' p y ↔ Reach s.ar p y := fun p y =>
    ⟨reach_frame' (hag p), reach_frame (hag p)⟩
  have hfield : ∀ y, y ≠ k → ar' y = s.ar y := fun y e => by simp [ar', setF_ne _ _ e]
  have hkh : (ar' k).h = (s.ar k).h := by simp [ar']
  have hkg : (ar' k).gen = (s.ar k).gen := by simp [ar']
  have hkp : (ar' k).prev = (s.ar k).prev := by simp [ar']
  -- k is reached from no head and no walking reader
  have hnh : ∀ y, Reach s.ar s.head y → y ≠ k := fun y hy e' => by
    subst e'; have := hi.head_used y hy; rw [hl] at this; cases this
  have hnw : ∀ x, (s.r x).ph = .walk → ∀ y, Reach s.ar (s.r x).pos y → y ≠ k :=
    fun x hx y hy e' => by
      subst e'
      have hreg : s.reg x := fun e => by rw [e] at hx; cases hx
      have h1 := ((hi.walk_ok x hx).1.1 y hy).2 e hl
      have h2 := (hi.epoch_le x hreg).1
      omega
  constructor
  · intro y hy
    have hy' := (hreach _ _).1 hy
    show (ar' y).st = .used
    rw [hfield y (hnh y hy')]; exact hi.head_used y hy'
  · intro y m hy hym
    have hy' := (hreach _ _).1 hy
    show (ar' m).h < (ar' y).h
    have hym' : (s.ar y).prev = some m := by rw [← hfield y (hnh y hy')]; exact hym
    rw [hfield y (hnh y hy'), hfield m (hnh m (Reach.next hy' hym'))]
    exact hi.head_dec y m hy' hym'
  · intro v hv
    obtain ⟨w, hw, h1, h2⟩ := hi.hist_dom v hv
    refine ⟨w, (hreach _ _).2 hw, ?_⟩
    show v ≤ (ar' w).h ∧ (v = (ar' w).h ∨ (ar' w).h ≤ s.floor)
    rw [hfield w (hnh w hw)]; exact ⟨h1, h2⟩
  · intro y hy
    have hy' : (ar' y).st ≠ .free := hy
    show s.hist (ar' y).h
    by_cases e' : y = k
    · subst e'; simp [ar'] at hy'
    · rw [hfield y e'] at hy' ⊢; exact hi.rec_hist y hy'
  · exact hi.done_le
  · exact hi.epoch_le
  · exact hi.floor_le
  · intro x hx
    obtain ⟨⟨hs, hd⟩, hg, hc⟩ := hi.walk_ok x hx
    refine ⟨⟨?_, ?_⟩, ?_, ?_⟩
    · intro y hy
      have hy' := (hreach _ _).1 hy
      have h := hs y hy'
      rw [← hfield y (hnw x hx y hy')] at h
      exact h
    · intro y m hy hym
      have hy' := (hreach _ _).1 hy
      have hyk := hnw x hx y hy'
      have hym' : (s.ar y).prev = some m := by rw [← hfield y hyk]; exact hym
      show (ar' m).h < (ar' y).h
      rw [hfield y hyk, hfield m (hnw x hx m (Reach.next hy' hym'))]
      exact hd y m hy' hym'
    · show genOf ar' (s.r x).pos = (s.r x).g
      cases hq : (s.r x).pos with
      | none => simp [genOf, hq] at hg ⊢; exact hg
      | some q =>
        have hqk : q ≠ k := hnw x hx q (by rw [hq]; exact Reach.here _)
        simp only [genOf, hq] at hg ⊢; rw [hfield q hqk]; exact hg
    · intro v hv hvS
      obtain ⟨w, hw, h1, h2⟩ := hc v hv hvS
      refine ⟨w, (hreach _ _).2 hw, ?_⟩
      show v ≤ (ar' w).h ∧ (ar' w).h ≤ (s.r x).S
      rw [hfield w (hnw x hx w hw)]; exact ⟨h1, h2⟩
  · exact hi.done_ok

theorem inv_flip {s : St R} (hi : Inv s) : Inv { s with epoch := s.epoch + 1 } where
  head_used := hi.head_used
  head_dec := hi.head_dec
  hist_dom := hi.hist_dom
  rec_hist := hi.rec_hist
  done_le := by have := hi.done_le; show s.doneE ≤ s.epoch + 1; omega
  epoch_le := fun x hx => by
    have := hi.epoch_le x hx; show s.doneE ≤ (s.r x).e ∧ (s.r x).e ≤ s.epoch + 1; omega
  floor_le := hi.floor_le
  walk_ok := hi.walk_ok
  done_ok := hi.done_ok

theorem inv_graceEnd {s : St R} (hi : Inv s) (hg : ∀ x, s.reg x → (s.r x).e = s.epoch) :
    Inv { s with doneE := s.epoch } where
  head_used := hi.head_used
  head_dec := hi.head_dec
  hist_dom := hi.hist_dom
  rec_hist := hi.rec_hist
  done_le := Nat.le_refl _
  epoch_le := fun x hx => by
    have := hg x hx; show s.epoch ≤ (s.r x).e ∧ (s.r x).e ≤ s.epoch; omega
  floor_le := hi.floor_le
  walk_ok := hi.walk_ok
  done_ok := hi.done_ok

theorem inv_raise {s : St R} (hi : Inv s) {f : Nat} (hf : s.floor ≤ f)
    (hS : ∀ x, s.reg x → f ≤ (s.r x).S) : Inv { s with floor := f } where
  head_used := hi.head_used
  head_dec := hi.head_dec
  hist_dom := fun v hv => by
    obtain ⟨k, hk, h1, h2⟩ := hi.hist_dom v hv
    refine ⟨k, hk, h1, ?_⟩
    show v = (s.ar k).h ∨ (s.ar k).h ≤ f
    rcases h2 with h2 | h2
    · exact Or.inl h2
    · exact Or.inr (by omega)
  rec_hist := hi.rec_hist
  done_le := hi.done_le
  epoch_le := hi.epoch_le
  floor_le := hS
  walk_ok := fun x hx => by
    obtain ⟨⟨hs, hd⟩, hg, hc⟩ := hi.walk_ok x hx
    exact ⟨⟨hs, hd⟩, hg, hc⟩
  done_ok := hi.done_ok

/-! ### Readers -/

/-- A step of reader `x` alone: the rest of the state, and every other
reader, are as they were. -/
theorem inv_reader {s : St R} (hi : Inv s) (x : R) (d : Rd)
    (hreg : d.ph ≠ .idle → (s.r x).ph ≠ .idle ∧ d.e = (s.r x).e ∧ d.S = (s.r x).S ∨
      (s.r x).ph = .idle ∧ d.ph = .reg ∧ d.e = s.epoch ∧ s.floor ≤ d.S)
    (hwalk : d.ph = .walk → Safe s d.pos d.e ∧ genOf s.ar d.pos = d.g ∧ Covers s d.pos d.S)
    (hdone : d.ph = .done →
      (∀ v, s.hist v → v ≤ d.S → ∃ h, d.res = some h ∧ v ≤ h) ∧
      (∀ h, d.res = some h → s.hist h ∧ h ≤ d.S)) :
    Inv { s with r := setF s.r x d } := by
  have other : ∀ y, y ≠ x → setF s.r x d y = s.r y := fun y e => setF_ne _ _ e
  constructor
  · exact hi.head_used
  · exact hi.head_dec
  · exact hi.hist_dom
  · exact hi.rec_hist
  · exact hi.done_le
  · intro y hy
    by_cases e : y = x
    · subst e
      simp only [St.reg, setF_same] at hy ⊢
      rcases hreg hy with ⟨h1, h2, _⟩ | ⟨_, _, h3, _⟩
      · rw [h2]; exact hi.epoch_le y h1
      · rw [h3]; exact ⟨hi.done_le, Nat.le_refl _⟩
    · simp only [St.reg, other y e] at hy ⊢; exact hi.epoch_le y hy
  · intro y hy
    by_cases e : y = x
    · subst e
      simp only [St.reg, setF_same] at hy ⊢
      rcases hreg hy with ⟨h1, _, h2⟩ | ⟨_, _, _, h3⟩
      · rw [h2]; exact hi.floor_le y h1
      · exact h3
    · simp only [St.reg, other y e] at hy ⊢; exact hi.floor_le y hy
  · intro y hy
    by_cases e : y = x
    · subst e; simp only [setF_same] at hy ⊢; exact hwalk hy
    · simp only [other y e] at hy ⊢; exact hi.walk_ok y hy
  · intro y hy
    by_cases e : y = x
    · subst e; simp only [setF_same] at hy ⊢; exact hdone hy
    · simp only [other y e] at hy ⊢; exact hi.done_ok y hy

/-- What is reached from a record's `prev` is reached from the record. -/
theorem reach_prev {rec : Nat → Rec} {i y : Nat} (h : Reach rec (rec i).prev y) :
    Reach rec (some i) y := by
  cases hp : (rec i).prev with
  | none => rw [hp] at h; exact (reach_none h).elim
  | some m =>
    rw [hp] at h
    exact reach_trans (Reach.next (Reach.here i) hp) h

theorem inv_step {s s' : St R} (hi : Inv s) (hs : Step s s') : Inv s' := by
  cases hs with
  | push i h hf hh hS hfl => exact inv_push hi hf hh hS hfl
  | unlink j k hj hp hjf => exact inv_unlink hi hj hp hjf
  | reclaim k e hl he => exact inv_reclaim hi hl he
  | flip => exact inv_flip hi
  | graceEnd hg => exact inv_graceEnd hi hg
  | raise f hf hS => exact inv_raise hi hf hS
  | rReg x S hx hS =>
    apply inv_reader hi x
    · intro _; exact Or.inr ⟨hx, rfl, rfl, hS⟩
    · intro h; cases h
    · intro h; cases h
  | rLoad x hx =>
    have hreg : s.reg x := fun e => by rw [e] at hx; cases hx
    apply inv_reader hi x
    · intro _; exact Or.inl ⟨hreg, rfl, rfl⟩
    · intro _
      refine ⟨⟨fun k hk => ?_, hi.head_dec⟩, rfl, ?_⟩
      · have h1 := hi.head_used k hk
        refine ⟨?_, fun e' h => ?_⟩
        · rw [h1]; intro h; cases h
        · have h' : (s.ar k).st = .limbo e' := h
          rw [h1] at h'; cases h'
      · intro v hv hvS
        obtain ⟨k, hk, h1, h2⟩ := hi.hist_dom v hv
        have := hi.floor_le x hreg
        refine ⟨k, hk, h1, ?_⟩
        rcases h2 with h2 | h2 <;> simp only at hvS ⊢ <;> omega
    · intro h; cases h
  | rNext x i hx hpos hgt =>
    have hreg : s.reg x := fun e => by rw [e] at hx; cases hx
    obtain ⟨⟨hsf, hd⟩, _, hc⟩ := hi.walk_ok x hx
    rw [hpos] at hsf hd hc
    apply inv_reader hi x
    · intro _; exact Or.inl ⟨hreg, rfl, rfl⟩
    · intro _
      refine ⟨⟨fun k hk => hsf k (reach_prev hk), fun k m hk hp => hd k m (reach_prev hk) hp⟩,
        rfl, ?_⟩
      intro v hv hvS
      obtain ⟨w, hw, h1, h2⟩ := hc v hv hvS
      rcases reach_cases hw with e | r
      · subst e; omega
      · exact ⟨w, r, h1, h2⟩
    · intro h
      have : (s.r x).ph = .done := h
      rw [hx] at this; cases this
  | rHit x i hx hpos hle =>
    have hreg : s.reg x := fun e => by rw [e] at hx; cases hx
    obtain ⟨⟨hsf, hd⟩, _, hc⟩ := hi.walk_ok x hx
    rw [hpos] at hsf hd hc
    apply inv_reader hi x
    · intro _; exact Or.inl ⟨hreg, rfl, rfl⟩
    · intro h; cases h
    · intro _
      refine ⟨fun v hv hvS => ?_, fun h hr => ?_⟩
      · obtain ⟨w, hw, h1, _⟩ := hc v hv hvS
        have := reach_le hd (Reach.here i) hw
        exact ⟨(s.ar i).h, rfl, by omega⟩
      · simp only [Option.some.injEq] at hr
        subst hr
        exact ⟨hi.rec_hist i (hsf i (Reach.here i)).1, hle⟩
  | rEnd x hx hpos =>
    have hreg : s.reg x := fun e => by rw [e] at hx; cases hx
    obtain ⟨_, _, hc⟩ := hi.walk_ok x hx
    rw [hpos] at hc
    apply inv_reader hi x
    · intro _; exact Or.inl ⟨hreg, rfl, rfl⟩
    · intro h; cases h
    · intro _
      refine ⟨fun v hv hvS => ?_, fun h hr => by cases hr⟩
      obtain ⟨w, hw, _⟩ := hc v hv hvS
      exact (reach_none hw).elim
  | rFin x hx =>
    apply inv_reader hi x
    · intro h; exact (h rfl).elim
    · intro h; cases h
    · intro h; cases h

/-- The states reached from the start. -/
inductive Reachable : St R → Prop
  | init : Reachable (init R)
  | step {s s' : St R} : Reachable s → Step s s' → Reachable s'

theorem inv_reachable {s : St R} (h : Reachable s) : Inv s := by
  induction h with
  | init => exact inv_init
  | step _ hs ih => exact inv_step ih hs

/-- A walking reader's record is not free, and is the record it loaded: no
writer refills a record while a reader may read it. -/
theorem reads_safe {s : St R} (h : Reachable s) (x : R) (i : Nat)
    (hx : (s.r x).ph = .walk) (hp : (s.r x).pos = some i) :
    (s.ar i).st ≠ .free ∧ (s.ar i).gen = (s.r x).g := by
  obtain ⟨⟨hsf, _⟩, hg, _⟩ := (inv_reachable h).walk_ok x hx
  rw [hp] at hsf hg
  exact ⟨(hsf i (Reach.here i)).1, hg⟩

/-- A reader that has finished returns the newest version at or below its
snapshot of every version ever pushed, or none if there is none. -/
theorem result_newest {s : St R} (h : Reachable s) (x : R) (hx : (s.r x).ph = .done) :
    (∀ v, (s.r x).res = some v →
      s.hist v ∧ v ≤ (s.r x).S ∧ ∀ u, s.hist u → u ≤ (s.r x).S → u ≤ v) ∧
    ((s.r x).res = none → ∀ u, s.hist u → (s.r x).S < u) := by
  obtain ⟨h1, h2⟩ := (inv_reachable h).done_ok x hx
  refine ⟨fun v hv => ⟨(h2 v hv).1, (h2 v hv).2, fun u hu huS => ?_⟩, fun hn u hu => ?_⟩
  · obtain ⟨w, hw, hle⟩ := h1 u hu huS
    rw [hv] at hw; cases hw; exact hle
  · apply Nat.lt_of_not_le
    intro huS
    obtain ⟨w, hw, _⟩ := h1 u hu huS
    rw [hn] at hw; cases hw

end NewLocking.Chain
