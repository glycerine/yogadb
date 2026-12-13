/-
Lock-free reads of a copy-on-write tree (MVCC.md, step 5: the sparse index
and the FlexTree without read stripes).

The tree's nodes live in an arena. A writer (the flusher, the only writer
of these structures) never changes a node a reader may reach: it fills free
nodes with new contents (a node's children and its value), and publishes a
new root once every node reachable from it is filled. A node no longer
reachable from the published root is retired: it goes to limbo, tagged
with the epoch. A node in limbo becomes free, to be filled again, only
once a grace period has ended after it was retired (`e < doneE`).

A reader takes no lock. It registers (records the epoch), loads the root,
and walks down one node per step, choosing a child at each, until it reads
a node's value or reaches no node.

Theorems, for any number of readers and any interleaving:
* `reads_safe`: a walking reader's node is never free, and still has the
  generation it had when the reader got to it: it is never refilled under
  the reader.
* `reads_published`: a reader that finishes has read a value of the tree
  exactly as it was published when the reader loaded the root (`A`, `R`,
  ghost copies of the arena and the root then), along a path from that
  root; or reached no node.

No Mathlib; core Lean 4 only.
-/
set_option linter.unusedSectionVars false

namespace NewLocking.Cow

/-- `f` with `a` mapped to `b`. -/
def setF {α β : Type} [DecidableEq α] (f : α → β) (a : α) (b : β) : α → β :=
  fun x => if x = a then b else f x

@[simp] theorem setF_same {α β : Type} [DecidableEq α] (f : α → β) (a : α) (b : β) :
    setF f a b a = b := by simp [setF]

@[simp] theorem setF_ne {α β : Type} [DecidableEq α] (f : α → β) {a x : α} (b : β)
    (h : x ≠ a) : setF f a b x = f x := by simp [setF, h]

inductive NSt where
  | free
  | used
  | limbo (e : Nat)
deriving DecidableEq

/-- A node: its children, by label, its value, and a generation, bumped
each time it is filled. -/
structure Node where
  st : NSt
  kid : Nat → Option Nat
  val : Nat
  gen : Nat

inductive RPh where
  | idle | reg | walk | done
deriving DecidableEq

/-- A reader: its registration epoch `e`; (ghost) the arena `A` and the
root `R` when it loaded the root; its position `pos`, the generation `g`
its node had when it got there, and its result. -/
structure Rd where
  ph : RPh
  e : Nat
  A : Nat → Node
  R : Option Nat
  pos : Option Nat
  g : Nat
  res : Option Nat

structure St (Rr : Type) where
  ar : Nat → Node
  root : Option Nat
  epoch : Nat
  /-- the epoch the last grace period ended at -/
  doneE : Nat
  r : Rr → Rd

/-- Node `k` can be reached from `p` by following children. -/
inductive Reach (ar : Nat → Node) : Option Nat → Nat → Prop
  | here (i : Nat) : Reach ar (some i) i
  | next {p : Option Nat} {j k : Nat} (l : Nat) : Reach ar p j → (ar j).kid l = some k → Reach ar p k

variable {Rr : Type} [DecidableEq Rr]

def genOf (ar : Nat → Node) : Option Nat → Nat
  | some i => (ar i).gen
  | none => 0

def St.reg (s : St Rr) (x : Rr) : Prop := (s.r x).ph ≠ .idle

inductive Step : St Rr → St Rr → Prop
  /-- Fill free node `i` with contents `kid`, `v`. -/
  | fill (s : St Rr) (i : Nat) (kid : Nat → Option Nat) (v : Nat) :
      (s.ar i).st = .free →
      Step s { s with ar := setF s.ar i ⟨.used, kid, v, (s.ar i).gen + 1⟩ }
  /-- Publish node `i` as the root, every node reachable from it filled. -/
  | publish (s : St Rr) (i : Nat) :
      (∀ j, Reach s.ar (some i) j → (s.ar j).st = .used) →
      Step s { s with root := some i }
  /-- Retire node `k`, no longer reachable from the root: it goes to limbo. -/
  | retire (s : St Rr) (k : Nat) :
      (s.ar k).st = .used → ¬ Reach s.ar s.root k →
      Step s { s with ar := setF s.ar k { s.ar k with st := .limbo s.epoch } }
  /-- A node in limbo since before the last grace period ended is free. -/
  | reclaim (s : St Rr) (k e : Nat) :
      (s.ar k).st = .limbo e → e < s.doneE →
      Step s { s with ar := setF s.ar k { s.ar k with st := .free } }
  /-- A grace period: flip the epoch, ... -/
  | flip (s : St Rr) :
      Step s { s with epoch := s.epoch + 1 }
  /-- ... and end it once every registered reader registered after the
  flip. -/
  | graceEnd (s : St Rr) :
      (∀ x, s.reg x → (s.r x).e = s.epoch) →
      Step s { s with doneE := s.epoch }
  | rReg (s : St Rr) (x : Rr) :
      (s.r x).ph = .idle →
      Step s { s with r := setF s.r x { s.r x with ph := .reg, e := s.epoch } }
  /-- Load the root. -/
  | rLoad (s : St Rr) (x : Rr) :
      (s.r x).ph = .reg →
      Step s { s with r := setF s.r x { s.r x with ph := .walk, A := s.ar, R := s.root,
                                                    pos := s.root, g := genOf s.ar s.root } }
  /-- Read node `i`'s child `l`, and go there. -/
  | rDown (s : St Rr) (x : Rr) (i l : Nat) :
      (s.r x).ph = .walk → (s.r x).pos = some i →
      Step s { s with r := setF s.r x { s.r x with pos := (s.ar i).kid l,
                                                    g := genOf s.ar ((s.ar i).kid l) } }
  /-- Read node `i`'s value: that is the answer. -/
  | rRead (s : St Rr) (x : Rr) (i : Nat) :
      (s.r x).ph = .walk → (s.r x).pos = some i →
      Step s { s with r := setF s.r x { s.r x with ph := .done, res := some (s.ar i).val } }
  /-- No node here. -/
  | rNone (s : St Rr) (x : Rr) :
      (s.r x).ph = .walk → (s.r x).pos = none →
      Step s { s with r := setF s.r x { s.r x with ph := .done, res := none } }
  | rFin (s : St Rr) (x : Rr) :
      (s.r x).ph = .done →
      Step s { s with r := setF s.r x { s.r x with ph := .idle } }

/-! ### Reachability -/

/-- Reachability depends only on the children of the nodes reached. -/
theorem reach_frame {ar ar' : Nat → Node} {p : Option Nat}
    (hag : ∀ j, Reach ar p j → (ar' j).kid = (ar j).kid) {k : Nat}
    (h : Reach ar p k) : Reach ar' p k := by
  induction h with
  | here i => exact Reach.here i
  | next l hj hp ih => exact Reach.next l (ih hag) (by rw [hag _ hj]; exact hp)

theorem reach_frame' {ar ar' : Nat → Node} {p : Option Nat}
    (hag : ∀ j, Reach ar p j → (ar' j).kid = (ar j).kid) {k : Nat}
    (h : Reach ar' p k) : Reach ar p k := by
  induction h with
  | here i => exact Reach.here i
  | next l hj hp ih => exact Reach.next l (ih hag) (by rw [← hag _ (ih hag)]; exact hp)

/-- Changing only a node not reached leaves reachability as it was. -/
theorem reach_set_iff {ar : Nat → Node} {p : Option Nat} {i : Nat} (n : Node)
    (hni : ¬ Reach ar p i) {k : Nat} : Reach (setF ar i n) p k ↔ Reach ar p k := by
  have hag : ∀ j, Reach ar p j → (setF ar i n j).kid = (ar j).kid := by
    intro j hj
    have : j ≠ i := fun e => hni (e ▸ hj)
    simp [setF_ne _ _ this]
  exact ⟨reach_frame' hag, reach_frame hag⟩

/-- Changing a node's state only leaves reachability as it was. -/
theorem reach_st_iff {ar : Nat → Node} {p : Option Nat} {i : Nat} (t : NSt) {k : Nat} :
    Reach (setF ar i { ar i with st := t }) p k ↔ Reach ar p k := by
  have hag : ∀ j, Reach ar p j → (setF ar i { ar i with st := t } j).kid = (ar j).kid := by
    intro j _
    by_cases e : j = i
    · subst e; simp
    · simp [setF_ne _ _ e]
  exact ⟨reach_frame' hag, reach_frame hag⟩

/-! ### The invariant -/

/-- What reader `x` loaded: every node reachable from its root, as the
arena was then, is not free and has the contents it had then; if in
limbo, it was retired after the reader registered. -/
def Kept (s : St Rr) (x : Rr) : Prop :=
  ∀ j, Reach (s.r x).A (s.r x).R j →
    (s.ar j).st ≠ .free ∧ (s.ar j).kid = ((s.r x).A j).kid ∧ (s.ar j).val = ((s.r x).A j).val ∧
    (s.ar j).gen = ((s.r x).A j).gen ∧ ∀ e, (s.ar j).st = .limbo e → (s.r x).e ≤ e

structure Inv (s : St Rr) : Prop where
  done_le : s.doneE ≤ s.epoch
  /-- Every node reachable from the root is filled. -/
  root_used : ∀ j, Reach s.ar s.root j → (s.ar j).st = .used
  reg_e : ∀ x, s.reg x → s.doneE ≤ (s.r x).e ∧ (s.r x).e ≤ s.epoch
  kept : ∀ x, (s.r x).ph = .walk → Kept s x
  /-- A walking reader is on a node reachable from its root, with the
  generation it had then, or on none. -/
  at_pos : ∀ x, (s.r x).ph = .walk →
    ∀ i, (s.r x).pos = some i → Reach (s.r x).A (s.r x).R i ∧ (s.r x).g = ((s.r x).A i).gen
  /-- A finished reader read a value of its root's tree, or reached no node. -/
  result : ∀ x, (s.r x).ph = .done →
    (s.r x).res = none ∨ ∃ i, Reach (s.r x).A (s.r x).R i ∧ (s.r x).res = some ((s.r x).A i).val

/-! ### Each step keeps it -/

/-- Steps that change one reader's record only. -/
theorem inv_reader {s : St Rr} (hi : Inv s) (x0 : Rr) (v : Rd)
    (hreg : v.ph ≠ .idle → s.doneE ≤ v.e ∧ v.e ≤ s.epoch)
    (hk : v.ph = .walk → ∀ j, Reach v.A v.R j →
      (s.ar j).st ≠ .free ∧ (s.ar j).kid = (v.A j).kid ∧ (s.ar j).val = (v.A j).val ∧
      (s.ar j).gen = (v.A j).gen ∧ ∀ e, (s.ar j).st = .limbo e → v.e ≤ e)
    (hp : v.ph = .walk → ∀ i, v.pos = some i → Reach v.A v.R i ∧ v.g = (v.A i).gen)
    (hres : v.ph = .done → v.res = none ∨ ∃ i, Reach v.A v.R i ∧ v.res = some (v.A i).val) :
    Inv { s with r := setF s.r x0 v } := by
  refine ⟨hi.done_le, hi.root_used, ?_, ?_, ?_, ?_⟩
  · intro x hx
    by_cases e : x = x0
    · subst e; simp only [St.reg, setF_same] at hx ⊢; exact hreg hx
    · simp only [St.reg, setF_ne _ _ e] at hx ⊢; exact hi.reg_e x hx
  · intro x hx
    by_cases e : x = x0
    · subst e; simp only [setF_same] at hx; intro j hj; simp only [setF_same] at hj ⊢; exact hk hx j hj
    · simp only [setF_ne _ _ e] at hx; intro j hj; simp only [setF_ne _ _ e] at hj ⊢
      exact hi.kept x hx j hj
  · intro x hx i hpos
    by_cases e : x = x0
    · subst e; simp only [setF_same] at hx hpos ⊢; exact hp hx i hpos
    · simp only [setF_ne _ _ e] at hx hpos ⊢; exact hi.at_pos x hx i hpos
  · intro x hx
    by_cases e : x = x0
    · subst e; simp only [setF_same] at hx ⊢; exact hres hx
    · simp only [setF_ne _ _ e] at hx ⊢; exact hi.result x hx

theorem inv_fill {s : St Rr} (hi : Inv s) (i : Nat) (kid : Nat → Option Nat) (v : Nat)
    (h1 : (s.ar i).st = .free) :
    Inv { s with ar := setF s.ar i ⟨.used, kid, v, (s.ar i).gen + 1⟩ } := by
  have hnr : ¬ Reach s.ar s.root i := fun h => by
    have := hi.root_used i h; rw [h1] at this; cases this
  refine ⟨hi.done_le, ?_, hi.reg_e, ?_, hi.at_pos, hi.result⟩
  · intro j hj
    have hj' := (reach_set_iff _ hnr).1 hj
    have : j ≠ i := fun e => hnr (e ▸ hj')
    simp only [setF_ne _ _ this]; exact hi.root_used j hj'
  · intro x hx j hj
    obtain ⟨a, b, c, d, f⟩ := hi.kept x hx j hj
    have : j ≠ i := fun e => by subst e; exact a h1
    simp only [setF_ne _ _ this]; exact ⟨a, b, c, d, f⟩

theorem inv_publish {s : St Rr} (hi : Inv s) (i : Nat)
    (h1 : ∀ j, Reach s.ar (some i) j → (s.ar j).st = .used) :
    Inv { s with root := some i } :=
  ⟨hi.done_le, h1, hi.reg_e, hi.kept, hi.at_pos, hi.result⟩

theorem inv_retire {s : St Rr} (hi : Inv s) (k : Nat) (_h1 : (s.ar k).st = .used)
    (h2 : ¬ Reach s.ar s.root k) :
    Inv { s with ar := setF s.ar k { s.ar k with st := .limbo s.epoch } } := by
  refine ⟨hi.done_le, ?_, hi.reg_e, ?_, hi.at_pos, hi.result⟩
  · intro j hj
    have hj' := (reach_st_iff _).1 hj
    have : j ≠ k := fun e => h2 (e ▸ hj')
    simp only [setF_ne _ _ this]; exact hi.root_used j hj'
  · intro x hx j hj
    obtain ⟨a, b, c, d, f⟩ := hi.kept x hx j hj
    by_cases e : j = k
    · subst e
      have hreg : s.reg x := by simp only [St.reg]; rw [hx]; intro h; cases h
      refine ⟨by simp, by simp [b], by simp [c], by simp [d], fun e' he => ?_⟩
      simp at he; subst he; exact (hi.reg_e x hreg).2
    · simp only [setF_ne _ _ e]; exact ⟨a, b, c, d, f⟩

theorem inv_reclaim {s : St Rr} (hi : Inv s) (k e : Nat) (h1 : (s.ar k).st = .limbo e)
    (h2 : e < s.doneE) :
    Inv { s with ar := setF s.ar k { s.ar k with st := .free } } := by
  have hnr : ¬ Reach s.ar s.root k := fun h => by
    have := hi.root_used k h; rw [h1] at this; cases this
  refine ⟨hi.done_le, ?_, hi.reg_e, ?_, hi.at_pos, hi.result⟩
  · intro j hj
    have hj' := (reach_st_iff _).1 hj
    have : j ≠ k := fun e => hnr (e ▸ hj')
    simp only [setF_ne _ _ this]; exact hi.root_used j hj'
  · intro x hx j hj
    obtain ⟨a, b, c, d, f⟩ := hi.kept x hx j hj
    by_cases ej : j = k
    · -- a node the reader may reach was retired after it registered,
      -- and no grace period has ended since it registered
      subst ej
      have hreg : s.reg x := by simp only [St.reg]; rw [hx]; intro h; cases h
      have := f e h1
      have := (hi.reg_e x hreg).1
      omega
    · simp only [setF_ne _ _ ej]; exact ⟨a, b, c, d, f⟩

theorem inv_flip {s : St Rr} (hi : Inv s) : Inv { s with epoch := s.epoch + 1 } := by
  refine ⟨by have := hi.done_le; dsimp only; omega, hi.root_used, ?_, hi.kept, hi.at_pos, hi.result⟩
  intro x hx
  have := hi.reg_e x hx
  dsimp only; omega

theorem inv_graceEnd {s : St Rr} (hi : Inv s) (h1 : ∀ x, s.reg x → (s.r x).e = s.epoch) :
    Inv { s with doneE := s.epoch } := by
  refine ⟨Nat.le_refl _, hi.root_used, ?_, hi.kept, hi.at_pos, hi.result⟩
  intro x hx
  have := h1 x hx
  exact ⟨by dsimp only; omega, by dsimp only; omega⟩

theorem inv_step {s s' : St Rr} (hi : Inv s) (hs : Step s s') : Inv s' := by
  cases hs with
  | fill i kid v h1 => exact inv_fill hi i kid v h1
  | publish i h1 => exact inv_publish hi i h1
  | retire k h1 h2 => exact inv_retire hi k h1 h2
  | reclaim k e h1 h2 => exact inv_reclaim hi k e h1 h2
  | flip => exact inv_flip hi
  | graceEnd h1 => exact inv_graceEnd hi h1
  | rReg x h1 =>
    exact inv_reader hi x _ (fun _ => ⟨hi.done_le, Nat.le_refl _⟩)
      (fun h => by simp at h) (fun h => by simp at h) (fun h => by simp at h)
  | rLoad x h1 =>
    have hreg : s.reg x := by simp only [St.reg]; rw [h1]; intro h; cases h
    refine inv_reader hi x _ (fun _ => hi.reg_e x hreg) ?_ ?_ (fun h => by simp at h)
    · intro _ j hj
      simp only at hj
      have hu := hi.root_used j hj
      refine ⟨(by rw [hu]; intro h; cases h), rfl, rfl, rfl, fun e he => ?_⟩
      rw [hu] at he; cases he
    · intro _ i hpos
      simp only at hpos ⊢
      rw [hpos]
      exact ⟨Reach.here i, rfl⟩
  | rDown x i l h1 h2 =>
    have hreg : s.reg x := by simp only [St.reg]; rw [h1]; intro h; cases h
    obtain ⟨hri, _⟩ := hi.at_pos x h1 i h2
    obtain ⟨_, hkid, _, _, _⟩ := hi.kept x h1 i hri
    refine inv_reader hi x _ (fun _ => hi.reg_e x hreg) ?_ ?_ (fun h => by simp at h; rw [h1] at h; cases h)
    · intro _ j hj; exact hi.kept x h1 j hj
    · intro _ k hpos
      simp only at hpos ⊢
      have hk : ((s.r x).A i).kid l = some k := by rw [← hkid]; exact hpos
      have hrk := Reach.next l hri hk
      refine ⟨hrk, ?_⟩
      rw [hpos]; simp only [genOf]
      exact (hi.kept x h1 k hrk).2.2.2.1
  | rRead x i h1 h2 =>
    have hreg : s.reg x := by simp only [St.reg]; rw [h1]; intro h; cases h
    obtain ⟨hri, _⟩ := hi.at_pos x h1 i h2
    obtain ⟨_, _, hval, _, _⟩ := hi.kept x h1 i hri
    refine inv_reader hi x _ (fun _ => hi.reg_e x hreg) (fun h => by simp at h)
      (fun h => by simp at h) ?_
    intro _
    exact Or.inr ⟨i, hri, by simp only; rw [hval]⟩
  | rNone x h1 _ =>
    have hreg : s.reg x := by simp only [St.reg]; rw [h1]; intro h; cases h
    exact inv_reader hi x _ (fun _ => hi.reg_e x hreg) (fun h => by simp at h)
      (fun h => by simp at h) (fun _ => Or.inl rfl)
  | rFin x _ =>
    exact inv_reader hi x _ (fun h => by simp at h) (fun h => by simp at h)
      (fun h => by simp at h) (fun h => by simp at h)

/-! ### Runs -/

def Init (s : St Rr) : Prop :=
  s.root = none ∧ s.epoch = 0 ∧ s.doneE = 0 ∧ (∀ x, (s.r x).ph = .idle)

inductive Reachable : St Rr → Prop
  | init (s : St Rr) : Init s → Reachable s
  | step (s s' : St Rr) : Reachable s → Step s s' → Reachable s'

theorem reach_none {ar : Nat → Node} {k : Nat} (h : Reach ar none k) : False := by
  generalize hp : (none : Option Nat) = p at h
  induction h with
  | here => cases hp
  | next _ _ _ ih => exact ih hp

theorem inv_init {s : St Rr} (h : Init s) : Inv s := by
  obtain ⟨hr, he, hd, hx⟩ := h
  refine ⟨by omega, fun j hj => ?_, fun x hx' => ?_, fun x h => ?_, fun x h => ?_, fun x h => ?_⟩
  · rw [hr] at hj; exact (reach_none hj).elim
  · exact absurd (hx x) hx'
  · rw [hx x] at h; cases h
  · rw [hx x] at h; cases h
  · rw [hx x] at h; cases h

theorem inv_reachable {s : St Rr} (h : Reachable s) : Inv s := by
  induction h with
  | init s hs => exact inv_init hs
  | step s s' _ hst ih => exact inv_step ih hst

/-- **Reads are safe**: a walking reader's node is never free, and has the
generation it had when the reader got to it. -/
theorem reads_safe {s : St Rr} (h : Reachable s) {x : Rr} {i : Nat}
    (hw : (s.r x).ph = .walk) (hp : (s.r x).pos = some i) :
    (s.ar i).st ≠ .free ∧ (s.ar i).gen = (s.r x).g := by
  have hi := inv_reachable h
  obtain ⟨hri, hg⟩ := hi.at_pos x hw i hp
  obtain ⟨a, _, _, d, _⟩ := hi.kept x hw i hri
  exact ⟨a, by rw [d, hg]⟩

/-- **Reads see the published tree**: a finished reader read a value of
the tree as it was published when the reader loaded the root, along a path
from that root, or reached no node. -/
theorem reads_published {s : St Rr} (h : Reachable s) {x : Rr} (hd : (s.r x).ph = .done) :
    (s.r x).res = none ∨ ∃ i, Reach (s.r x).A (s.r x).R i ∧ (s.r x).res = some ((s.r x).A i).val :=
  (inv_reachable h).result x hd

end NewLocking.Cow
