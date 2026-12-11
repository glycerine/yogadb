/-
The three layers of NEW_LOCKING.md section 3 and the data rules D1 to D5.

For any key and entry types:
* rotation, install and drop never change what a reader sees;
* so the three layers behave exactly like one map that only Puts change;
* the two-step Get (active under the shard lock, then frozen and lower
  later, all under one stripe) returns the value the key had at step one.
-/
import NewLocking.Basic

namespace NewLocking

/-- The active memtable, the frozen memtable (empty when there is none), and
the lower layer. -/
structure Store (K E : Type) where
  active : Layer K E
  frozen : Layer K E
  lower : Layer K E

variable {K E : Type} [DecidableEq K]

/-- What is below the active memtable for `k`: frozen first, then lower. -/
def Store.below (s : Store K E) (k : K) : Option E :=
  match s.frozen k with
  | some e => some e
  | none => s.lower k

/-- Rule D1: what a reader sees for `k`. -/
def Store.view (s : Store K E) (k : K) : Option E :=
  match s.active k with
  | some e => some e
  | none => s.below k

def Store.init : Store K E := ⟨Layer.empty, Layer.empty, Layer.empty⟩

/-- Put or Delete: write an entry into the active memtable. -/
def Store.put (s : Store K E) (k : K) (e : E) : Store K E :=
  { s with active := upd s.active k (some e) }

/-- Rotation: the active memtable becomes the frozen one. -/
def Store.rotate (s : Store K E) : Store K E :=
  { active := Layer.empty, frozen := s.active, lower := s.lower }

/-- Install the frozen entry for `k`, if any, into the lower layer (D3). -/
def Store.install (s : Store K E) (k : K) : Store K E :=
  match s.frozen k with
  | some e => { s with lower := upd s.lower k (some e) }
  | none => s

/-- Drop the frozen memtable. -/
def Store.drop (s : Store K E) : Store K E :=
  { s with frozen := Layer.empty }

/-- Every frozen entry is in the lower layer: the precondition of D4. -/
def Store.Installed (s : Store K E) : Prop :=
  ∀ k e, s.frozen k = some e → s.lower k = some e

/-! ### Each step, seen by a reader -/

theorem view_put (s : Store K E) (k : K) (e : E) (x : K) :
    (s.put k e).view x = if x = k then some e else s.view x := by
  by_cases h : x = k
  · simp [Store.view, Store.put, h]
  · simp [Store.view, Store.put, Store.below, h]

omit [DecidableEq K] in
/-- D5: rotation, done when there is no frozen memtable, is invisible. -/
theorem view_rotate (s : Store K E) (h : ∀ k, s.frozen k = none) :
    s.rotate.view = s.view := by
  funext x
  simp only [Store.view, Store.rotate, Store.below, Layer.empty, h]

/-- D3: installing a frozen entry is invisible, whatever the lower layer
held and however many times it is repeated. -/
theorem view_install (s : Store K E) (k : K) : (s.install k).view = s.view := by
  funext x
  unfold Store.install
  cases hf : s.frozen k with
  | none => rfl
  | some e =>
    simp only [Store.view, Store.below]
    by_cases hx : x = k
    · subst hx; simp [hf]
    · simp [hx]

omit [DecidableEq K] in
/-- D4: dropping a fully installed frozen memtable is invisible. -/
theorem view_drop (s : Store K E) (h : s.Installed) : s.drop.view = s.view := by
  funext x
  simp only [Store.view, Store.drop, Store.below, Layer.empty]
  cases s.active x with
  | some _ => rfl
  | none =>
    cases hf : s.frozen x with
    | none => rfl
    | some e => simp [h x e hf]

/-- A retried install changes nothing at all. -/
theorem install_idem (s : Store K E) (k : K) : (s.install k).install k = s.install k := by
  unfold Store.install
  cases hf : s.frozen k with
  | none => simp [hf]
  | some e =>
    simp only [hf]
    congr 1
    funext x
    by_cases hx : x = k <;> simp [upd, hx]

/-! ### The three layers are one map -/

/-- States reachable under the data rules, with the write history that
produced them. -/
inductive Reach : Store K E → List (K × E) → Prop where
  | init : Reach Store.init []
  | put {s h} (k : K) (e : E) : Reach s h → Reach (s.put k e) (h ++ [(k, e)])
  | rotate {s h} : Reach s h → (∀ k, s.frozen k = none) → Reach s.rotate h
  | install {s h} (k : K) : Reach s h → Reach (s.install k) h
  | drop {s h} : Reach s h → s.Installed → Reach s.drop h

/-- **Readers see exactly the write history applied to an empty map.**
Rotation, install and drop, in any order and any number, never show. -/
theorem view_eq_history {s : Store K E} {h : List (K × E)} (r : Reach s h) :
    s.view = replay Layer.empty h := by
  induction r with
  | init => funext x; simp [Store.view, Store.init, Store.below, Layer.empty, replay]
  | put k e _ ih =>
    funext x
    rw [view_put, replay_append, ← ih]
    simp only [replay, upd]
  | rotate _ hf ih => rw [view_rotate _ hf, ih]
  | install k _ ih => rw [view_install, ih]
  | drop _ hi ih => rw [view_drop _ hi, ih]

/-! ### The two-step Get -/

/-- While a Get holds its stripe, only Puts can happen (section 6). -/
inductive Puts : Store K E → Store K E → Prop where
  | refl (s) : Puts s s
  | step {s t} (k : K) (e : E) : Puts s t → Puts s (t.put k e)

/-- Puts do not touch what is below the active memtable. -/
theorem puts_below {s t : Store K E} (h : Puts s t) : t.below = s.below := by
  induction h with
  | refl => rfl
  | step k e _ ih => rw [← ih]; rfl

/-- **Get, miss in the active memtable.** If the key was absent from the
active memtable at step one, then reading frozen-then-lower at any later
moment under the same stripe gives what the key held at step one. -/
theorem get_miss {s t : Store K E} {k : K} (hmiss : s.active k = none) (h : Puts s t) :
    t.below k = s.view k := by
  rw [puts_below h]
  simp [Store.view, hmiss]

omit [DecidableEq K] in
/-- **Get, hit in the active memtable.** -/
theorem get_hit {s : Store K E} {k : K} {e : E} (hhit : s.active k = some e) :
    s.view k = some e := by
  simp [Store.view, hhit]

end NewLocking
