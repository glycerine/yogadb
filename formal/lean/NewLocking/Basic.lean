/-
Shared definitions for the NEW_LOCKING.md proofs: partial maps from keys to
entries, and replaying a log of writes into one.

No Mathlib; core Lean 4 only.
-/
namespace NewLocking

/-- A layer (memtable or the lower store): a partial map from keys to entries.
An entry is a value or a tombstone; these proofs never need to know which. -/
abbrev Layer (K E : Type) := K → Option E

variable {K E : Type} [DecidableEq K]

/-- The layer with nothing in it. -/
def Layer.empty : Layer K E := fun _ => none

/-- `m` with key `k` set to `v`. -/
def upd (m : Layer K E) (k : K) (v : Option E) : Layer K E :=
  fun x => if x = k then v else m x

@[simp] theorem upd_same (m : Layer K E) (k : K) (v : Option E) : upd m k v k = v := by
  simp [upd]

@[simp] theorem upd_other (m : Layer K E) {k x : K} (v : Option E) (h : x ≠ k) :
    upd m k v x = m x := by
  simp [upd, h]

/-- Apply a log of writes, oldest first. -/
def replay (m : Layer K E) : List (K × E) → Layer K E
  | [] => m
  | (k, e) :: rest => replay (upd m k (some e)) rest

/-- The last entry the log writes for `k`, if it writes `k` at all. -/
def lastWrite : List (K × E) → K → Option E
  | [], _ => none
  | (k, e) :: rest, x =>
    match lastWrite rest x with
    | some e' => some e'
    | none => if x = k then some e else none

/-- Replaying a log gives each key its last write, or leaves it alone. -/
theorem replay_eq (l : List (K × E)) (m : Layer K E) (x : K) :
    replay m l x = match lastWrite l x with
      | some e => some e
      | none => m x := by
  induction l generalizing m with
  | nil => simp [replay, lastWrite]
  | cons a rest ih =>
    obtain ⟨k, e⟩ := a
    simp only [replay, lastWrite]
    rw [ih]
    cases h : lastWrite rest x with
    | some e' => simp
    | none =>
      by_cases hx : x = k
      · simp [hx]
      · simp [hx, upd]

theorem replay_append (a b : List (K × E)) (m : Layer K E) :
    replay m (a ++ b) = replay (replay m a) b := by
  induction a generalizing m with
  | nil => rfl
  | cons x rest ih =>
    obtain ⟨k, e⟩ := x
    simp [replay, ih]

end NewLocking
