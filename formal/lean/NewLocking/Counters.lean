/-
The live-key counters, rules C1 to C4 of NEW_LOCKING.md section 8.

The stored counter is the sum, over keys, of the weight of every layer entry.
Writes keep it up to date without ever looking below the active memtable;
the flush subtracts what it overwrites. A reader subtracts the corrections
still pending. The result is exactly the weight of what readers see.

`w` is any weight with `w none = 0`: 1 for a live value and 0 for a
tombstone gives the live-key count; other weights give the big-value count,
the small-value count and the byte totals.

`frozenU` is the part of the frozen memtable not yet installed.
-/
import NewLocking.Basic

namespace NewLocking

variable {K E : Type} [DecidableEq K]

/-! ### One key -/

/-- What key `k`'s entries add to the stored counter. -/
def contrib (w : Option E → Int) (a f l : Option E) : Int := w a + w f + w l

/-- First of two optional entries. -/
def orElse (a b : Option E) : Option E :=
  match a with
  | some e => some e
  | none => b

/-- C4: the corrections still pending for one key. An active entry will
replace what is below it; an uninstalled frozen entry will replace the
lower entry. -/
def pending (w : Option E → Int) (a f l : Option E) : Int :=
  (if a.isSome then w (orElse f l) else 0) + (if f.isSome then w l else 0)

/-- What a reader sees for one key (rule D1). -/
def seen (a f l : Option E) : Option E := orElse a (orElse f l)

/-- **Per key, stored minus pending is exactly what readers see.** -/
theorem exact_one (w : Option E → Int) (hw : w none = 0) (a f l : Option E) :
    contrib w a f l - pending w a f l = w (seen a f l) := by
  cases a <;> cases f <;> simp [contrib, pending, seen, orElse, hw] <;> omega

/-! ### All keys -/

/-- The layers and the stored counter. -/
structure CStore (K E : Type) where
  active : Layer K E
  frozenU : Layer K E
  lower : Layer K E
  C : Int

/-- The sum of `f` over a list of keys. -/
def sumOver (keys : List K) (f : K → Int) : Int := (keys.map f).sum

def CStore.total (w : Option E → Int) (keys : List K) (s : CStore K E) : Int :=
  sumOver keys fun k => contrib w (s.active k) (s.frozenU k) (s.lower k)

def CStore.pendingTotal (w : Option E → Int) (keys : List K) (s : CStore K E) : Int :=
  sumOver keys fun k => pending w (s.active k) (s.frozenU k) (s.lower k)

def CStore.seenTotal (w : Option E → Int) (keys : List K) (s : CStore K E) : Int :=
  sumOver keys fun k => w (seen (s.active k) (s.frozenU k) (s.lower k))

/-- The invariant: the stored counter is the sum of all layer entries. -/
def CStore.Inv (w : Option E → Int) (keys : List K) (s : CStore K E) : Prop :=
  s.C = s.total w keys

omit [DecidableEq K] in
theorem sumOver_sub (keys : List K) (f g : K → Int) :
    sumOver keys f - sumOver keys g = sumOver keys fun k => f k - g k := by
  induction keys with
  | nil => simp [sumOver]
  | cons x xs ih =>
    simp only [sumOver, List.map_cons, List.sum_cons] at *
    omega

omit [DecidableEq K] in
theorem sumOver_congr (keys : List K) (f g : K → Int) (h : ∀ k, k ∈ keys → f k = g k) :
    sumOver keys f = sumOver keys g := by
  induction keys with
  | nil => rfl
  | cons x xs ih =>
    simp only [sumOver, List.map_cons, List.sum_cons] at *
    rw [h x (by simp), ih (fun k hk => h k (by simp [hk]))]

/-- Changing `f` at one key of a duplicate-free list changes the sum by the
change at that key. -/
theorem sumOver_change (keys : List K) (hnd : keys.Nodup) (k : K) (hk : k ∈ keys)
    (f g : K → Int) (hsame : ∀ x, x ≠ k → g x = f x) :
    sumOver keys g = sumOver keys f + (g k - f k) := by
  induction keys with
  | nil => cases hk
  | cons x xs ih =>
    have hnd' := List.nodup_cons.mp hnd
    simp only [sumOver, List.map_cons, List.sum_cons]
    by_cases hx : x = k
    · subst hx
      have hrest : sumOver xs g = sumOver xs f :=
        sumOver_congr xs g f (fun y hy => hsame y (fun h => hnd'.1 (h ▸ hy)))
      simp only [sumOver] at hrest
      omega
    · have hk' : k ∈ xs := by
        rcases List.mem_cons.mp hk with h | h
        · exact absurd h.symm hx
        · exact h
      have := ih hnd'.2 hk'
      simp only [sumOver] at this
      rw [hsame x hx]
      omega

omit [DecidableEq K] in
/-- **C4: stored minus pending is exactly the weight of what readers see.** -/
theorem count_exact (w : Option E → Int) (hw : w none = 0) (keys : List K)
    (s : CStore K E) (hinv : s.Inv w keys) :
    s.C - s.pendingTotal w keys = s.seenTotal w keys := by
  rw [hinv, CStore.total, CStore.pendingTotal, CStore.seenTotal, sumOver_sub]
  exact sumOver_congr _ _ _ (fun k _ => exact_one w hw _ _ _)

/-! ### The steps keep the invariant -/

/-- C1: a Put or Delete. It adds the new entry's weight and subtracts the
weight of the active entry it replaces, if any. It reads nothing below the
active memtable. -/
def CStore.put (w : Option E → Int) (s : CStore K E) (k : K) (e : E) : CStore K E :=
  { s with active := upd s.active k (some e), C := s.C + w (some e) - w (s.active k) }

/-- C2: install the uninstalled frozen entry for `k`. It subtracts the
weight of the lower entry it overwrites. -/
def CStore.install (w : Option E → Int) (s : CStore K E) (k : K) : CStore K E :=
  match s.frozenU k with
  | some e =>
    { s with lower := upd s.lower k (some e), frozenU := upd s.frozenU k none,
             C := s.C - w (s.lower k) }
  | none => s

/-- C3: rotation. The counter does not change. -/
def CStore.rotate (s : CStore K E) : CStore K E :=
  { s with active := Layer.empty, frozenU := s.active }

theorem inv_put (w : Option E → Int) (keys : List K) (hnd : keys.Nodup)
    (s : CStore K E) (k : K) (hk : k ∈ keys) (e : E) (hinv : s.Inv w keys) :
    (s.put w k e).Inv w keys := by
  unfold CStore.Inv CStore.total at *
  rw [sumOver_change keys hnd k hk
    (fun x => contrib w (s.active x) (s.frozenU x) (s.lower x))
    (fun x => contrib w ((s.put w k e).active x) ((s.put w k e).frozenU x) ((s.put w k e).lower x))
    (by intro x hx; simp [CStore.put, upd, hx])]
  have hC : (s.put w k e).C = s.C + w (some e) - w (s.active k) := rfl
  rw [hC, hinv]
  simp only [CStore.put, contrib, upd_same]
  omega

theorem inv_install (w : Option E → Int) (hw : w none = 0) (keys : List K) (hnd : keys.Nodup)
    (s : CStore K E) (k : K) (hk : k ∈ keys) (hinv : s.Inv w keys) :
    (s.install w k).Inv w keys := by
  unfold CStore.install
  cases hf : s.frozenU k with
  | none => exact hinv
  | some e =>
    unfold CStore.Inv CStore.total at *
    simp only
    rw [sumOver_change keys hnd k hk
      (fun x => contrib w (s.active x) (s.frozenU x) (s.lower x))
      (fun x => contrib w (s.active x) (upd s.frozenU k none x) (upd s.lower k (some e) x))
      (by intro x hx; simp [upd, hx])]
    rw [hinv]
    simp only [contrib, upd_same, hf, hw]
    omega

omit [DecidableEq K] in
/-- Rotation needs the frozen memtable to be gone (rule D5). -/
theorem inv_rotate (w : Option E → Int) (hw : w none = 0) (keys : List K)
    (s : CStore K E) (hempty : ∀ k, s.frozenU k = none) (hinv : s.Inv w keys) :
    s.rotate.Inv w keys := by
  unfold CStore.Inv CStore.total at *
  have hC : s.rotate.C = s.C := rfl
  rw [hC, hinv]
  apply sumOver_congr
  intro k _
  simp [CStore.rotate, contrib, Layer.empty, hempty k, hw]

/-- States reachable by Puts, installs and rotations. -/
inductive CReach (w : Option E → Int) (keys : List K) : CStore K E → Prop where
  | init : CReach w keys ⟨Layer.empty, Layer.empty, Layer.empty, 0⟩
  | put {s} (k : K) (e : E) : k ∈ keys → CReach w keys s → CReach w keys (s.put w k e)
  | install {s} (k : K) : k ∈ keys → CReach w keys s → CReach w keys (s.install w k)
  | rotate {s} : (∀ k, s.frozenU k = none) → CReach w keys s → CReach w keys s.rotate

/-- **In every reachable state the reader's count is exact.** -/
theorem reachable_count_exact (w : Option E → Int) (hw : w none = 0) (keys : List K)
    (hnd : keys.Nodup) {s : CStore K E} (r : CReach w keys s) :
    s.C - s.pendingTotal w keys = s.seenTotal w keys := by
  apply count_exact w hw
  induction r with
  | init =>
    unfold CStore.Inv CStore.total sumOver
    induction keys with
    | nil => rfl
    | cons x xs ih =>
      simp only [List.map_cons, List.sum_cons, contrib, Layer.empty, hw]
      have := ih (List.nodup_cons.mp hnd).2
      simp only [contrib, Layer.empty, hw] at this
      omega
  | put k e hk _ ih => exact inv_put w keys hnd _ k hk e ih
  | install k hk _ ih => exact inv_install w hw keys hnd _ k hk ih
  | rotate he _ ih => exact inv_rotate w hw keys _ he ih

end NewLocking
