/-
A range delete over the three layers: DeleteRange and Clear inside a
WriteTx that runs over a frozen memtable (MVCC.md, section 4.3).

`Layers.lean` has one write, `put`, which reads nothing. A range delete
reads first: it gives a tombstone to every key of the range whose newest
entry is one it removes, and it finds those keys layer by layer
(`tombstoneMemRange`, `deleteRangeFlexSpace` in db.go). Which layers it
asks, and in which order, is the whole of its correctness.

For any key type and any number of keys:

* `rangeDelImpl_eq`: the three phases of the code write exactly the
  tombstones of the specification `rangeDel`;
* `view_rangeDel`, `rangeDel_removes`, `rangeDel_keeps`: after it, every
  key it was to remove reads as a tombstone, and every other key reads as
  before;
* `written_iff_doomed`, `written_once`: it writes one tombstone for each
  key it removes and none for any other, so the count it returns is the
  number of keys removed;
* `rangeDelOld_eq_of_no_frozen`: the code before 63d2b49, which asked the
  active memtable and FlexSpace only, was right when no transaction ran
  over a frozen memtable;
* `old_wrong`, `shadow_wrong`, `frozen_scan_wrong`: with a frozen memtable
  it was wrong, and so is the code with either of the other two parts of
  the fix left out.
-/
import NewLocking.Layers

namespace NewLocking

/-- What a delete removes. `elig e`: the entry `e` is live and this delete
takes it (a delete with includeLarge off leaves the large values).
A tombstone is not such an entry. -/
structure DelSpec (E : Type) where
  tomb : E
  elig : E → Bool
  tomb_not : elig tomb = false

variable {K E : Type}

/-- An entry, if there is one, that the delete takes. -/
def DelSpec.takes (d : DelSpec E) : Option E → Bool
  | some e => d.elig e
  | none => false

@[simp] theorem DelSpec.takes_none (d : DelSpec E) : d.takes none = false := rfl
@[simp] theorem DelSpec.takes_some (d : DelSpec E) (e : E) : d.takes (some e) = d.elig e := rfl

/-- `k` is in the range `R` and its newest entry is one the delete takes. -/
def Store.doomed (s : Store K E) (d : DelSpec E) (R : K → Bool) (k : K) : Bool :=
  R k && d.takes (s.view k)

/-- **The specification.** A tombstone in the active memtable for every
doomed key, and nothing else. -/
def Store.rangeDel (s : Store K E) (d : DelSpec E) (R : K → Bool) : Store K E :=
  { s with active := fun k => if s.doomed d R k then some d.tomb else s.active k }

/-! ### The code: three phases -/

/-- Phase 1, the active memtable: its keys in the range that the delete
takes. -/
def Store.w1a (s : Store K E) (d : DelSpec E) (R : K → Bool) (k : K) : Bool :=
  R k && d.takes (s.active k)

/-- Phase 1, the frozen memtable: its keys in the range that the delete
takes and that the active memtable does not hold. (After the first scan the
active memtable holds the keys it held before: a tombstone is an entry.) -/
def Store.w1b (s : Store K E) (d : DelSpec E) (R : K → Bool) (k : K) : Bool :=
  R k && d.takes (s.frozen k) && (s.active k).isNone

/-- Phase 2, the lower layer: its keys in the range that the delete takes
and that neither memtable holds. -/
def Store.w2 (s : Store K E) (d : DelSpec E) (R : K → Bool) (k : K) : Bool :=
  R k && d.takes (s.lower k) && (s.active k).isNone && (s.frozen k).isNone

/-- The code's range delete: a tombstone for each key that a phase finds. -/
def Store.rangeDelImpl (s : Store K E) (d : DelSpec E) (R : K → Bool) : Store K E :=
  { s with active := fun k =>
      if s.w1a d R k || s.w1b d R k || s.w2 d R k then some d.tomb else s.active k }

/-- **Each key the code writes is doomed, and each doomed key is written.** -/
theorem written_iff_doomed (s : Store K E) (d : DelSpec E) (R : K → Bool) (k : K) :
    (s.w1a d R k || s.w1b d R k || s.w2 d R k) = s.doomed d R k := by
  simp only [Store.w1a, Store.w1b, Store.w2, Store.doomed, Store.view, Store.below]
  cases R k <;> cases ha : s.active k <;> cases hf : s.frozen k <;> simp

/-- **No key is written twice:** the three phases find disjoint sets of
keys. With `written_iff_doomed`, the count of tombstones written, which is
what DeleteRange returns, is the number of keys removed. -/
theorem written_once (s : Store K E) (d : DelSpec E) (R : K → Bool) (k : K) :
    (s.w1a d R k && s.w1b d R k) = false ∧ (s.w1a d R k && s.w2 d R k) = false ∧
      (s.w1b d R k && s.w2 d R k) = false := by
  simp only [Store.w1a, Store.w1b, Store.w2]
  cases R k <;> cases ha : s.active k <;> cases hf : s.frozen k <;> simp

/-- **The code does what the specification says.** -/
theorem rangeDelImpl_eq (s : Store K E) (d : DelSpec E) (R : K → Bool) :
    s.rangeDelImpl d R = s.rangeDel d R := by
  simp only [Store.rangeDelImpl, Store.rangeDel, written_iff_doomed]

/-! ### What a reader sees afterwards -/

/-- A doomed key reads as a tombstone; every other key reads as before. -/
theorem view_rangeDel (s : Store K E) (d : DelSpec E) (R : K → Bool) (k : K) :
    (s.rangeDel d R).view k = if s.doomed d R k then some d.tomb else s.view k := by
  simp only [Store.rangeDel, Store.view, Store.below]
  cases s.doomed d R k <;> simp

/-- **Nothing the delete takes is left in the range**, in whichever layer
its newest entry was. -/
theorem rangeDel_removes (s : Store K E) (d : DelSpec E) (R : K → Bool) (k : K)
    (hR : R k = true) : d.takes ((s.rangeDel d R).view k) = false := by
  rw [view_rangeDel]
  cases hd : s.doomed d R k
  · simp only [Store.doomed, hR, Bool.true_and] at hd
    simpa using hd
  · simp [d.tomb_not]

/-- **Every other key is as it was**: one outside the range, and one whose
newest entry the delete does not take (a large value, with includeLarge
off; a key already deleted). -/
theorem rangeDel_keeps (s : Store K E) (d : DelSpec E) (R : K → Bool) (k : K)
    (h : s.doomed d R k = false) : (s.rangeDel d R).view k = s.view k := by
  rw [view_rangeDel, h]; rfl

/-- The same of the code. -/
theorem rangeDelImpl_removes (s : Store K E) (d : DelSpec E) (R : K → Bool) (k : K)
    (hR : R k = true) : d.takes ((s.rangeDelImpl d R).view k) = false := by
  rw [rangeDelImpl_eq]; exact rangeDel_removes s d R k hR

/-! ### The code before 63d2b49

It looked for the keys in the active memtable and in the lower layer, and
asked the active memtable alone whether a key of the lower layer was
shadowed. -/

/-- Phase 2 as it was: the lower layer's keys that the active memtable does
not hold. -/
def Store.w2old (s : Store K E) (d : DelSpec E) (R : K → Bool) (k : K) : Bool :=
  R k && d.takes (s.lower k) && (s.active k).isNone

def Store.rangeDelOld (s : Store K E) (d : DelSpec E) (R : K → Bool) : Store K E :=
  { s with active := fun k =>
      if s.w1a d R k || s.w2old d R k then some d.tomb else s.active k }

theorem old_written_iff_doomed (s : Store K E) (d : DelSpec E) (R : K → Bool)
    (h : ∀ k, s.frozen k = none) (k : K) :
    (s.w1a d R k || s.w2old d R k) = s.doomed d R k := by
  simp only [Store.w1a, Store.w2old, Store.doomed, Store.view, Store.below, h k]
  cases R k <;> cases ha : s.active k <;> simp

/-- **It was right with no frozen memtable**, which is all a WriteTx had
below it until one could begin with a View open. -/
theorem rangeDelOld_eq_of_no_frozen (s : Store K E) (d : DelSpec E) (R : K → Bool)
    (h : ∀ k, s.frozen k = none) : s.rangeDelOld d R = s.rangeDel d R := by
  simp only [Store.rangeDelOld, Store.rangeDel, old_written_iff_doomed s d R h]

/-! ### Counterexamples: each part of the fix is needed

One key. An entry is a tombstone, an inline value or a large one; the
delete is one with includeLarge off, which takes inline values only. -/

/-- A tombstone, an inline value, a large value. -/
inductive Ent where
  | tomb | small | large
  deriving DecidableEq

/-- DeleteRange with includeLarge off. -/
def delSmall : DelSpec Ent := ⟨.tomb, fun e => e == .small, rfl⟩

/-- A store of one key. -/
def one (a f l : Option Ent) : Store Unit Ent := ⟨fun _ => a, fun _ => f, fun _ => l⟩

def everyKey : Unit → Bool := fun _ => true

/-- **The bug of TestYogaDBAPI.** The key's only entry is in the frozen
memtable, an inline value. The old code writes no tombstone, and the key is
still there; the specification removes it. -/
theorem old_wrong :
    ((one none (some .small) none).rangeDelOld delSmall everyKey).view () = some .small ∧
    ((one none (some .small) none).rangeDel delSmall everyKey).view () = some .tomb := by
  decide

/-- Phase 2 asking the active memtable alone, with the frozen scan in
place: the key's newest entry is a large value in the frozen memtable, over
an inline one in the lower layer. The delete must leave it, and removes
it. -/
def Store.rangeDelShadow (s : Store K E) (d : DelSpec E) (R : K → Bool) : Store K E :=
  { s with active := fun k =>
      if s.w1a d R k || s.w1b d R k || s.w2old d R k then some d.tomb else s.active k }

theorem shadow_wrong :
    ((one none (some .large) (some .small)).rangeDelShadow delSmall everyKey).view () = some .tomb ∧
    ((one none (some .large) (some .small)).rangeDel delSmall everyKey).view () = some .large := by
  decide

/-- The frozen scan not leaving out the keys the active memtable holds: the
transaction has put a large value over an inline one in the frozen
memtable. The delete must leave it, and removes it. -/
def Store.rangeDelFrozenAll (s : Store K E) (d : DelSpec E) (R : K → Bool) : Store K E :=
  { s with active := fun k =>
      if s.w1a d R k || (R k && d.takes (s.frozen k)) || s.w2 d R k then some d.tomb
      else s.active k }

theorem frozen_scan_wrong :
    ((one (some .large) (some .small) none).rangeDelFrozenAll delSmall everyKey).view () = some .tomb ∧
    ((one (some .large) (some .small) none).rangeDel delSmall everyKey).view () = some .large := by
  decide

/-- ...and a count that is wrong where the result is not: a tombstone in the
frozen memtable over a live entry below. Phase 2 asking the active memtable
alone writes a tombstone for a key that is already deleted. -/
theorem shadow_overcounts :
    (one none (some .tomb) (some .small)).w2old delSmall everyKey () = true ∧
    (one none (some .tomb) (some .small)).doomed delSmall everyKey () = false := by
  decide

end NewLocking


section Axioms
open NewLocking
#print axioms rangeDelImpl_eq
#print axioms written_iff_doomed
#print axioms written_once
#print axioms rangeDel_removes
#print axioms rangeDelOld_eq_of_no_frozen
#print axioms old_wrong
#print axioms shadow_wrong
#print axioms frozen_scan_wrong
end Axioms
