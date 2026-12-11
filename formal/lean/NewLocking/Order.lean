/-
Rule O1 of NEW_LOCKING.md: a writer holds its key's shard lock from its
MEMWAL append through its memtable insert.

With concurrent writers the MEMWAL records and the memtable inserts happen
in two different global orders. O1 makes the two orders agree for each key.
This file proves that is enough: two logs that agree key by key replay to
the same map. So the active memtable always equals the replay of its own
MEMWAL, and recovery rebuilds what readers saw.
-/
import NewLocking.Basic

namespace NewLocking

variable {K E : Type} [DecidableEq K]

/-- The records of a log that write key `k`, in order. -/
def forKey (l : List (K × E)) (k : K) : List (K × E) := l.filter (fun p => p.1 = k)

/-- The last write to `k` depends only on the records for `k`. -/
theorem lastWrite_forKey (l : List (K × E)) (k : K) :
    lastWrite l k = lastWrite (forKey l k) k := by
  induction l with
  | nil => rfl
  | cons a rest ih =>
    obtain ⟨k', e⟩ := a
    by_cases h : k' = k
    · subst h
      have hf : forKey ((k', e) :: rest) k' = (k', e) :: forKey rest k' := by
        simp [forKey]
      rw [hf]
      simp only [lastWrite]
      rw [ih]
    · have hk : ¬ k = k' := fun h' => h h'.symm
      have hf : forKey ((k', e) :: rest) k = forKey rest k := by
        simp [forKey, h]
      rw [hf, ← ih]
      simp only [lastWrite, hk, ↓reduceIte]
      cases lastWrite rest k <;> rfl

/-- **Two logs that agree key by key replay to the same map.** -/
theorem replay_per_key (m : Layer K E) (l1 l2 : List (K × E))
    (h : ∀ k, forKey l1 k = forKey l2 k) : replay m l1 = replay m l2 := by
  funext x
  rw [replay_eq, replay_eq, lastWrite_forKey l1 x, lastWrite_forKey l2 x, h x]

/-- **O1.** `wal` is the order in which records entered the MEMWAL;
`inserts` the order in which they entered the memtable. If the two agree for
every key, the memtable is the replay of its MEMWAL. -/
theorem memtable_eq_wal_replay (wal inserts : List (K × E))
    (ho1 : ∀ k, forKey inserts k = forKey wal k) :
    replay Layer.empty inserts = replay Layer.empty wal :=
  replay_per_key Layer.empty inserts wal ho1

/-- Writes to different keys commute. -/
theorem replay_swap (m : Layer K E) (a b : List (K × E)) (k1 k2 : K) (e1 e2 : E)
    (hne : k1 ≠ k2) :
    replay m (a ++ (k1, e1) :: (k2, e2) :: b) = replay m (a ++ (k2, e2) :: (k1, e1) :: b) := by
  apply replay_per_key
  intro k
  simp only [forKey, List.filter_append, List.filter_cons]
  by_cases h1 : k1 = k
  · have h2 : ¬ k2 = k := fun h => hne (h1.trans h.symm)
    simp [h1, h2]
  · by_cases h2 : k2 = k <;> simp [h1, h2]

end NewLocking
