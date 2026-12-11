/-
Crash recovery under the durability rules W1 to W4 of NEW_LOCKING.md.

The write history is `old ++ fz ++ act`:
* `old`: generations whose memtables were flushed and dropped;
* `fz`:  the frozen generation's MEMWAL;
* `act`: the active generation's MEMWAL.

At a crash the lower layer on disk holds `old` (W3: a MEMWAL is deleted only
after a lower sync that covers it), plus any part of the frozen memtable
that happened to reach disk (D3: a flush installs only frozen entries). The
frozen MEMWAL is complete (W2). Of the active MEMWAL, a prefix survives.

Recovery replays the frozen MEMWAL, then the active one (W4). The result is
a prefix of the write history.
-/
import NewLocking.Basic

namespace NewLocking

variable {K E : Type} [DecidableEq K]

/-- Replaying a log overrides whatever the starting map held for every key
the log writes; so two starting maps that agree elsewhere give one result. -/
theorem replay_congr (l : List (K × E)) (m m' : Layer K E)
    (h : ∀ k, lastWrite l k = none → m k = m' k) : replay m l = replay m' l := by
  funext x
  rw [replay_eq, replay_eq]
  cases hl : lastWrite l x with
  | some e => rfl
  | none => exact h x hl

/-- **Recovery gives a prefix of the write history.**
`lowerCrash` is the lower layer found on disk: it may hold anything at all
for keys the frozen generation wrote, and holds `old` for every other key.
`n` is how many active MEMWAL records were durable. -/
theorem recovery_prefix (old fz act : List (K × E)) (n : Nat) (lowerCrash : Layer K E)
    (hlower : ∀ k, lastWrite fz k = none → lowerCrash k = replay Layer.empty old k) :
    replay (replay lowerCrash fz) (act.take n)
      = replay Layer.empty (old ++ fz ++ act.take n) := by
  rw [replay_append, replay_append]
  congr 1
  exact replay_congr fz _ _ hlower

omit [DecidableEq K] in
theorem take_length_add {α : Type} (a b : List α) (n : Nat) :
    (a ++ b).take (a.length + n) = a ++ b.take n := by
  induction a with
  | nil => simp
  | cons x xs ih =>
    have h : (x :: xs).length + n = (xs.length + n) + 1 := by simp; omega
    rw [h]
    simp [ih]

/-- The same, stated as a prefix of the whole history `old ++ fz ++ act`. -/
theorem recovery_is_history_prefix (old fz act : List (K × E)) (n : Nat)
    (lowerCrash : Layer K E)
    (hlower : ∀ k, lastWrite fz k = none → lowerCrash k = replay Layer.empty old k) :
    replay (replay lowerCrash fz) (act.take n)
      = replay Layer.empty ((old ++ fz ++ act).take (old.length + fz.length + n)) := by
  rw [recovery_prefix old fz act n lowerCrash hlower]
  have h : old.length + fz.length + n = (old ++ fz).length + n := by simp
  rw [h, take_length_add]

omit [DecidableEq K] in
/-- Every write whose record was durable is in the recovered prefix: the
prefix has `old.length + fz.length + n` writes, and a write is durable only
if it is in `old`, in `fz`, or among the first `n` of `act`. -/
theorem durable_within_prefix (old fz act : List (K × E)) (n i : Nat)
    (hdur : i < old.length + fz.length + n) (hn : n ≤ act.length) :
    i < ((old ++ fz ++ act).take (old.length + fz.length + n)).length := by
  simp
  omega

/-- A maintenance flush (Sync) that crashes part-way: both MEMWALs were
fsynced first, so the lower layer may hold any part of either memtable and
recovery still yields the whole history. -/
theorem recovery_after_sync_crash (old fz act : List (K × E)) (lowerCrash : Layer K E)
    (hlower : ∀ k, lastWrite (fz ++ act) k = none → lowerCrash k = replay Layer.empty old k) :
    replay (replay lowerCrash fz) act = replay Layer.empty (old ++ fz ++ act) := by
  have h := recovery_prefix old (fz ++ act) [] 0 lowerCrash hlower
  simpa [replay, replay_append, List.append_assoc] using h

end NewLocking
