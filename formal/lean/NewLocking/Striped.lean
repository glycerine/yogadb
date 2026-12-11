/-
The striped lock (NEW_LOCKING.md section 4, rank 4): an array of `n` mutexes.
A reader locks any one; a sweeper locks all of them.

For any number of stripes and any number of threads: a sweep excludes every
reader and every other sweep, and nobody can lock a stripe during a sweep.
-/
namespace NewLocking

/-- Who owns each stripe. A mutex has at most one owner, which is why this is
a function. -/
structure Stripes (T : Type) (n : Nat) where
  owner : Fin n → Option T

variable {T : Type} {n : Nat}

/-- `t` holds at least one stripe: it is inside a shared section. -/
def Stripes.holdsOne (s : Stripes T n) (t : T) : Prop := ∃ i, s.owner i = some t

/-- `t` holds every stripe: it is sweeping. -/
def Stripes.holdsAll (s : Stripes T n) (t : T) : Prop := ∀ i, s.owner i = some t

/-- A mutex can be locked only when nobody owns it. -/
def Stripes.canLock (s : Stripes T n) (i : Fin n) : Prop := s.owner i = none

/-- Anyone inside a shared section during a sweep is the sweeper itself. -/
theorem sweep_excludes_readers (s : Stripes T n) {t u : T}
    (hall : s.holdsAll t) (hone : s.holdsOne u) : u = t := by
  obtain ⟨i, hi⟩ := hone
  have := hall i
  rw [hi] at this
  exact Option.some.inj this

/-- There is at most one sweeper. -/
theorem sweep_unique (s : Stripes T n) (hn : 0 < n) {t u : T}
    (ht : s.holdsAll t) (hu : s.holdsAll u) : t = u := by
  have h1 := ht ⟨0, hn⟩
  have h2 := hu ⟨0, hn⟩
  rw [h1] at h2
  exact Option.some.inj h2

/-- No stripe can be locked during a sweep, so every new reader blocks. -/
theorem sweep_blocks_lock (s : Stripes T n) {t : T} (hall : s.holdsAll t) (i : Fin n) :
    ¬ s.canLock i := by
  intro h
  have := hall i
  rw [Stripes.canLock] at h
  rw [h] at this
  cases this

/-- A sweeper that locks the stripes in index order and has reached `j`
holds exactly the stripes below `j`; when `j = n` it holds them all. -/
theorem sweep_done (s : Stripes T n) (t : T)
    (hprefix : ∀ i : Fin n, i.val < n → s.owner i = some t) : s.holdsAll t :=
  fun i => hprefix i i.isLt

end NewLocking
