import NewLocking.MVCC

/-!
# A lookup in two parts: the memtables, then the lower layer later

In `MVCC.lean` a reader's lookup (`rLook`) reads the memtables of the
version it loaded and, if none of them has a version of the key at or
below its snapshot, the lower layer, in one step. Without read stripes
(MVCC.md, step 5), nothing holds installs and drops off between the two:
a Get reads the memtables, and the lower layer some steps later, while
writers write, the rotator rotates, and the flusher installs and drops.

This file proves that the two-part lookup is still right. Once a ready
reader has found no visible version of `k` in its loaded memtables
(`MissIn`), it stays so through any steps of the others (`miss_step`),
and so the lower layer, read at any later state of the run, is the
newest version of `k` at or below the reader's snapshot
(`split_lookup_newest`): `Lookup`'s second case holds then, and
`lookup_newest` applies.
-/

namespace NewLocking.MVCC

set_option linter.unusedSectionVars false

variable {W R K Sh : Type} [DecidableEq W] [DecidableEq R] [DecidableEq K] [DecidableEq Sh]

/-- Reader `r` finds no version of `k` at or below its snapshot in any
memtable of the version it loaded. -/
def MissIn (s : St W R K Sh) (r : R) (k : K) : Prop :=
  ∀ g h, (s.r r).vlo ≤ g → g ≤ (s.r r).vact → ¬ s.Vis g k (s.r r).S h

/-- Steps of the others: reader `r`'s record is the same at the end. -/
inductive Stays (r : R) : St W R K Sh → St W R K Sh → Prop
  | refl (s : St W R K Sh) : Stays r s s
  | step (s1 s2 s3 : St W R K Sh) : Stays r s1 s2 → Step s2 s3 → s3.r r = s2.r r → Stays r s1 s3

theorem reach_stays {r : R} {s s' : St W R K Sh} (h : Reach s) (hs : Stays r s s') : Reach s' := by
  induction hs with
  | refl => exact h
  | step s2 s3 _ hst _ ih => exact Reach.step s2 s3 ih hst

/-- One step of the others keeps a ready reader's miss. -/
theorem miss_step {s s' : St W R K Sh} {r : R} {k : K} (hi : Inv s) (hst : Step s s')
    (hr : s'.r r = s.r r) (hready : (s.r r).ph = .ready) (h : MissIn s r k) : MissIn s' r k := by
  have hS : (s.r r).ph.hasS := by rw [hready]; trivial
  cases hst
  case vDrop =>
    -- a drop only hides a version
    intro g h1 a b hv
    obtain ⟨hm, hng, hle⟩ := hv
    exact h g h1 a b ⟨hm, fun hg => hng (Or.inl hg), hle⟩
  case wApply w0 k0 hw _ =>
    -- the new version is above the watermark, so above every snapshot
    intro g h1 a b hv
    obtain ⟨hm, hng, hle⟩ := hv
    rcases hm with hm | ⟨_, _, rfl⟩
    · exact h g h1 a b ⟨hm, hng, hle⟩
    · have := (hi.pend_h w0 hw).1
      have := (hi.snap_le r hS).1
      dsimp only at *
      omega
  case wAbort =>
    -- an abort takes versions away, from memtables and drops alike
    intro g h1 a b hv
    obtain ⟨⟨hm, hne⟩, hng, hle⟩ := hv
    exact h g h1 a b ⟨hm, fun hg => hng ⟨hg, hne⟩, hle⟩
  all_goals
    intro g h1 a b hv
    rw [hr] at a b hv
    exact h g h1 a b hv

/-- A miss lasts through any steps of the others. -/
theorem miss_stays {s s' : St W R K Sh} {r : R} {k : K} (hreach : Reach s)
    (hs : Stays r s s') (hready : (s.r r).ph = .ready) (h : MissIn s r k) :
    MissIn s' r k ∧ s'.r r = s.r r := by
  induction hs with
  | refl => exact ⟨h, rfl⟩
  | step s2 s3 hs12 hst hr ih =>
    obtain ⟨h2, e2⟩ := ih
    have hi2 := reach_inv (reach_stays hreach hs12)
    refine ⟨miss_step hi2 hst hr (by rw [e2]; exact hready) h2, ?_⟩
    rw [hr, e2]

/-- **The two-part lookup.** A ready reader that found no visible version
of `k` in its loaded memtables, and then reads the lower layer at any
later state of the run in which only the others moved, gets the newest
version of `k` at or below its snapshot. -/
theorem split_lookup_newest {s s' : St W R K Sh} {r : R} {k : K} (hreach : Reach s)
    (hready : (s.r r).ph = .ready) (hmiss : MissIn s r k) (hs : Stays r s s') :
    s'.Newest k (s'.r r).S (s'.lower k) := by
  obtain ⟨hm', e⟩ := miss_stays hreach hs hready hmiss
  have hi' := reach_inv (reach_stays hreach hs)
  have hready' : (s'.r r).ph = .ready := by rw [e]; exact hready
  exact lookup_newest hi' hready' (Or.inr ⟨fun g h a b => hm' g h a b, rfl⟩)

end NewLocking.MVCC
