/-
Liveness of the grace-period wait (`WaitersReturn` of
`formal/tla/GraceWake.tla`, config `GraceWake_free.cfg`), for the model of
`GraceWake.lean`: any number of readers, Views, stripes, rounds and runs of
advanceGrace.

The argument:

1. A second inductive invariant, `LInv`. Most of it bounds things: the
   epoch, the runs, the rounds. Its heart is `nlw`, no lost wakeup: a
   waiter whose generation is open after a try that failed has a wake on
   its way: a reader about to wake (`pendR`); or, if a counter was what it
   failed on, that counter still holds readers whose last to leave will
   wake (`cntPend`); or, if graceBusy was, `missed` is set and its holder
   has still to swap it; and for S, if a View is in that counter, its
   timer is armed.
2. Every step but a waiter's raises a bounded potential, so a behavior has
   a tail in which only the waiters move.
3. In that tail, weak fairness and `LInv` leave the waiters nowhere to
   stop but done (or, for S, gave up).

Core Lean only, no Mathlib, no `sorry`.
-/
import NewLocking.GraceWake

namespace NewLocking.GraceWake

set_option linter.unusedSectionVars false

variable {P : Params}

/-! ## The liveness invariant -/

/-- A waiter that has begun and not returned. -/
def WPc.active : WPc → Bool
  | .start | .done | .gaveup => false
  | _ => true

def act (s : St P) (w : Who) : Nat := if (s.wpc w).active then 1 else 0

/-- A reader is about to wake whoever waits. -/
def pendR (s : St P) : Prop :=
  ∃ r, s.rpc r = .retrywake ∨ (s.rpc r = .lwake ∧ s.epoch ≠ s.rep r)

/-- The counter `w`'s scan failed on, in the grace period under way, still
holds a reader, and no other scan of it has passed that counter. -/
def cntPend (s : St P) (w : Who) : Prop :=
  ∃ h : s.wscan w < P.ns, s.graceOn = true ∧ s.wpar w = (s.epoch + 1) % 2 ∧
    s.doneE ≤ s.e0 ∧ 0 < s.rc ⟨s.wscan w, h⟩ (s.wpar w) ∧
    ∀ x, x ≠ w → s.wpc x = .scan → s.wscan x ≤ s.wscan w

/-- Someone holds graceBusy or has still to swap `missed`. -/
def swapPend (s : St P) : Prop :=
  (∃ x, (s.wpc x).holds = true ∨ s.wpc x = .swapdone ∨ s.wpc x = .swapfail) ∨ s.apc ≠ .idle

/-- After its scan failed on a counter. -/
def failC (s : St P) (w : Who) : Prop :=
  s.wpc w = .releasefail ∨ s.wpc w = .swapfail ∨
    ((s.wpc w = .check ∨ s.wpc w = .block) ∧ s.wres w = .scan)

/-- A View, registered, counted in the counter `w`'s scan failed on. -/
def viewThere (s : St P) (w : Who) : Prop :=
  ∃ r, P.isView r = true ∧ s.rpc r = .inn ∧ (s.rst r).val = s.wscan w ∧
    s.rep r % 2 = s.wpar w

/-- No lost wakeup, for waiter `w`. -/
structure NLW (s : St P) (w : Who) : Prop where
  cnt : s.wk w = .opened → failC s w → pendR s ∨ cntPend s w
  again : s.wk w = .opened → s.wpc w = .busyagain → s.missed = true
  busy : s.wk w = .opened → s.wpc w = .block → s.wres w = .busy →
    s.missed = true ∧ swapPend s
  timer : s.wk w = .opened → w = .S → s.wpc w = .block → s.wres w = .scan → ¬ pendR s →
    cntPend s w → viewThere s w → s.tout = .armed

structure LInv (s : St P) : Prop where
  waiters_eq : s.waiters = act s .F + act s .S
  ep_bound : s.epoch + (if s.apc = .held then 1 else 0) ≤
    s.aruns + (if s.frozen then s.e0 + 1 else 0)
  aruns_le : s.aruns ≤ P.maxAdv
  e0_aruns : s.frozen = true → s.e0 ≤ s.aruns
  rounds_le : ∀ r, s.rounds r ≤ P.maxRounds
  rounds_pos : ∀ r, s.rpc r ≠ .idle → 1 ≤ s.rounds r
  retry_rep : ∀ r, (s.rpc r = .retrydec ∨ s.rpc r = .retrywake ∨ s.rpc r = .retryv) →
    s.rep r ≠ s.epoch
  scan_done : ∀ w, s.wpc w = .scan → s.doneE ≤ s.e0 ∧ s.wscan w ≤ P.ns ∧ s.wres w = .scan
  fail_res : ∀ w, ((s.wpc w).holds = true ∨ s.wpc w = .swapdone ∨ s.wpc w = .swapfail) →
    s.wres w = .scan
  busy_res : ∀ w, (s.wpc w = .missed ∨ s.wpc w = .busyagain) → s.wres w = .busy
  nlw : ∀ w, NLW s w
  wk_some : ∀ w, s.wpc w ≠ .start → s.wpc w ≠ .prep → s.wk w ≠ .none

/-! ## The bookkeeping fields -/

theorem act_set_same (s : St P) (w : Who) (p : WPc) (h : p.active = (s.wpc w).active) (x : Who) :
    (if (set s.wpc w p x).active then 1 else 0) = act s x := by
  unfold act; by_cases hx : x = w
  · subst hx; simp [h]
  · simp [set_ne _ _ hx]

theorem waiters_sum (s : St P) (w : Who) (p : WPc) :
    (if (set s.wpc w p .F).active = true then 1 else 0) +
      (if (set s.wpc w p .S).active = true then 1 else 0) + act s w =
    act s .F + act s .S + (if p.active = true then 1 else 0) := by
  unfold act; cases w <;> simp only [set] <;> simp <;> omega

theorem step_waiters {l : Lbl P} {s s' : St P} (h : LInv s) (hs : Step l s s') :
    s'.waiters = act s' .F + act s' .S := by
  have hw := h.waiters_eq
  cases hs with
  | wStart _ w hi _ =>
    dsimp only [act]; have := waiters_sum s w .prep
    have ha : act s w = 0 := by simp [act, hi, WPc.active]
    have hp : (if WPc.active .prep = true then 1 else 0) = 1 := rfl
    omega
  | wCheckGiveUp _ w hi _ _ =>
    dsimp only [act]; have := waiters_sum s w .gaveup
    have ha : act s w = 1 := by simp [act, hi, WPc.active]
    have hp : (if WPc.active .gaveup = true then 1 else 0) = 0 := rfl
    omega
  | wFinish _ w hi =>
    dsimp only [act]; have := waiters_sum s w .done
    have ha : act s w = 1 := by simp [act, hi, WPc.active]
    have hp : (if WPc.active .done = true then 1 else 0) = 0 := rfl
    omega
  | wPrep _ w hi | wTryDone _ w hi _ | wTryBusy _ w hi _ _ | wTryTake _ w hi _ _
  | wScanEnd _ w hi _ | wScanFail _ w _ hi _ | wFlip _ w hi
  | wCheckWait _ w hi _ | wMissed _ w hi | wBusyAgain _ w hi | wBlock _ w hi _ =>
    show s.waiters = (if (set s.wpc w _ Who.F).active then 1 else 0) +
      (if (set s.wpc w _ Who.S).active then 1 else 0)
    rw [act_set_same s w _ (by rw [hi]; first | rfl | (split <;> rfl)),
      act_set_same s w _ (by rw [hi]; first | rfl | (split <;> rfl))]; exact hw
  | wRelease _ w hi | wSwap _ w hi =>
    show s.waiters = (if (set s.wpc w _ Who.F).active then 1 else 0) +
      (if (set s.wpc w _ Who.S).active then 1 else 0)
    rw [act_set_same s w _ (by rcases hi with hi | hi <;> simp [hi, WPc.active]),
      act_set_same s w _ (by rcases hi with hi | hi <;> simp [hi, WPc.active])]; exact hw
  | _ => exact hw

theorem step_ep {l : Lbl P} {s s' : St P} (hi : Inv s) (h : LInv s) (hs : Step l s s') :
    s'.epoch + (if s'.apc = .held then 1 else 0) ≤
      s'.aruns + (if s'.frozen then s'.e0 + 1 else 0) := by
  have he := h.ep_bound
  cases hs with
  | aStart _ ha _ _ => simp [ha] at he ⊢; omega
  | aWorkWait _ ha _ _ | aWorkStop _ ha _ => simp [ha] at he ⊢; omega
  | aWorkFlip _ ha _ => simp [ha] at he ⊢; omega
  | freeze _ hf => cases ha : s.apc <;> simp [ha, hf] at he ⊢ <;> omega
  | aRelease _ ha | aSwap _ ha => simp [ha] at he ⊢; omega
  | wTryTake _ w hw hd hb =>
    have hfz := hi.started w (by rw [hw]; simp)
    have ha : s.apc ≠ .held := by intro e; have := hi.busy_a.2 (Or.inl e); rw [hb] at this; cases this
    simp [ha, hfz] at he ⊢
    cases hg : s.graceOn
    · have := hi.grace_off hg; simp; omega
    · simp; omega
  | wFlip _ w hw =>
    have hfz := hi.started w (by rw [hw]; simp)
    have hb := (hi.busy_w w).2 (by rw [hw]; rfl)
    have ha : s.apc ≠ .held := by intro e; have := hi.busy_a.2 (Or.inl e); rw [hb] at this; cases this
    have := (hi.flip_off w hw).2
    simp [ha, hfz] at he ⊢; omega
  | _ => exact he

theorem step_aruns {l : Lbl P} {s s' : St P} (h : LInv s) (hs : Step l s s') :
    s'.aruns ≤ P.maxAdv := by
  cases hs with
  | aStart _ _ _ hl => show s.aruns + 1 ≤ _; omega
  | _ => exact h.aruns_le

theorem step_e0 {l : Lbl P} {s s' : St P} (h : LInv s) (hs : Step l s s') :
    s'.frozen = true → s'.e0 ≤ s'.aruns := by
  cases hs with
  | aStart _ _ _ _ => intro hf; have := h.e0_aruns hf; show s.e0 ≤ s.aruns + 1; omega
  | freeze _ hf =>
    intro _; have := h.ep_bound; simp [hf] at this; show s.epoch ≤ s.aruns; omega
  | _ => exact h.e0_aruns

theorem step_rounds {l : Lbl P} {s s' : St P} (h : LInv s) (hs : Step l s s') :
    (∀ r, s'.rounds r ≤ P.maxRounds) ∧ (∀ r, s'.rpc r ≠ .idle → 1 ≤ s'.rounds r) := by
  have h1 := h.rounds_le; have h2 := h.rounds_pos
  cases hs with
  | rStart _ r _ hi hl =>
    constructor
    · intro x; by_cases hx : x = r
      · subst hx; simp; omega
      · simp [set_ne _ _ hx]; exact h1 x
    · intro x; by_cases hx : x = r
      · subst hx; simp
      · simp [set_ne _ _ hx]; exact h2 x
  | rRetryV _ r hi =>
    constructor
    · intro x; by_cases hx : x = r
      · subst hx; simp; have := h1 x; omega
      · simp [set_ne _ _ hx]; exact h1 x
    · intro x; by_cases hx : x = r
      · subst hx; simp
      · simp [set_ne _ _ hx]; exact h2 x
  | rVInc _ r hi | rInc _ r hi | rRecheck _ r hi | rRetryDec _ r hi | rRetryWake _ r hi
  | rLwake _ r hi | rLeaveV _ r hi _ _ | rLeave _ r hi =>
    refine ⟨h1, ?_⟩
    intro x; by_cases hx : x = r
    · subst hx; intro _; apply h2 x
      first
        | (rw [hi]; simp)
        | (rcases hi with ⟨hi, _⟩ | hi <;> rw [hi] <;> simp)
    · simp [set_ne _ _ hx]; exact h2 x
  | _ => exact ⟨h1, h2⟩

theorem step_retry {l : Lbl P} {s s' : St P} (hi : Inv s) (h : LInv s) (hs : Step l s s') :
    ∀ r, (s'.rpc r = .retrydec ∨ s'.rpc r = .retrywake ∨ s'.rpc r = .retryv) →
      s'.rep r ≠ s'.epoch := by
  have h1 := h.retry_rep
  have lt : ∀ r, (s.rpc r = .retrydec ∨ s.rpc r = .retrywake ∨ s.rpc r = .retryv) →
      s.rep r < s.epoch + 1 ∧ s.rep r ≠ s.epoch + 1 := by
    intro r hr; have := hi.rep_le r; omega
  cases hs with
  | rStart _ r _ hi' _ =>
    intro x hx; by_cases hxr : x = r
    · subst hxr; simp at hx; split at hx <;> simp_all
    · simp [set_ne _ _ hxr] at hx ⊢; exact h1 x hx
  | rRecheck _ r hi' | rRetryDec _ r hi' | rRetryWake _ r hi' | rRetryV _ r hi' | rLwake _ r hi'
  | rVInc _ r hi' | rInc _ r hi' | rLeaveV _ r hi' _ _ =>
    intro x hx; by_cases hxr : x = r
    · subst hxr; simp at hx ⊢
      first
        | (split at hx <;> simp_all <;> omega)
        | (simp_all <;> omega)
        | simp_all
        | skip
    · simp [set_ne _ _ hxr] at hx ⊢; exact h1 x hx
  | rLeave _ r hi' =>
    intro x hx; by_cases hxr : x = r
    · subst hxr; simp at hx; split at hx <;> simp_all
    · simp [set_ne _ _ hxr] at hx ⊢; exact h1 x hx
  | aWorkFlip _ _ _ => intro x hx; exact (lt x hx).2
  | wTryTake _ _ _ _ _ =>
    intro x hx; show s.rep x ≠ (if s.graceOn then s.epoch else s.epoch + 1)
    split
    · exact h1 x hx
    · exact (lt x hx).2
  | wFlip _ _ _ => intro x hx; exact (lt x hx).2
  | _ => exact h1

/-! ## Frames: who changes what -/

theorem frame_w {l : Lbl P} {s s' : St P} (hs : Step l s s') (x : Who) (hl : l ≠ .ws x) :
    s'.wpc x = s.wpc x ∧ s'.wscan x = s.wscan x ∧ s'.wpar x = s.wpar x ∧
      s'.wres x = s.wres x := by
  cases hs <;> first
    | exact ⟨rfl, rfl, rfl, rfl⟩
    | (rename_i w _ _ _ _; have hne : x ≠ w := fun e => hl (by rw [e])
       simp [set_ne _ _ hne])
    | (rename_i w _ _ _; have hne : x ≠ w := fun e => hl (by rw [e])
       simp [set_ne _ _ hne])
    | (rename_i w _ _; have hne : x ≠ w := fun e => hl (by rw [e])
       simp [set_ne _ _ hne])
    | (rename_i w _; have hne : x ≠ w := fun e => hl (by rw [e])
       simp [set_ne _ _ hne])


theorem frame_ne {l : Lbl P} {s s' : St P} (hs : Step l s s') {x w : Who} (hl : l = .ws w)
    (hx : x ≠ w) : s'.wpc x = s.wpc x ∧ s'.wscan x = s.wscan x ∧ s'.wpar x = s.wpar x ∧
      s'.wres x = s.wres x :=
  frame_w hs x (by rw [hl]; intro e; cases e; exact hx rfl)

theorem holds_busy {s : St P} (hi : Inv s) {x : Who} (h : (s.wpc x).holds = true) :
    s.busy = some (.w x) := (hi.busy_w x).2 h

theorem one_holder {s : St P} (hi : Inv s) {x y : Who} (hx : (s.wpc x).holds = true)
    (hy : (s.wpc y).holds = true) : x = y := by
  have := holds_busy hi hx; rw [holds_busy hi hy] at this; cases this; rfl

theorem a_not_holds {s : St P} (hi : Inv s) (ha : s.apc = .held ∨ s.apc = .release) (x : Who) :
    (s.wpc x).holds = false := by
  cases h : (s.wpc x).holds
  · rfl
  · have := holds_busy hi h; rw [hi.busy_a.2 ha] at this; cases this

/-- Where `doneE` and `e0` change. -/
theorem step_dE {l : Lbl P} {s s' : St P} (hs : Step l s s') :
    (s'.e0 = s.e0 ∨ l = .freeze ∧ s.frozen = false) ∧
    (s'.doneE = s.doneE ∨ s.apc = .held ∨ ∃ w, l = .ws w ∧ s.wpc w = .scan) := by
  cases hs <;> first
    | exact ⟨Or.inl rfl, Or.inl rfl⟩
    | (constructor <;> simp_all)
    | (refine ⟨Or.inl rfl, Or.inr (Or.inr ⟨_, rfl, ?_⟩)⟩; assumption)

theorem step_res {l : Lbl P} {s s' : St P} (hi : Inv s) (h : LInv s) (hs : Step l s s') :
    (∀ w, s'.wpc w = .scan → s'.doneE ≤ s'.e0 ∧ s'.wscan w ≤ P.ns ∧ s'.wres w = .scan) ∧
    (∀ w, ((s'.wpc w).holds = true ∨ s'.wpc w = .swapdone ∨ s'.wpc w = .swapfail) →
      s'.wres w = .scan) ∧
    (∀ w, (s'.wpc w = .missed ∨ s'.wpc w = .busyagain) → s'.wres w = .busy) := by
  have h1 := h.scan_done; have h2 := h.fail_res; have h3 := h.busy_res
  obtain ⟨de0, ddE⟩ := step_dE hs
  -- the scan of an unmoved waiter `x`
  have scanx : ∀ x, l ≠ .ws x → s'.wpc x = .scan →
      s'.doneE ≤ s'.e0 ∧ s'.wscan x ≤ P.ns ∧ s'.wres x = .scan := by
    intro x hl hx
    obtain ⟨fp, fs, -, fr⟩ := frame_w hs x hl
    rw [fp] at hx; rw [fs, fr]
    obtain ⟨a, b, c⟩ := h1 x hx
    refine ⟨?_, b, c⟩
    have hxh : (s.wpc x).holds = true := by rw [hx]; rfl
    rcases de0 with e | ⟨-, hf⟩
    · rw [e]
      rcases ddE with d | ha | ⟨w, rfl, hw⟩
      · rw [d]; exact a
      · have := a_not_holds hi (Or.inl ha) x; rw [hxh] at this; cases this
      · exact absurd (one_holder hi hxh (by rw [hw]; rfl) ▸ rfl) hl
    · have := hi.started x (by rw [hx]; intro e; cases e); rw [hf] at this; cases this
  by_cases hl : ∃ w, l = .ws w
  · obtain ⟨w, rfl⟩ := hl
    have oth : ∀ x, x ≠ w → s'.wpc x = s.wpc x ∧ s'.wres x = s.wres x := fun x hx =>
      let f := frame_ne hs rfl hx; ⟨f.1, f.2.2.2⟩
    refine ⟨?_, ?_, ?_⟩
    · intro x hx; by_cases hxw : x = w
      · subst hxw
        cases hs with
        | wTryTake _ _ _ hd _ => simp [hd]
        | wScanNext _ _ hlt hw _ =>
          obtain ⟨a, -, c⟩ := h1 x hw; simp at a c ⊢; exact ⟨a, hlt, c⟩
        | wFlip _ _ hw =>
          have ⟨hg, he⟩ := hi.flip_off x hw
          have := hi.grace_off hg
          simp; refine ⟨by omega, h2 x (Or.inl (by rw [hw]; rfl))⟩
        | wScanEnd _ _ _ _ => simp at hx; split at hx <;> cases hx
        | wRelease _ _ hw => simp at hx; split at hx <;> cases hx
        | wSwap _ _ hw => simp at hx; split at hx <;> cases hx
        | wCheckWait _ _ _ _ => simp at hx; split at hx <;> cases hx
        | wBusyAgain _ _ _ => simp at hx; split at hx <;> cases hx
        | _ => simp at hx
      · exact scanx x (by intro e; cases e; exact hxw rfl) hx
    · intro x hx; by_cases hxw : x = w
      · subst hxw
        cases hs with
        | wTryTake _ _ _ _ _ => simp
        | wScanNext _ _ _ hw _ => exact h2 x (Or.inl (by rw [hw]; rfl))
        | wScanFail _ _ _ hw _ => exact h2 x (Or.inl (by rw [hw]; rfl))
        | wScanEnd _ _ hw _ => exact h2 x (Or.inl (by rw [hw]; rfl))
        | wFlip _ _ hw => simp; exact h2 x (Or.inl (by rw [hw]; rfl))
        | wRelease _ _ hw =>
          exact h2 x (Or.inl (by rcases hw with hw | hw <;> rw [hw] <;> rfl))
        | wSwap _ _ hw => simp at hx; split at hx <;> simp [WPc.holds] at hx
        | wCheckWait _ _ _ _ => simp at hx; split at hx <;> simp [WPc.holds] at hx
        | wBusyAgain _ _ _ => simp at hx; split at hx <;> simp [WPc.holds] at hx
        | _ => simp [WPc.holds] at hx
      · rw [(oth x hxw).1] at hx; rw [(oth x hxw).2]; exact h2 x hx
    · intro x hx; by_cases hxw : x = w
      · subst hxw
        cases hs with
        | wTryBusy _ _ _ _ _ => simp at hx
        | wCheckWait _ _ hw _ =>
          simp at hx ⊢; split at hx <;> simp_all
        | wMissed _ _ hw => exact h3 x (Or.inl hw)
        | wBusyAgain _ _ _ => simp at hx; split at hx <;> simp at hx
        | wScanEnd _ _ _ _ => simp at hx; split at hx <;> simp at hx
        | wRelease _ _ hw => simp at hx; split at hx <;> simp at hx
        | wSwap _ _ hw => simp at hx; split at hx <;> simp at hx
        | _ => first | exact h3 x hx | simp at hx
      · rw [(oth x hxw).1] at hx; rw [(oth x hxw).2]; exact h3 x hx
  · have hl' : ∀ x, l ≠ .ws x := fun x e => hl ⟨x, e⟩
    refine ⟨fun x hx => scanx x (hl' x) hx, ?_, ?_⟩
    · intro x hx; obtain ⟨fp, -, -, fr⟩ := frame_w hs x (hl' x)
      rw [fp] at hx; rw [fr]; exact h2 x hx
    · intro x hx; obtain ⟨fp, -, -, fr⟩ := frame_w hs x (hl' x)
      rw [fp] at hx; rw [fr]; exact h3 x hx


/-! ## Wakes -/

theorem wake_closed {s : St P} (h : 0 < s.waiters) (x : Who) : wake s x ≠ .opened := by
  simp only [wake, h, if_true]; split <;> simp_all

theorem act_pos {s : St P} (h : LInv s) {x : Who} (hx : (s.wpc x).active = true) :
    0 < s.waiters := by
  have := h.waiters_eq
  have : act s x = 1 := by simp [act, hx]
  cases x <;> simp_all <;> omega

/-- The only step that opens a generation is the waiter's own `wPrep`. -/
theorem opened_new {l : Lbl P} {s s' : St P} (hs : Step l s s') {x : Who}
    (h' : s'.wk x = .opened) : s.wk x = .opened ∨ s'.wpc x = .try_ := by
  cases hs with
  | wPrep _ w _ =>
    by_cases hxw : x = w
    · subst hxw; simp
    · left; simpa [set_ne _ _ hxw] using h'
  | rRetryWake _ _ _ | sTimeout _ _ _ =>
    left; revert h'; simp only [wake]; split <;> simp_all <;> split <;> simp_all
  | rLwake _ _ _ =>
    left; revert h'; simp only [wakeIf, wake]
    split <;> (try split) <;> simp_all <;> split <;> simp_all
  | aSwap _ _ | wSwap _ _ _ =>
    left; revert h'; simp only [swapMissed, wake]
    split <;> (try split) <;> simp_all <;> split <;> simp_all
  | _ => left; exact h'

/-- A generation that stays open: the step was no wake. -/
theorem stays_open {l : Lbl P} {s s' : St P} (h : LInv s) (hs : Step l s s') {x : Who}
    (hx : (s.wpc x).active = true) (h' : s'.wk x = .opened) :
    s'.wk = s.wk ∨ (∃ w, l = .ws w ∧ s'.wk = set s.wk w .opened) := by
  have hp := act_pos h hx
  cases hs with
  | wPrep _ w _ => right; exact ⟨w, rfl, rfl⟩
  | rRetryWake _ _ _ | sTimeout _ _ _ =>
    exact absurd h' (wake_closed hp x)
  | rLwake _ r _ =>
    left; show wakeIf _ s = s.wk
    simp only [wakeIf] at h' ⊢; split at h'
    · exact absurd h' (wake_closed hp x)
    · simp_all
  | aSwap _ _ | wSwap _ _ _ =>
    left; show (swapMissed s).2 = s.wk
    simp only [swapMissed] at h' ⊢; split at h'
    · exact absurd h' (wake_closed hp x)
    · simp_all
  | _ => left; rfl


theorem frame_r {l : Lbl P} {s s' : St P} (hs : Step l s s') (r : Fin P.nr)
    (h1 : l ≠ .rs r) (h2 : l ≠ .rstart r) :
    s'.rpc r = s.rpc r ∧ s'.rep r = s.rep r ∧ s'.rst r = s.rst r := by
  cases hs with
  | rStart _ x _ _ _ =>
    have hne : r ≠ x := fun e => h2 (by rw [e])
    simp [set_ne _ _ hne]
  | _ => first
    | exact ⟨rfl, rfl, rfl⟩
    | (rename_i x _ _; have hne : r ≠ x := fun e => h1 (by rw [e])
       simp [set_ne _ _ hne])
    | (rename_i x _; have hne : r ≠ x := fun e => h1 (by rw [e])
       simp [set_ne _ _ hne])
    | (rename_i x _ _ _; have hne : r ≠ x := fun e => h1 (by rw [e])
       simp [set_ne _ _ hne])

theorem step_epoch {l : Lbl P} {s s' : St P} (hs : Step l s s') : s.epoch ≤ s'.epoch := by
  cases hs <;> (try exact Nat.le_refl _) <;> simp <;> (try split) <;> omega

theorem pendR_step {l : Lbl P} {s s' : St P} (hi : Inv s) (hp : 0 < s.waiters)
    (h : pendR s) (hs : Step l s s') :
    pendR s' ∨ ∀ x, s'.wk x ≠ .opened := by
  obtain ⟨r, hr⟩ := h
  have hidle : s.rpc r ≠ .idle := by rcases hr with hr | ⟨hr, _⟩ <;> rw [hr] <;> simp
  by_cases h1 : l = .rs r
  · subst h1
    cases hs with
    | rRetryWake _ _ _ => right; exact wake_closed hp
    | rLwake _ _ hw =>
      right; intro x; show wakeIf _ s x ≠ _
      rcases hr with hr | ⟨_, he⟩
      · rw [hw] at hr; cases hr
      · simp only [wakeIf, decide_eq_true he, ite_true]; exact wake_closed hp x
    | rVInc _ _ hw | rInc _ _ hw | rRecheck _ _ hw | rRetryDec _ _ hw | rRetryV _ _ hw
    | rLeaveV _ _ hw _ _ =>
      rcases hr with hr | ⟨hr, _⟩ <;> rw [hw] at hr <;> cases hr
    | rLeave _ _ hw =>
      rcases hr with hr | ⟨hr, _⟩ <;> rcases hw with ⟨hw, _⟩ | hw <;> rw [hw] at hr <;> cases hr
  · have h2 : l ≠ .rstart r := by
      intro e; subst e; cases hs; rename_i hh _; exact hidle hh
    obtain ⟨fp, fe, -⟩ := frame_r hs r h1 h2
    have he := step_epoch hs
    left; refine ⟨r, ?_⟩; rw [fp, fe]
    rcases hr with hr | ⟨hr, hne⟩
    · exact Or.inl hr
    · refine Or.inr ⟨hr, ?_⟩; have := hi.rep_le r; omega


/-! ## The counter a waiter failed on -/

/-- The counter `w`'s scan failed on is positive. -/
def cpos (s : St P) (w : Who) : Prop := ∀ h : s.wscan w < P.ns, 0 < s.rc ⟨s.wscan w, h⟩ (s.wpar w)

theorem cntPend_of {s s' : St P} {w : Who} (hc : cntPend s w)
    (e1 : s'.wscan w = s.wscan w) (e2 : s'.graceOn = s.graceOn) (e3 : s'.wpar w = s.wpar w)
    (e4 : s'.epoch = s.epoch) (e5 : s'.doneE = s.doneE) (e6 : s'.e0 = s.e0)
    (e7 : ∀ h : s.wscan w < P.ns, 0 < s'.rc ⟨s.wscan w, h⟩ (s.wpar w))
    (e8 : ∀ x, x ≠ w → s'.wpc x = .scan → s'.wscan x ≤ s.wscan w) : cntPend s' w := by
  obtain ⟨hlt, hg, hp, hd, hpos, -⟩ := hc
  refine ⟨e1 ▸ hlt, ?_, ?_, ?_, ?_, ?_⟩
  · rw [e2]; exact hg
  · rw [e3, e4]; exact hp
  · rw [e5, e6]; exact hd
  · have := e7 hlt
    have q : (⟨s'.wscan w, e1 ▸ hlt⟩ : Fin P.ns) = ⟨s.wscan w, hlt⟩ := Fin.ext e1
    rw [q, e3]; exact this
  · intro x hx hs; rw [e1]; exact e8 x hx hs

theorem bumpRC_ge (rc : Fin P.ns → Nat → Nat) (t : Fin P.ns) (p : Nat) (u : Fin P.ns) (q : Nat) :
    rc u q ≤ bumpRC rc t p (· + 1) u q := by
  simp only [bumpRC]; split <;> omega

/-- Our counter, decremented by reader `r`: still positive, or `r` is its last. -/
theorem bumpRC_dec {s : St P} (r : Fin P.nr) (u : Fin P.ns) (q : Nat) (hq : q < 2)
    (hpos : 0 < s.rc u q) :
    0 < bumpRC s.rc (s.rst r) (s.rep r) (· - 1) u q ∨
      (RCv s r = 1 ∧ s.rst r = u ∧ s.rep r % 2 = q) := by
  simp only [bumpRC]; split
  · rename_i hh; obtain ⟨h1, h2⟩ := hh
    by_cases h : s.rc u q = 1
    · right; refine ⟨?_, h1.symm, ?_⟩
      · simp only [RCv]; rw [← h1]; have : s.rep r % 2 = q := by omega
        rw [this]; exact h
      · omega
    · left; omega
  · left; exact hpos

theorem cntPend_step {l : Lbl P} {s s' : St P} (hi : Inv s) (hs : Step l s s') {w : Who}
    (hc : cntPend s w) (hl : l ≠ .ws w) (hfz : s.frozen = true) :
    cntPend s' w ∨ pendR s' := by
  have hc0 := hc
  obtain ⟨hlt, hg, hp, hd, hpos, hoth⟩ := hc0
  have hq : s.wpar w < 2 := by rw [hp]; exact Nat.mod_lt _ (by decide)
  have oth : ∀ x, x ≠ w → s.wpc x = .scan → s.wscan x ≤ s.wscan w := hoth
  cases hs with
  | rInc _ r _ =>
    left; exact cntPend_of hc rfl rfl rfl rfl rfl rfl
      (fun _ => Nat.lt_of_lt_of_le hpos (bumpRC_ge _ _ _ _ _)) oth
  | rRetryDec _ r hr =>
    rcases bumpRC_dec r ⟨s.wscan w, hlt⟩ (s.wpar w) hq hpos with h | ⟨h1, -, -⟩
    · left; exact cntPend_of hc rfl rfl rfl rfl rfl rfl (fun _ => h) oth
    · right; refine ⟨r, Or.inl ?_⟩; simp [h1]
  | rLeave _ r hr =>
    rcases bumpRC_dec r ⟨s.wscan w, hlt⟩ (s.wpar w) hq hpos with h | ⟨h1, -, h3⟩
    · left; exact cntPend_of hc rfl rfl rfl rfl rfl rfl (fun _ => h) oth
    · right; refine ⟨r, Or.inr ⟨by simp [h1], ?_⟩⟩
      show s.epoch ≠ s.rep r
      intro e; rw [← e, hp] at h3; omega
  | aWorkFlip _ _ hdr | aWorkStop _ _ hdr =>
    have := hdr hg ⟨s.wscan w, hlt⟩
    have e : oldPar s = s.wpar w := by rw [hp]; rfl
    rw [e] at this; omega
  | freeze _ hf => rw [hf] at hfz; cases hfz
  | wTryTake _ x hx _ _ =>
    have hxw : w ≠ x := fun e => hl (by rw [e])
    left; refine cntPend_of hc (set_ne _ _ hxw) hg.symm (set_ne _ _ hxw) (by simp [hg]) rfl rfl
      (fun _ => hpos) ?_
    intro y hy h'; by_cases hyx : y = x
    · subst hyx; simp
    · have : y = w := by cases y <;> cases w <;> cases x <;> simp_all
      exact absurd this hy
  | wScanEnd _ x hx hge =>
    have hxw : x ≠ w := fun e => hl (by rw [e])
    have := oth x hxw hx; omega
  | wScanNext _ x hlx hx hz =>
    have hxw : w ≠ x := fun e => hl (by rw [e])
    left; refine cntPend_of hc (set_ne _ _ hxw) rfl rfl rfl rfl rfl (fun _ => hpos) ?_
    intro y hy h'; by_cases hyx : y = x
    · subst hyx; simp
      have hle := oth y hy h'
      rcases Nat.lt_or_eq_of_le hle with hlt' | heq
      · exact hlt'
      · have hpar : s.wpar y = s.wpar w := by rw [(hi.scan_on y h').2, hp]
        have : (⟨s.wscan y, hlx⟩ : Fin P.ns) = ⟨s.wscan w, hlt⟩ := Fin.ext heq
        rw [this, hpar] at hz; omega
    · have : y = w := by cases y <;> cases w <;> cases x <;> simp_all
      exact absurd this hy
  | wFlip _ x hx =>
    have := (hi.flip_off x hx).1; rw [hg] at this; cases this
  | _ =>
    left; refine cntPend_of hc rfl rfl rfl rfl rfl rfl (fun _ => hpos) ?_
    intro y hy h'
    first
      | exact oth y hy h'
      | (simp only [set] at h'; split at h'
         · (try split at h') <;> simp at h'
         · exact oth y hy h')


/-- A View newly in the counter `w`'s scan failed on: none, while it is pending. -/
theorem viewThere_back {l : Lbl P} {s s' : St P} (hi : Inv s) (hs : Step l s s') {w : Who}
    (hc : cntPend s w) (hl : l ≠ .ws w) (hv : viewThere s' w) : viewThere s w := by
  obtain ⟨r, hview, hin, hst, hrep⟩ := hv
  obtain ⟨_, hg, hp, -⟩ := hc
  obtain ⟨-, fs, fp, -⟩ := frame_w hs w hl
  rw [fs] at hst; rw [fp] at hrep
  by_cases h1 : l = .rs r
  · subst h1
    cases hs with
    | rRecheck _ _ hr =>
      simp at hin hrep; rw [hp] at hrep; omega
    | _ => revert hin; simp; try (split <;> simp)
  · by_cases h2 : l = .rstart r
    · subst h2; cases hs; simp at hin; split at hin <;> cases hin
    · obtain ⟨fr, fe, ft⟩ := frame_r hs r h1 h2
      exact ⟨r, hview, fr ▸ hin, ft ▸ hst, fe ▸ hrep⟩

/-- A View in the counter: it is in S's way. -/
theorem view_inway {s : St P} (hi : Inv s) {w : Who} (hfz : s.frozen = true) (hc : cntPend s w)
    (hv : viewThere s w) : viewInWay s := by
  obtain ⟨r, hview, hin, -, hrep⟩ := hv
  obtain ⟨_, hg, hp, hd, -⟩ := hc
  have hge := hi.e0_le hfz
  have hon := hi.grace_on hg
  have hvpos : 0 < s.views (s.rep r % 2) := by
    rw [hi.views_cnt]; apply cnt_pos _ r; simp [vPred, hview, hin, RPc.inViews]
  rw [hrep, hp] at hvpos
  unfold viewInWay
  by_cases he : s.epoch = s.e0
  · right; refine ⟨he, ?_⟩; rw [he] at hvpos; omega
  · left
    have : s.epoch = s.e0 + 1 := by omega
    rw [this] at hvpos
    have : (s.e0 + 1 + 1) % 2 = s.e0 % 2 := by omega
    rw [this] at hvpos; omega

/-! ## `missed` -/

theorem missed_step {l : Lbl P} {s s' : St P} (hp : 0 < s.waiters) (hs : Step l s s')
    (hm : s.missed = true) : s'.missed = true ∨ ∀ x, s'.wk x ≠ .opened := by
  cases hs with
  | aSwap _ _ | wSwap _ _ _ =>
    right; intro x; show (swapMissed s).2 x ≠ _
    simp only [swapMissed, hm, ite_true]; exact wake_closed hp x
  | _ => first | (left; exact hm) | (left; rfl)

theorem swapPend_step {l : Lbl P} {s s' : St P} (hi : Inv s) (hs : Step l s s')
    (hm : s.missed = true) (hm' : s'.missed = true) (h : swapPend s) : swapPend s' := by
  -- no swap took `missed`, so the step is not a swap
  rcases h with ⟨x, hx⟩ | ha
  · by_cases hl : l = .ws x
    · subst hl
      cases hs with
      | wScanNext _ _ _ hw _ => left; exact ⟨x, Or.inl (by rw [hw]; rfl)⟩
      | wScanFail _ _ _ hw _ => left; exact ⟨x, Or.inl (by simp; rfl)⟩
      | wScanEnd _ _ hw _ => left; refine ⟨x, Or.inl ?_⟩; simp; split <;> rfl
      | wFlip _ _ hw => left; exact ⟨x, Or.inl (by simp; rfl)⟩
      | wRelease _ _ hw =>
        left; refine ⟨x, Or.inr ?_⟩; simp only [set_same]; split <;> simp
      | wSwap _ _ hw => simp [swapMissed, hm] at hm'
      | _ => simp_all [WPc.holds]
    · obtain ⟨fp, -⟩ := frame_w hs x hl
      cases hs with
      | aSwap _ _ | wSwap _ _ _ => simp [swapMissed, hm] at hm'
      | _ => left; exact ⟨x, by rw [fp]; exact hx⟩
  · cases hs with
    | aSwap _ _ | wSwap _ _ _ => simp [swapMissed, hm] at hm'
    | aStart _ ha' _ _ => exact absurd ha' ha
    | aWorkWait _ _ _ _ | aWorkFlip _ _ _ | aWorkStop _ _ _ | aRelease _ _ => right; simp
    | _ => right; exact ha


theorem busy_swapPend {s : St P} (hi : Inv s) (hb : s.busy ≠ none) : swapPend s := by
  cases e : s.busy with
  | none => exact absurd e hb
  | some h =>
    cases h with
    | w x => left; exact ⟨x, Or.inl ((hi.busy_w x).1 e)⟩
    | A => right; rcases hi.busy_a.1 e with a | a <;> rw [a] <;> simp

theorem tout_step {l : Lbl P} {s s' : St P} (hp : 0 < s.waiters) (hs : Step l s s')
    (hl : l ≠ .ws .S) (ht : s.tout = .armed) : s'.tout = .armed ∨ ∀ x, s'.wk x ≠ .opened := by
  cases hs with
  | sTimeout _ _ _ => right; exact wake_closed hp
  | wCheckWait _ w _ _ =>
    have : w = .F := by cases w <;> simp_all
    subst this; left; simp [ht]
  | _ => left; exact ht

/-- What the step of `w` itself leaves of the pending wake. -/
theorem own_keep {s s' : St P} {w : Who} (hc : pendR s ∨ cntPend s w)
    (e1 : s'.rpc = s.rpc) (e2 : s'.rep = s.rep) (e3 : s'.epoch = s.epoch)
    (e4 : s'.wscan = s.wscan) (e5 : s'.graceOn = s.graceOn) (e6 : s'.wpar = s.wpar)
    (e7 : s'.doneE = s.doneE) (e8 : s'.e0 = s.e0) (e9 : s'.rc = s.rc)
    (e10 : ∀ y, y ≠ w → s'.wpc y = s.wpc y) : pendR s' ∨ cntPend s' w := by
  rcases hc with ⟨r, hr⟩ | hc
  · left; refine ⟨r, ?_⟩; rw [e1, e2, e3]; exact hr
  · right; refine cntPend_of hc (by rw [e4]) e5 (by rw [e6]) e3 e7 e8
      (fun _ => by rw [e9]; exact hc.2.2.2.2.1) ?_
    intro y hy h'; rw [e10 y hy] at h'; rw [e4]; exact hc.2.2.2.2.2 y hy h'

theorem act_of {s : St P} {w : Who} {p : WPc} (hw : s.wpc w = p)
    (hp : p.active = true) : (s.wpc w).active = true := by rw [hw]; exact hp

theorem step_nlw {l : Lbl P} {s s' : St P} (hi : Inv s) (h : LInv s) (hs : Step l s s')
    (w : Who) : NLW s' w := by
  have hn := h.nlw w
  have hi' : Inv s' := inv_step hi hs
  have op : s'.wk w = .opened → s'.wpc w ≠ .try_ → s.wk w = .opened := fun h1 h2 =>
    (opened_new hs h1).resolve_right h2
  constructor
  · -- cnt
    intro ho hf
    have hso := op ho (by rcases hf with e | e | ⟨e | e, _⟩ <;> rw [e] <;> simp)
    by_cases hl : l = .ws w
    · subst hl
      cases hs with
      | wScanFail _ _ hlt hw hnz =>
        right
        obtain ⟨hg, hp⟩ := hi.scan_on w hw
        refine ⟨hlt, hg, hp, (h.scan_done w hw).1, Nat.pos_of_ne_zero hnz, ?_⟩
        intro y hy h'
        have h'' : s.wpc y = .scan := by simpa [set_ne _ _ hy] using h'
        exact absurd (one_holder hi (by rw [h'']; rfl) (by rw [hw]; rfl)) hy
      | wRelease _ _ hw =>
        have hrf : s.wpc w = .releasefail := by
          rcases hw with hw | hw
          · rw [hw] at hf; simp [failC] at hf
          · exact hw
        exact own_keep (hn.cnt hso (Or.inl hrf)) rfl rfl rfl rfl rfl rfl rfl rfl rfl
          (fun y hy => set_ne _ _ hy)
      | wSwap _ _ hw =>
        cases hm : s.missed
        · have hsf : s.wpc w = .swapfail := by
            rcases hw with hw | hw
            · rw [hw] at hf; simp [failC] at hf
            · exact hw
          have hk : (swapMissed s).2 = s.wk := by simp [swapMissed, hm]
          have hm2 : (swapMissed s).1 = s.missed := by simp [swapMissed, hm]
          exact own_keep (hn.cnt hso (Or.inr (Or.inl hsf))) rfl rfl rfl rfl rfl rfl rfl rfl rfl
            (fun y hy => set_ne _ _ hy)
        · have hp := act_pos h (x := w) (by rcases hw with hw | hw <;> rw [hw] <;> rfl)
          have : (swapMissed s).2 w ≠ .opened := by
            simp only [swapMissed, hm, ite_true]; exact wake_closed hp w
          exact absurd ho this
      | wCheckWait _ _ hw _ =>
        have hres : s.wres w = .scan := by
          cases e : s.wres w
          · rfl
          · simp [failC, e] at hf
        exact own_keep (hn.cnt hso (Or.inr (Or.inr ⟨Or.inl hw, hres⟩))) rfl rfl rfl rfl rfl rfl rfl
          rfl rfl (fun y hy => set_ne _ _ hy)
      | wBusyAgain _ _ hw =>
        have := h.busy_res w (Or.inr hw)
        exfalso; revert hf; simp [failC, this]; split <;> simp
      | _ => exfalso; revert hf; simp [failC]; all_goals (try split); all_goals simp_all
    · obtain ⟨fp, -, -, fr⟩ := frame_w hs w hl
      have hf0 : failC s w := by unfold failC at hf ⊢; rw [fp, fr] at hf; exact hf
      have hact : (s.wpc w).active = true := by
        rcases hf0 with e | e | ⟨e | e, _⟩ <;> rw [e] <;> rfl
      have hp := act_pos h hact
      have hfz := hi.started w (by intro e; rw [e] at hact; cases hact)
      rcases hn.cnt hso hf0 with hc | hc
      · rcases pendR_step hi hp hc hs with hc' | e
        · left; exact hc'
        · exact absurd ho (e w)
      · rcases cntPend_step hi hs hc hl hfz with hc' | hc'
        · right; exact hc'
        · left; exact hc'
  · -- again
    intro ho hb
    have hso := op ho (by rw [hb]; simp)
    by_cases hl : l = .ws w
    · subst hl
      cases hs with
      | wMissed _ _ _ => rfl
      | _ => exfalso; revert hb; simp; all_goals (try split); all_goals simp_all
    · obtain ⟨fp, -⟩ := frame_w hs w hl
      have hm := hn.again hso (by rw [← fp]; exact hb)
      have hp := act_pos h (x := w) (by rw [← fp, hb]; rfl)
      rcases missed_step hp hs hm with e | e
      · exact e
      · exact absurd ho (e w)
  · -- busy
    intro ho hb hr
    have hso := op ho (by rw [hb]; simp)
    by_cases hl : l = .ws w
    · subst hl
      cases hs with
      | wBusyAgain _ _ hw =>
        have hbz : s.busy ≠ none := by intro e; revert hb; simp [e]
        exact ⟨hn.again hso hw, busy_swapPend hi' hbz⟩
      | wCheckWait _ _ hw _ =>
        exfalso; revert hb hr; simp; all_goals (try split); all_goals simp_all
      | _ => exfalso; revert hb hr; simp; all_goals (try split); all_goals simp_all
    · obtain ⟨fp, -, -, fr⟩ := frame_w hs w hl
      have ⟨hm, hsp⟩ := hn.busy hso (by rw [← fp]; exact hb) (by rw [← fr]; exact hr)
      have hp := act_pos h (x := w) (by rw [← fp, hb]; rfl)
      rcases missed_step hp hs hm with e | e
      · exact ⟨e, swapPend_step hi hs hm e hsp⟩
      · exact absurd ho (e w)
  · -- timer
    intro ho hS hb hr hnp hc hv
    have hso := op ho (by rw [hb]; simp)
    subst hS
    by_cases hl : l = .ws .S
    · subst hl
      cases hs with
      | wCheckWait _ _ hw hnot =>
        have hres : s.wres .S = .scan := hr
        rcases hn.cnt hso (Or.inr (Or.inr ⟨Or.inl hw, hres⟩)) with hc0 | hc0
        · exact absurd hc0 hnp
        · have hv0 : viewThere s .S := hv
          have hfz := hi.started .S (by rw [hw]; simp)
          have hsv : sView s .S := ⟨rfl, view_inway hi hfz hc0 hv0⟩
          have hno : s.tout ≠ .out := fun e => hnot ⟨hsv, e⟩
          show (if sView s .S ∧ s.tout = .none then Tout.armed else s.tout) = .armed
          cases ht : s.tout <;> simp_all
      | wBusyAgain _ _ hw =>
        have := h.busy_res .S (Or.inr hw)
        exfalso; have hr' : s.wres .S = .scan := hr; rw [this] at hr'; cases hr'
      | _ => exfalso; revert hb hr; simp; all_goals (try split); all_goals simp_all
    · obtain ⟨fp, -, -, fr⟩ := frame_w hs .S hl
      have hb0 : s.wpc .S = .block := by rw [← fp]; exact hb
      have hr0 : s.wres .S = .scan := by rw [← fr]; exact hr
      have hp := act_pos h (x := .S) (by rw [hb0]; rfl)
      have hnp0 : ¬ pendR s := by
        intro hq; rcases pendR_step hi hp hq hs with e | e
        · exact hnp e
        · exact e .S ho
      have hc0 : cntPend s .S :=
        (hn.cnt hso (Or.inr (Or.inr ⟨Or.inr hb0, hr0⟩))).resolve_left hnp0
      have hv0 := viewThere_back hi hs hc0 hl hv
      have ht := hn.timer hso rfl hb0 hr0 hnp0 hc0 hv0
      rcases tout_step hp hs hl ht with e | e
      · exact e
      · exact absurd ho (e .S)


/-! ## `LInv` holds in every reachable state -/

theorem linv_init {s : St P} (h : Init s) : LInv s := by
  obtain ⟨he, hd, hg, hb, hm, hrc, hv, hf, hrpc, hrep, hr, hw, hk, hp, hres, hwt, ht, ha, har⟩ := h
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
  · simp [act, hw, hwt, WPc.active]
  · simp [he, ha, har, hf]
  · rw [har]; exact Nat.zero_le _
  · intro e; rw [hf] at e; cases e
  · intro r; rw [hr]; exact Nat.zero_le _
  · intro r e; exact absurd (hrpc r) e
  · intro r e; rw [hrpc] at e; simp at e
  · intro w e; rw [hw] at e; cases e
  · intro w e; rw [hw] at e; simp [WPc.holds] at e
  · intro w e; rw [hw] at e; simp at e
  · intro w; constructor <;> intro e <;> rw [hk] at e <;> cases e
  · intro w e; exact absurd (hw w) e

theorem wake_some {s : St P} {x : Who} (h : s.wk x ≠ .none) : wake s x ≠ .none := by
  unfold wake; split
  · show (if s.wk x = .opened then Gen.closed else s.wk x) ≠ _
    split
    · simp
    · exact h
  · exact h

theorem step_wk_some {l : Lbl P} {s s' : St P} (h : LInv s) (hs : Step l s s') :
    ∀ w, s'.wpc w ≠ .start → s'.wpc w ≠ .prep → s'.wk w ≠ .none := by
  intro w h1 h2
  have old : l ≠ .ws w → s.wk w ≠ .none := fun hl =>
    h.wk_some w (by rw [← (frame_w hs w hl).1]; exact h1) (by rw [← (frame_w hs w hl).1]; exact h2)
  by_cases hl : l = .ws w
  · subst hl
    cases hs with
    | wPrep _ _ _ => simp
    | wStart _ _ _ _ => simp at h2
    | wBlock _ _ _ => simp at h2
    | wSwap _ _ hw =>
      have := h.wk_some w (by rcases hw with e | e <;> rw [e] <;> simp)
        (by rcases hw with e | e <;> rw [e] <;> simp)
      show (swapMissed s).2 w ≠ _
      simp only [swapMissed]; split
      · exact wake_some this
      · exact this
    | _ =>
      first
        | (apply h.wk_some w <;> intro e <;> simp_all)
        | (simp_all)
  · have ho := old hl
    cases hs with
    | rRetryWake _ _ _ | sTimeout _ _ _ => exact wake_some ho
    | rLwake _ _ _ => show wakeIf _ s w ≠ _; simp only [wakeIf]; split
                      · exact wake_some ho
                      · exact ho
    | aSwap _ _ | wSwap _ _ _ =>
      show (swapMissed s).2 w ≠ _
      simp only [swapMissed]; split
      · exact wake_some ho
      · exact ho
    | wPrep _ x _ =>
      have hxw : w ≠ x := fun e => hl (by rw [e])
      simpa [set_ne _ _ hxw] using ho
    | _ => exact ho

theorem linv_step {l : Lbl P} {s s' : St P} (hi : Inv s) (h : LInv s) (hs : Step l s s') :
    LInv s' := by
  obtain ⟨r1, r2⟩ := step_rounds h hs
  obtain ⟨q1, q2, q3⟩ := step_res hi h hs
  exact ⟨step_waiters h hs, step_ep hi h hs, step_aruns h hs, step_e0 h hs, r1, r2,
    step_retry hi h hs, q1, q2, q3, step_nlw hi h hs, step_wk_some h hs⟩

theorem reach_linv {s : St P} (h : Reach s) : Inv s ∧ LInv s := by
  induction h with
  | init s hs => exact ⟨inv_init s hs, linv_init hs⟩
  | step s s' l _ hs ih => exact ⟨inv_step ih.1 hs, linv_step ih.1 ih.2 hs⟩


/-! ## Behaviors and fairness -/

/-- A behavior of `Spec`'s safety part: `Init`, then steps or stutters. -/
def Valid (b : Nat → St P) : Prop :=
  Init (b 0) ∧ ∀ n, (∃ l, Step l (b n) (b (n + 1))) ∨ b (n + 1) = b n

def En (l : Lbl P) (s : St P) : Prop := ∃ s', Step l s s'

/-- `WF_vars`: a step of the group is taken, or it is disabled, infinitely often. -/
def WF (b : Nat → St P) (l : Lbl P) : Prop :=
  ∀ n, ∃ m, n ≤ m ∧ (¬ En l (b m) ∨ Step l (b m) (b (m + 1)))

/-- `Fair`. (`TWake` and `TAdmit` are never enabled in this config.) -/
structure Fair (b : Nat → St P) : Prop where
  rs : ∀ r, WF b (.rs r)
  ws : ∀ w, WF b (.ws w)
  freeze : WF b .freeze
  as : WF b .as
  stimeout : WF b .stimeout

theorem valid_reach {b : Nat → St P} (hv : Valid b) : ∀ n, Reach (b n) := by
  intro n; induction n with
  | zero => exact .init _ hv.1
  | succ n ih =>
    rcases hv.2 n with ⟨l, hl⟩ | he
    · exact .step _ _ l ih hl
    · rw [he]; exact ih

/-! ## Eventually constant -/

theorem mono_chain (f : Nat → Nat) (n0 : Nat) (hm : ∀ n, n0 ≤ n → f n ≤ f (n + 1)) :
    ∀ k, f n0 ≤ f (n0 + k) := by
  intro k; induction k with
  | zero => exact Nat.le_refl _
  | succ k ih => exact Nat.le_trans ih (hm _ (Nat.le_add_right _ _))

theorem ev_const (f : Nat → Nat) (B : Nat) (hb : ∀ n, f n ≤ B) :
    ∀ n0, (∀ n, n0 ≤ n → f n ≤ f (n + 1)) → ∃ n1, n0 ≤ n1 ∧ ∀ n, n1 ≤ n → f n = f n1 := by
  suffices H : ∀ k n0, B - f n0 ≤ k → (∀ n, n0 ≤ n → f n ≤ f (n + 1)) →
      ∃ n1, n0 ≤ n1 ∧ ∀ n, n1 ≤ n → f n = f n1 from fun n0 => H _ n0 (Nat.le_refl _)
  intro k; induction k with
  | zero =>
    intro n0 hk hm; refine ⟨n0, Nat.le_refl _, fun n hn => ?_⟩
    have h1 := mono_chain f n0 hm (n - n0); rw [Nat.add_sub_cancel' hn] at h1
    have := hb n; omega
  | succ k ih =>
    intro n0 hk hm
    by_cases hc : ∀ n, n0 ≤ n → f n = f n0
    · exact ⟨n0, Nat.le_refl _, hc⟩
    · have ⟨n, hn, hne⟩ : ∃ n, n0 ≤ n ∧ f n ≠ f n0 := by
        apply Classical.byContradiction; intro hh; apply hc; intro n hn
        apply Classical.byContradiction; intro hne; exact hh ⟨n, hn, hne⟩
      have h1 := mono_chain f n0 hm (n - n0); rw [Nat.add_sub_cancel' hn] at h1
      have hlt : f n0 < f n := by omega
      obtain ⟨n1, h1, h2⟩ := ih n (by have := hb n; omega)
        (fun m hm' => hm m (Nat.le_trans hn hm'))
      exact ⟨n1, Nat.le_trans hn h1, h2⟩

/-- The first time at or after `n` that `Q` holds. -/
theorem first_time (Q : Nat → Prop) (n : Nat) (h : ∃ m, n ≤ m ∧ Q m) :
    ∃ m, n ≤ m ∧ Q m ∧ ∀ k, n ≤ k → k < m → ¬ Q k := by
  obtain ⟨m, hm, hq⟩ := h
  induction m using Nat.strongRecOn with
  | ind m ih =>
    by_cases hc : ∃ k, n ≤ k ∧ k < m ∧ Q k
    · obtain ⟨k, hk, hkm, hqk⟩ := hc; exact ih k hkm hk hqk
    · exact ⟨m, hm, hq, fun k hk hkm hqk => hc ⟨k, hk, hkm, hqk⟩⟩


/-! ## Sums over the readers -/

def sumF {n : Nat} (f : Fin n → Nat) : Nat := ((List.finRange n).map f).sum

theorem sum_le_list {α : Type} (l : List α) (f g : α → Nat) (h : ∀ x, f x ≤ g x) :
    (l.map f).sum ≤ (l.map g).sum := by
  induction l with
  | nil => simp
  | cons a l ih => simp only [List.map_cons, List.sum_cons]; have := h a; omega

theorem sum_lt_list {α : Type} (l : List α) (f g : α → Nat) (h : ∀ x, f x ≤ g x) (a : α)
    (ha : a ∈ l) (hlt : f a < g a) : (l.map f).sum < (l.map g).sum := by
  induction l with
  | nil => cases ha
  | cons b l ih =>
    simp only [List.map_cons, List.sum_cons]
    rcases List.mem_cons.mp ha with e | e
    · subst e; have := sum_le_list l f g h; omega
    · have := ih e; have := h b; omega

theorem sum_bound_list {α : Type} (l : List α) (f : α → Nat) (B : Nat) (h : ∀ x, f x ≤ B) :
    (l.map f).sum ≤ l.length * B := by
  induction l with
  | nil => simp
  | cons a l ih => simp only [List.map_cons, List.sum_cons, List.length_cons]; have := h a
                   rw [Nat.succ_mul]; omega

theorem sumF_le {n : Nat} {f g : Fin n → Nat} (h : ∀ x, f x ≤ g x) : sumF f ≤ sumF g :=
  sum_le_list _ f g h

theorem sumF_lt {n : Nat} {f g : Fin n → Nat} (h : ∀ x, f x ≤ g x) (a : Fin n) (hlt : f a < g a) :
    sumF f < sumF g := sum_lt_list _ f g h a (List.mem_finRange a) hlt

theorem sumF_bound {n : Nat} (f : Fin n → Nat) (B : Nat) (h : ∀ x, f x ≤ B) : sumF f ≤ n * B := by
  have := sum_bound_list (List.finRange n) f B h; rwa [List.length_finRange] at this

/-! ## Stage 1: the epoch, `doneE`, the runs, `frozen` and the timer settle -/

def toutRank : Tout → Nat
  | .none => 0
  | .armed => 1
  | .out => 2

def bit (b : Bool) : Nat := if b then 1 else 0

def phi (s : St P) : Nat := s.epoch + s.doneE + s.aruns + bit s.frozen + toutRank s.tout

theorem step_doneE {l : Lbl P} {s s' : St P} (hi : Inv s) (hs : Step l s s') :
    s.doneE ≤ s'.doneE := by
  cases hs with
  | aWorkFlip _ _ _ | aWorkStop _ _ _ =>
    show _ ≤ (if s.graceOn then s.epoch else s.doneE)
    cases hg : s.graceOn
    · simp
    · have := hi.grace_on hg; simp; omega
  | wScanEnd _ w hw _ =>
    show _ ≤ s.epoch
    have := hi.grace_on (hi.scan_on w hw).1; omega
  | _ => exact Nat.le_refl _

theorem step_aruns_mono {l : Lbl P} {s s' : St P} (hs : Step l s s') : s.aruns ≤ s'.aruns := by
  cases hs <;> simp

theorem step_frozen {l : Lbl P} {s s' : St P} (hs : Step l s s') :
    bit s.frozen ≤ bit s'.frozen := by
  cases hs with
  | freeze _ hf => simp [bit, hf]
  | _ => exact Nat.le_refl _

theorem step_tout {l : Lbl P} {s s' : St P} (hs : Step l s s') :
    toutRank s.tout ≤ toutRank s'.tout := by
  cases hs with
  | sTimeout _ ht _ => simp [toutRank, ht]
  | wCheckWait _ _ _ _ =>
    show _ ≤ toutRank (if _ then _ else _)
    split
    · rename_i hh; rw [hh.2]; simp [toutRank]
    · exact Nat.le_refl _
  | _ => exact Nat.le_refl _

theorem phi_bound {s : St P} (hi : Inv s) (h : LInv s) : phi s ≤ 2 * (2 * P.maxAdv + 1) + P.maxAdv + 3 := by
  have h1 := h.ep_bound; have h2 := h.aruns_le; have h3 := hi.doneE_le
  have h4 : bit s.frozen ≤ 1 := by unfold bit; split <;> omega
  have h5 : toutRank s.tout ≤ 2 := by unfold toutRank; split <;> omega
  have h6 : s.epoch ≤ 2 * P.maxAdv + 1 := by
    cases hf : s.frozen
    · simp [hf] at h1; omega
    · have := h.e0_aruns hf; simp [hf] at h1; omega
  unfold phi; omega


/-! ## Stage 2: then the readers stop starting -/

def bad (s : St P) (r : Fin P.nr) : Nat := if s.rpc r ≠ .idle ∧ s.rep r ≠ s.epoch then 1 else 0

def psiR (s : St P) (r : Fin P.nr) : Nat := s.rounds r + 1 - bad s r

def psi (s : St P) : Nat := sumF (psiR s)

theorem psi_bound (s : St P) (h : LInv s) : psi s ≤ P.nr * (P.maxRounds + 1) := by
  apply sumF_bound; intro x; have := h.rounds_le x; unfold psiR; omega

theorem psiR_eq {s s' : St P} (r : Fin P.nr) (e1 : s'.rounds r = s.rounds r)
    (e2 : s'.rpc r = s.rpc r) (e3 : s'.rep r = s.rep r) (e4 : s'.epoch = s.epoch) :
    psiR s r = psiR s' r := by
  unfold psiR bad; rw [e1, e2, e3, e4]

theorem frame_rounds {l : Lbl P} {s s' : St P} (hs : Step l s s') (r : Fin P.nr)
    (h1 : l ≠ .rs r) (h2 : l ≠ .rstart r) : s'.rounds r = s.rounds r := by
  cases hs with
  | rStart _ x _ _ _ =>
    have hne : r ≠ x := fun e => h2 (by rw [e])
    simp [set_ne _ _ hne]
  | rRetryV _ x _ =>
    have hne : r ≠ x := fun e => h1 (by rw [e])
    simp [set_ne _ _ hne]
  | _ => rfl

/-- With the epoch still, a reader's own step never lowers its `psiR`; its
start raises it. -/
theorem psiR_own {l : Lbl P} {s s' : St P} (h : LInv s) (hs : Step l s s') (r : Fin P.nr)
    (hl : l = .rs r ∨ l = .rstart r) (he : s'.epoch = s.epoch) :
    psiR s r ≤ psiR s' r ∧ (l = .rstart r → psiR s r < psiR s' r) := by
  rcases hl with rfl | rfl
  · refine ⟨?_, fun e => by cases e⟩
    have hne : s.rpc r ≠ .idle := by intro e; cases hs <;> simp_all
    have hrr := h.rounds_pos r hne
    cases hs with
    | rRetryV _ _ hw =>
      have hb : bad s r = 1 := by
        have := h.retry_rep r (Or.inr (Or.inr hw)); simp [bad, hw, this]
      unfold psiR; rw [hb]; simp [bad]; omega
    | _ =>
      unfold psiR bad; simp only [he]; simp
      all_goals (try split)
      all_goals (try split)
      all_goals (try simp_all)
      all_goals omega
  · cases hs with
    | rStart _ _ t hi' hlt =>
      unfold psiR bad; simp [hi']


theorem psi_step {l : Lbl P} {s s' : St P} (h : LInv s) (hs : Step l s s')
    (he : s'.epoch = s.epoch) : psi s ≤ psi s' ∧ (∀ r, l = .rstart r → psi s < psi s') := by
  have hle : ∀ x, psiR s x ≤ psiR s' x := by
    intro x
    by_cases hx : l = .rs x ∨ l = .rstart x
    · exact (psiR_own h hs x hx he).1
    · have h1 : l ≠ .rs x := fun e => hx (Or.inl e)
      have h2 : l ≠ .rstart x := fun e => hx (Or.inr e)
      obtain ⟨fp, fe, -⟩ := frame_r hs x h1 h2
      exact Nat.le_of_eq (psiR_eq x (frame_rounds hs x h1 h2) fp fe he)
  refine ⟨sumF_le hle, fun r hr => sumF_lt hle r ((psiR_own h hs r (Or.inr hr) he).2 hr)⟩

/-! ## Stage 3: then the readers and advanceGrace stop moving -/

def rRank : RPc → Nat
  | .idle => 0 | .lwake => 1 | .ldec => 2 | .inn => 3 | .retryv => 1 | .retrywake => 2
  | .retrydec => 3 | .recheck => 4 | .inc => 5 | .vinc => 6

def aRank : APc → Nat
  | .idle => 0 | .swap => 1 | .release => 2 | .held => 3

/-- How far the readers and advanceGrace are from resting. -/
def rho (s : St P) : Nat := sumF (fun r => 6 - rRank (s.rpc r)) + (3 - aRank s.apc)

theorem rRank_le (p : RPc) : rRank p ≤ 6 := by cases p <;> simp [rRank]
theorem aRank_le (p : APc) : aRank p ≤ 3 := by cases p <;> simp [aRank]

theorem rho_bound (s : St P) : rho s ≤ P.nr * 6 + 3 := by
  unfold rho; have := sumF_bound (fun r => 6 - rRank (s.rpc r)) 6 (fun _ => Nat.sub_le _ _)
  omega

/-- Without starts, `rho` never falls, and every step of a reader or of
advanceGrace raises it. -/
theorem rho_step {l : Lbl P} {s s' : St P} (hs : Step l s s')
    (h1 : ∀ r, l ≠ .rstart r) (h2 : l ≠ .astart) :
    rho s ≤ rho s' ∧ ((∃ r, l = .rs r) ∨ l = .as → rho s < rho s') := by
  have hrd : ∀ x, l ≠ .rs x → 6 - rRank (s.rpc x) ≤ 6 - rRank (s'.rpc x) := by
    intro x hx; rw [(frame_r hs x hx (h1 x)).1]; exact Nat.le_refl _
  have hown : ∀ r, l = .rs r → rRank (s'.rpc r) < rRank (s.rpc r) := by
    intro r e; subst e
    cases hs with
    | rLeave _ _ hh =>
      simp only [set_same]; split <;> rcases hh with ⟨hh, _⟩ | hh <;> rw [hh] <;> simp [rRank]
    | rRecheck _ _ hh | rRetryDec _ _ hh =>
      simp only [set_same]; split <;> rw [hh] <;> simp [rRank]
    | rVInc _ _ hh | rInc _ _ hh | rRetryWake _ _ hh | rRetryV _ _ hh | rLwake _ _ hh
    | rLeaveV _ _ hh _ _ => simp only [set_same]; rw [hh]; simp [rRank]
  have hrd' : ∀ x, 6 - rRank (s.rpc x) ≤ 6 - rRank (s'.rpc x) := by
    intro x; by_cases hx : l = .rs x
    · have := hown x hx; have := rRank_le (s.rpc x); omega
    · exact hrd x hx
  have ha : l ≠ .as → s'.apc = s.apc := by
    intro hl; cases hs <;> first | rfl | (exfalso; exact hl rfl) | (exfalso; exact h2 rfl)
  have haown : l = .as → aRank s'.apc < aRank s.apc := by
    intro e; subst e; cases hs <;> simp [aRank, *]
  unfold rho
  by_cases hl : l = .as
  · have := haown hl; have := aRank_le s.apc
    have hs1 := sumF_le hrd'
    refine ⟨by omega, fun _ => by omega⟩
  · rw [ha hl]
    refine ⟨Nat.add_le_add_right (sumF_le hrd') _, ?_⟩
    rintro (⟨r, hr⟩ | e)
    · have := sumF_lt hrd' r (by have := hown r hr; have := rRank_le (s.rpc r); omega)
      omega
    · exact absurd e hl


/-! ## The settled tail -/

theorem along {b : Nat → St P} (hv : Valid b) (f : St P → Nat)
    (hf : ∀ l s s', Reach s → Step l s s' → f s ≤ f s') (n : Nat) : f (b n) ≤ f (b (n + 1)) := by
  rcases hv.2 n with ⟨l, hl⟩ | he
  · exact hf l _ _ (valid_reach hv n) hl
  · rw [he]; exact Nat.le_refl _

/-- From `n` on, every step is a waiter's, and the epoch, `doneE`, the runs,
`frozen` and the timer stay as they are. -/
structure Settled (b : Nat → St P) (n : Nat) : Prop where
  ws : ∀ m, n ≤ m → ∀ l, Step l (b m) (b (m + 1)) → ∃ w, l = .ws w
  epoch : ∀ m, n ≤ m → (b (m + 1)).epoch = (b m).epoch
  doneE : ∀ m, n ≤ m → (b (m + 1)).doneE = (b m).doneE
  tout : ∀ m, n ≤ m → (b (m + 1)).tout = (b m).tout
  frozen : ∀ m, n ≤ m → (b (m + 1)).frozen = (b m).frozen

theorem astart_aruns {s s' : St P} (hs : Step .astart s s') : s'.aruns = s.aruns + 1 := by
  cases hs; rfl

theorem freeze_frozen {s s' : St P} (hs : Step .freeze s s') : bit s'.frozen ≠ bit s.frozen := by
  cases hs; rename_i hf; simp [bit, hf]

theorem stimeout_tout {s s' : St P} (hs : Step .stimeout s s') :
    toutRank s'.tout ≠ toutRank s.tout := by
  cases hs; rename_i ht _; simp [toutRank, ht]

theorem settles {b : Nat → St P} (hv : Valid b) : ∃ n, Settled b n := by
  have hr := valid_reach hv
  -- stage 1
  have hphi : ∀ n, phi (b n) ≤ phi (b (n + 1)) := along hv phi (fun l s s' hrs hs => by
    have := step_epoch hs; have := step_doneE (reach_linv hrs).1 hs
    have := step_aruns_mono hs; have := step_frozen hs; have := step_tout hs
    unfold phi; omega)
  obtain ⟨n0, -, hc0⟩ := ev_const (fun n => phi (b n)) _
    (fun n => phi_bound (reach_linv (hr n)).1 (reach_linv (hr n)).2) 0 (fun n _ => hphi n)
  -- each part of `phi` is still after `n0`
  have parts : ∀ m, n0 ≤ m → ∀ l, Step l (b m) (b (m + 1)) →
      (b (m + 1)).epoch = (b m).epoch ∧ (b (m + 1)).doneE = (b m).doneE ∧
      (b (m + 1)).aruns = (b m).aruns ∧ bit (b (m + 1)).frozen = bit (b m).frozen ∧
      toutRank (b (m + 1)).tout = toutRank (b m).tout := by
    intro m hm l hs
    have e := (hc0 (m + 1) (by omega)).trans (hc0 m hm).symm
    have := step_epoch hs; have := step_doneE (reach_linv (hr m)).1 hs
    have := step_aruns_mono hs; have := step_frozen hs; have := step_tout hs
    unfold phi at e; refine ⟨?_, ?_, ?_, ?_, ?_⟩ <;> omega
  have eqs : ∀ m, n0 ≤ m → (b (m + 1)).epoch = (b m).epoch := by
    intro m hm; rcases hv.2 m with ⟨l, hl⟩ | he
    · exact (parts m hm l hl).1
    · rw [he]
  -- stage 2
  obtain ⟨n1, hn01, hc1⟩ := ev_const (fun n => psi (b n)) _
    (fun n => psi_bound _ (reach_linv (hr n)).2) n0 (fun n hn => by
      rcases hv.2 n with ⟨l, hl⟩ | he
      · exact (psi_step (reach_linv (hr n)).2 hl (eqs n hn)).1
      · show psi (b n) ≤ psi (b (n + 1)); rw [he]; exact Nat.le_refl _)
  have nostart : ∀ m, n1 ≤ m → ∀ l, Step l (b m) (b (m + 1)) →
      (∀ r, l ≠ .rstart r) ∧ l ≠ .astart := by
    intro m hm l hs
    refine ⟨fun r e => ?_, fun e => ?_⟩
    · have := (psi_step (reach_linv (hr m)).2 hs (eqs m (by omega))).2 r e
      have e1 : psi (b (m + 1)) = psi (b n1) := hc1 (m + 1) (by omega)
      have e2 : psi (b m) = psi (b n1) := hc1 m hm
      omega
    · subst e
      have := (parts m (by omega) _ hs).2.2.1
      have := astart_aruns hs; omega
  -- stage 3
  obtain ⟨n2, hn12, hc2⟩ := ev_const (fun n => rho (b n)) _ (fun n => rho_bound _) n1
    (fun n hn => by
      rcases hv.2 n with ⟨l, hl⟩ | he
      · exact (rho_step hl (nostart n hn l hl).1 (nostart n hn l hl).2).1
      · show rho (b n) ≤ rho (b (n + 1)); rw [he]; exact Nat.le_refl _)
  refine ⟨n2, ⟨?_, ?_, ?_, ?_, ?_⟩⟩
  · intro m hm l hs
    have ⟨a1, a2⟩ := nostart m (by omega) l hs
    have hst := (rho_step hs a1 a2).2
    have hceq := (hc2 (m + 1) (by omega)).trans (hc2 m hm).symm
    have hp := parts m (by omega) l hs
    have e1 : rho (b (m + 1)) = rho (b n2) := hc2 (m + 1) (by omega)
    have e2 : rho (b m) = rho (b n2) := hc2 m hm
    cases l with
    | ws w => exact ⟨w, rfl⟩
    | rstart r => exact absurd rfl (a1 r)
    | astart => exact absurd rfl a2
    | freeze => exact absurd hp.2.2.2.1 (freeze_frozen hs)
    | stimeout => exact absurd hp.2.2.2.2 (stimeout_tout hs)
    | rs r => have := hst (Or.inl ⟨r, rfl⟩); omega
    | as => have := hst (Or.inr rfl); omega
  · intro m hm; exact eqs m (by omega)
  · intro m hm; rcases hv.2 m with ⟨l, hl⟩ | he
    · exact (parts m (by omega) l hl).2.1
    · rw [he]
  · intro m hm; rcases hv.2 m with ⟨l, hl⟩ | he
    · have := (parts m (by omega) l hl).2.2.2.2
      revert this; cases (b (m + 1)).tout <;> cases (b m).tout <;> simp [toutRank]
    · rw [he]
  · intro m hm; rcases hv.2 m with ⟨l, hl⟩ | he
    · have := (parts m (by omega) l hl).2.2.2.1
      revert this; cases (b (m + 1)).frozen <;> cases (b m).frozen <;> simp [bit]
    · rw [he]


/-! ## A waiter's own steps -/

section next
variable {s s' : St P} {w : Who} (hs : Step (.ws w) s s')
include hs

theorem next_start (h : s.wpc w = .start) : s'.wpc w = .prep := by cases hs <;> simp_all
theorem next_prep (h : s.wpc w = .prep) : s'.wpc w = .try_ := by cases hs <;> simp_all
theorem next_try (h : s.wpc w = .try_) :
    s'.wpc w = .finish ∨ (s'.wpc w = .check ∧ s.busy ≠ none) ∨ (s'.wpc w = .scan ∧ s.busy = none) := by
  cases hs <;> simp_all
theorem next_scan (hi : Inv s) (h : s.wpc w = .scan) :
    s'.doneE ≠ s.doneE ∨ (s'.wpc w = .scan ∧ s'.wscan w = s.wscan w + 1 ∧ s.wscan w < P.ns) ∨
      (s'.wpc w = .releasefail ∧ ∃ h : s.wscan w < P.ns, s.rc ⟨s.wscan w, h⟩ (s.wpar w) ≠ 0) := by
  cases hs with
  | wScanEnd _ _ hw _ =>
    left; show s.epoch ≠ s.doneE; have := hi.grace_on (hi.scan_on w hw).1; omega
  | wScanNext _ _ hlt _ _ => right; left; simp [hlt, h]
  | wScanFail _ _ hlt _ hz => right; right; exact ⟨by simp, hlt, hz⟩
  | _ => simp_all
theorem next_flip (h : s.wpc w = .flip) : s'.epoch ≠ s.epoch := by
  cases hs <;> simp_all
theorem next_release (h : s.wpc w = .release) : s'.wpc w = .swapdone := by cases hs <;> simp_all
theorem next_releasefail (h : s.wpc w = .releasefail) : s'.wpc w = .swapfail := by
  cases hs <;> simp_all
theorem next_swapdone (h : s.wpc w = .swapdone) : s'.wpc w = .finish ∧ s'.wk = (swapMissed s).2 := by
  cases hs <;> simp_all
theorem next_swapfail (h : s.wpc w = .swapfail) : s'.wpc w = .check ∧ s'.wk = (swapMissed s).2 := by
  cases hs <;> simp_all
theorem next_check (h : s.wpc w = .check) :
    (s'.wpc w).term = true ∨ ((s'.wpc w = .missed ∨ s'.wpc w = .block) ∧
      ¬ (sView s w ∧ s.tout = .out) ∧
      s'.tout = (if sView s w ∧ s.tout = .none then .armed else s.tout)) := by
  cases hs with
  | wCheckGiveUp _ _ _ _ _ => left; simp [WPc.term]
  | wCheckWait _ _ _ hn => right; refine ⟨?_, hn, rfl⟩; simp; exact Classical.em _
  | _ => simp_all
theorem next_missed (h : s.wpc w = .missed) : s'.wpc w = .busyagain := by cases hs <;> simp_all
theorem next_busyagain (h : s.wpc w = .busyagain) :
    (s'.wpc w = .try_ ∧ s.busy = none) ∨ (s'.wpc w = .block ∧ s.busy ≠ none) := by
  cases hs with
  | wBusyAgain _ _ _ => simp; exact Classical.em _
  | _ => simp_all
theorem next_block (h : s.wpc w = .block) : s'.wpc w = .prep := by cases hs <;> simp_all
theorem next_finish (h : s.wpc w = .finish) : (s'.wpc w).term = true := by
  cases hs <;> simp_all [WPc.term]

end next

theorem term_stays {l : Lbl P} {s s' : St P} (hs : Step l s s') {w : Who}
    (h : (s.wpc w).term = true) : (s'.wpc w).term = true := by
  by_cases hl : l = .ws w
  · subst hl; exfalso
    have : s.wpc w = .done ∨ s.wpc w = .gaveup := by
      revert h; cases s.wpc w <;> simp [WPc.term]
    rcases this with e | e <;> cases hs <;> simp_all
  · rw [(frame_w hs w hl).1]; exact h

theorem closed_stays {l : Lbl P} {s s' : St P} (hs : Step l s s') {w : Who} (hl : l ≠ .ws w)
    (h : s.wk w = .closed) : s'.wk w = .closed := by
  have hw : wake s w = .closed := by
    unfold wake; split
    · show (if s.wk w = .opened then Gen.closed else s.wk w) = _; simp [h]
    · exact h
  cases hs with
  | rRetryWake _ _ _ | sTimeout _ _ _ => exact hw
  | rLwake _ _ _ => show wakeIf _ s w = _; simp only [wakeIf]; split
                    · exact hw
                    · exact h
  | aSwap _ _ | wSwap _ _ _ =>
    show (swapMissed s).2 w = _; simp only [swapMissed]; split
    · exact hw
    · exact h
  | wPrep _ x _ =>
    have hxw : w ≠ x := fun e => hl (by rw [e])
    simpa [set_ne _ _ hxw] using h
  | _ => exact h

theorem frozen_stays {l : Lbl P} {s s' : St P} (hs : Step l s s') (h : s.frozen = true) :
    s'.frozen = true := by
  have := step_frozen hs; revert this; simp [bit, h]; cases s'.frozen <;> simp

/-! ## What is enabled -/

theorem en_ws {s : St P} (w : Who) (h1 : (s.wpc w).term = false)
    (h2 : s.wpc w = .start → s.frozen = true) (h3 : s.wpc w = .block → s.wk w = .closed) :
    En (.ws w) s := by
  cases hp : s.wpc w with
  | start => exact ⟨_, .wStart s w hp (h2 hp)⟩
  | prep => exact ⟨_, .wPrep s w hp⟩
  | try_ =>
    by_cases hd : s.doneE > s.e0
    · exact ⟨_, .wTryDone s w hp hd⟩
    · cases hb : s.busy with
      | none => exact ⟨_, .wTryTake s w hp (by omega) hb⟩
      | some _ => exact ⟨_, .wTryBusy s w hp (by omega) (by simp [hb])⟩
  | scan =>
    by_cases hlt : s.wscan w < P.ns
    · by_cases hz : s.rc ⟨s.wscan w, hlt⟩ (s.wpar w) = 0
      · exact ⟨_, .wScanNext s w hlt hp hz⟩
      · exact ⟨_, .wScanFail s w hlt hp hz⟩
    · exact ⟨_, .wScanEnd s w hp (by omega)⟩
  | flip => exact ⟨_, .wFlip s w hp⟩
  | release => exact ⟨_, .wRelease s w (Or.inl hp)⟩
  | releasefail => exact ⟨_, .wRelease s w (Or.inr hp)⟩
  | swapdone => exact ⟨_, .wSwap s w (Or.inl hp)⟩
  | swapfail => exact ⟨_, .wSwap s w (Or.inr hp)⟩
  | check =>
    by_cases hc : sView s w ∧ s.tout = .out
    · exact ⟨_, .wCheckGiveUp s w hp hc.1 hc.2⟩
    · exact ⟨_, .wCheckWait s w hp hc⟩
  | missed => exact ⟨_, .wMissed s w hp⟩
  | busyagain => exact ⟨_, .wBusyAgain s w hp⟩
  | block => exact ⟨_, .wBlock s w hp (h3 hp)⟩
  | finish => exact ⟨_, .wFinish s w hp⟩
  | done => rw [hp] at h1; cases h1
  | gaveup => rw [hp] at h1; cases h1

theorem en_rs {s : St P} (r : Fin P.nr) (h1 : s.rpc r ≠ .idle)
    (h2 : ¬ (s.rpc r = .inn ∧ P.isView r = true ∧ sTerm s = false)) : En (.rs r) s := by
  cases hp : s.rpc r with
  | idle => exact absurd hp h1
  | vinc => exact ⟨_, .rVInc s r hp⟩
  | inc => exact ⟨_, .rInc s r hp⟩
  | recheck => exact ⟨_, .rRecheck s r hp⟩
  | retrydec => exact ⟨_, .rRetryDec s r hp⟩
  | retrywake => exact ⟨_, .rRetryWake s r hp⟩
  | retryv => exact ⟨_, .rRetryV s r hp⟩
  | lwake => exact ⟨_, .rLwake s r hp⟩
  | ldec => exact ⟨_, .rLeave s r (Or.inr hp)⟩
  | inn =>
    cases hv : P.isView r
    · exact ⟨_, .rLeave s r (Or.inl ⟨hp, hv⟩)⟩
    · cases ht : sTerm s
      · exact absurd ⟨hp, hv, ht⟩ h2
      · exact ⟨_, .rLeaveV s r hp hv ht⟩

theorem en_as {s : St P} (h : s.apc ≠ .idle) : En .as s := by
  cases hp : s.apc with
  | idle => exact absurd hp h
  | held =>
    by_cases hw : s.graceOn = true ∧ ¬ drained s
    · exact ⟨_, .aWorkWait s hp hw.1 hw.2⟩
    · exact ⟨_, .aWorkStop s hp (fun hg => Classical.byContradiction fun hd => hw ⟨hg, hd⟩)⟩
  | release => exact ⟨_, .aRelease s hp⟩
  | swap => exact ⟨_, .aSwap s hp⟩


/-! ## A waiter, enabled, moves -/

theorem unmoved {b : Nat → St P} (hv : Valid b) (w : Who) (m : Nat) :
    ∀ k, (∀ j, m ≤ j → j < m + k → ¬ Step (.ws w) (b j) (b (j + 1))) →
      (b (m + k)).wpc w = (b m).wpc w ∧ (b (m + k)).wscan w = (b m).wscan w ∧
      (b (m + k)).wres w = (b m).wres w ∧ (b (m + k)).wpar w = (b m).wpar w ∧
      ((b m).wk w = .closed → (b (m + k)).wk w = .closed) ∧
      ((b m).frozen = true → (b (m + k)).frozen = true) := by
  intro k; induction k with
  | zero => intro _; exact ⟨rfl, rfl, rfl, rfl, id, id⟩
  | succ k ih =>
    intro hn
    obtain ⟨a1, a2, a3, a4, a5, a6⟩ := ih (fun j h1 h2 => hn j h1 (by omega))
    have hj := hn (m + k) (by omega) (by omega)
    rw [show m + (k + 1) = m + k + 1 by omega]
    rcases hv.2 (m + k) with ⟨l, hl⟩ | he
    · have hlw : l ≠ .ws w := by intro e; subst e; exact hj hl
      obtain ⟨f1, f2, f3, f4⟩ := frame_w hl w hlw
      exact ⟨f1.trans a1, f2.trans a2, f4.trans a3, f3.trans a4,
        fun hc => closed_stays hl hlw (a5 hc), fun hz => frozen_stays hl (a6 hz)⟩
    · rw [he]; exact ⟨a1, a2, a3, a4, a5, a6⟩

theorem ws_moves {b : Nat → St P} (hv : Valid b) (hf : Fair b) (w : Who) (m : Nat)
    (h1 : ((b m).wpc w).term = false) (h2 : (b m).wpc w = .start → (b m).frozen = true)
    (h3 : (b m).wpc w = .block → (b m).wk w = .closed) :
    ∃ m', m ≤ m' ∧ Step (.ws w) (b m') (b (m' + 1)) ∧ (b m').wpc w = (b m).wpc w ∧
      (b m').wscan w = (b m).wscan w ∧ (b m').wres w = (b m).wres w ∧
      (b m').wpar w = (b m).wpar w := by
  by_cases hex : ∃ j, m ≤ j ∧ Step (.ws w) (b j) (b (j + 1))
  · obtain ⟨j, hj, hs, hfirst⟩ := first_time _ m hex
    obtain ⟨a1, a2, a3, a4, -⟩ := unmoved hv w m (j - m) (fun i h1 h2 => hfirst i h1 (by omega))
    rw [Nat.add_sub_cancel' hj] at a1 a2 a3 a4
    exact ⟨j, hj, hs, a1, a2, a3, a4⟩
  · exfalso
    obtain ⟨m'', hm, hc⟩ := hf.ws w m
    rcases hc with hne | hs
    · obtain ⟨a1, -, -, -, a5, a6⟩ := unmoved hv w m (m'' - m)
        (fun j h1 _ hs => hex ⟨j, h1, hs⟩)
      rw [Nat.add_sub_cancel' hm] at a1 a5 a6
      apply hne; apply en_ws w (by rw [a1]; exact h1)
      · intro e; rw [a1] at e; exact a6 (h2 e)
      · intro e; rw [a1] at e; exact a5 (h3 e)
    · exact hex ⟨m'', hm, hs⟩


/-! ## The tail -/

theorem ws_frame {w : Who} {s s' : St P} (hs : Step (.ws w) s s') :
    s'.rc = s.rc ∧ s'.views = s.views ∧ s'.e0 = s.e0 ∧ s'.apc = s.apc ∧ s'.rpc = s.rpc ∧
      s'.rep = s.rep ∧ s'.rst = s.rst ∧ s'.aruns = s.aruns := by
  cases hs <;> exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

theorem const_from {α : Type} {b : Nat → St P} (n : Nat) (g : St P → α)
    (hg : ∀ m, n ≤ m → g (b (m + 1)) = g (b m)) : ∀ m, n ≤ m → g (b m) = g (b n) := by
  intro m hm
  obtain ⟨k, rfl⟩ : ∃ k, m = n + k := ⟨m - n, by omega⟩
  clear hm; induction k with
  | zero => rfl
  | succ k ih => rw [← ih]; exact hg (n + k) (by omega)

theorem settled_frame {α : Type} {b : Nat → St P} (hv : Valid b) {n : Nat} (hS : Settled b n)
    (g : St P → α) (hg : ∀ w s s', Step (.ws w) s s' → g s' = g s) :
    ∀ m, n ≤ m → g (b m) = g (b n) := by
  apply const_from (b := b) n g; intro m hm
  rcases hv.2 m with ⟨l, hl⟩ | he
  · obtain ⟨w, rfl⟩ := hS.ws m hm l hl; exact hg w _ _ hl
  · rw [he]

theorem settled_no {b : Nat → St P} {n : Nat} (hS : Settled b n) {m : Nat} (hm : n ≤ m)
    {l : Lbl P} (hl : ∀ w, l ≠ .ws w) : ¬ Step l (b m) (b (m + 1)) := by
  intro hs; obtain ⟨w, e⟩ := hS.ws m hm l hs; exact hl w e

theorem sTerm_stays {b : Nat → St P} (hv : Valid b) {k : Nat} (h : sTerm (b k) = true) :
    ∀ j, k ≤ j → sTerm (b j) = true := by
  intro j hj
  obtain ⟨i, rfl⟩ : ∃ i, j = k + i := ⟨j - k, by omega⟩
  clear hj; induction i with
  | zero => exact h
  | succ i ih =>
    rw [show k + (i + 1) = k + i + 1 by omega]
    rcases hv.2 (k + i) with ⟨l, hl⟩ | he
    · exact term_stays hl ih
    · rw [he]; exact ih

/-- At rest: `frozen`, advanceGrace idle, each reader idle or a View waiting
for S, and an armed timer means S returns. -/
structure Rest (b : Nat → St P) (n : Nat) : Prop where
  settled : Settled b n
  rc : ∀ m, n ≤ m → (b m).rc = (b n).rc
  views : ∀ m, n ≤ m → (b m).views = (b n).views
  e0 : ∀ m, n ≤ m → (b m).e0 = (b n).e0
  rpc : ∀ m, n ≤ m → (b m).rpc = (b n).rpc
  rep : ∀ m, n ≤ m → (b m).rep = (b n).rep
  rst : ∀ m, n ≤ m → (b m).rst = (b n).rst
  epoch : ∀ m, n ≤ m → (b m).epoch = (b n).epoch
  doneE : ∀ m, n ≤ m → (b m).doneE = (b n).doneE
  tout : ∀ m, n ≤ m → (b m).tout = (b n).tout
  apc : ∀ m, n ≤ m → (b m).apc = .idle
  frozen : ∀ m, n ≤ m → (b m).frozen = true
  readers : ∀ r, (b n).rpc r = .idle ∨
    ((b n).rpc r = .inn ∧ P.isView r = true ∧ ∀ k, sTerm (b k) = false)
  armed : (b n).tout = .armed → ∃ k, sTerm (b k) = true

theorem rest {b : Nat → St P} (hv : Valid b) (hf : Fair b) {n : Nat} (hS : Settled b n) :
    Rest b n := by
  have hrc := settled_frame hv hS St.rc (fun _ _ _ hs => (ws_frame hs).1)
  have hviews := settled_frame hv hS St.views (fun _ _ _ hs => (ws_frame hs).2.1)
  have he0 := settled_frame hv hS St.e0 (fun _ _ _ hs => (ws_frame hs).2.2.1)
  have hapc := settled_frame hv hS St.apc (fun _ _ _ hs => (ws_frame hs).2.2.2.1)
  have hrpc := settled_frame hv hS St.rpc (fun _ _ _ hs => (ws_frame hs).2.2.2.2.1)
  have hrep := settled_frame hv hS St.rep (fun _ _ _ hs => (ws_frame hs).2.2.2.2.2.1)
  have hrst := settled_frame hv hS St.rst (fun _ _ _ hs => (ws_frame hs).2.2.2.2.2.2.1)
  have hep := const_from (b := b) n St.epoch hS.epoch
  have hdn := const_from (b := b) n St.doneE hS.doneE
  have hto := const_from (b := b) n St.tout hS.tout
  have hfz := const_from (b := b) n St.frozen hS.frozen
  -- frozen
  have frz : (b n).frozen = true := by
    obtain ⟨m, hm, hc⟩ := hf.freeze n
    rcases hc with hne | hs
    · cases e : (b n).frozen
      · exfalso; apply hne; rw [← hfz m hm] at e; exact ⟨_, .freeze _ e⟩
      · rfl
    · exact absurd hs (settled_no hS hm (by intro w e; cases e))
  -- advanceGrace
  have aidle : (b n).apc = .idle := by
    obtain ⟨m, hm, hc⟩ := hf.as n
    rcases hc with hne | hs
    · apply Classical.byContradiction; intro e; apply hne; apply en_as; rw [hapc m hm]; exact e
    · exact absurd hs (settled_no hS hm (by intro w e; cases e))
  refine ⟨hS, hrc, hviews, he0, hrpc, hrep, hrst, hep, hdn, hto,
    fun m hm => (hapc m hm).trans aidle, fun m hm => (hfz m hm).trans frz, ?_, ?_⟩
  · intro r
    apply Classical.byContradiction; intro hno
    have hnidle : (b n).rpc r ≠ .idle := fun e => hno (Or.inl e)
    -- the reader is disabled infinitely often
    have dis : ∀ m, n ≤ m → ∃ m', m ≤ m' ∧ ¬ En (.rs r) (b m') := by
      intro m hm; obtain ⟨m', hm', hc⟩ := hf.rs r m
      rcases hc with hne | hs
      · exact ⟨m', hm', hne⟩
      · exact absurd hs (settled_no hS (by omega) (by intro w e; cases e))
    obtain ⟨m1, hm1, hd1⟩ := dis n (Nat.le_refl _)
    have hrm1 : (b m1).rpc r = (b n).rpc r := by rw [hrpc m1 hm1]
    have hin : (b n).rpc r = .inn ∧ P.isView r = true ∧ sTerm (b m1) = false := by
      apply Classical.byContradiction; intro hh; apply hd1; apply en_rs r (by rw [hrm1]; exact hnidle)
      rw [hrm1]; exact hh
    apply hno; refine Or.inr ⟨hin.1, hin.2.1, ?_⟩
    intro k; cases hk : sTerm (b k)
    · rfl
    · exfalso
      obtain ⟨m2, hm2, hd2⟩ := dis (max n k) (Nat.le_max_left _ _)
      apply hd2; apply en_rs r (by rw [hrpc m2 (by omega)]; exact hnidle)
      intro ⟨_, _, ht⟩
      rw [sTerm_stays hv hk m2 (by omega)] at ht; cases ht
  · intro ha
    obtain ⟨m, hm, hc⟩ := hf.stimeout n
    rcases hc with hne | hs
    · refine ⟨m, ?_⟩
      apply Classical.byContradiction; intro ht; apply hne
      refine ⟨_, .sTimeout _ (by rw [hto m hm]; exact ha) ?_⟩
      simpa [sTerm] using ht
    · exact absurd hs (settled_no hS hm (by intro w e; cases e))


/-! ## In the tail -/

section tail
variable {b : Nat → St P} (hv : Valid b) (hf : Fair b) {n : Nat} (hR : Rest b n)
include hv hf hR

theorem T_inv (m : Nat) : Inv (b m) ∧ LInv (b m) := reach_linv (valid_reach hv m)

theorem T_noPendR {m : Nat} (hm : n ≤ m) : ¬ pendR (b m) := by
  intro ⟨r, hr⟩
  rw [hR.rpc m hm] at hr
  rcases hR.readers r with e | ⟨e, -⟩ <;> rcases hr with h | ⟨h, -⟩ <;> rw [e] at h <;> cases h

theorem cnt_exists {k : Nat} (f : Fin k → Bool) (h : 0 < cnt f) : ∃ r, f r = true := by
  unfold cnt at h; rw [List.countP_pos_iff] at h
  obtain ⟨r, -, hr⟩ := h; exact ⟨r, by simpa using hr⟩

theorem T_posView {m : Nat} (hm : n ≤ m) {t : Fin P.ns} {q : Nat} (h : 0 < (b m).rc t q) :
    ∃ r, P.isView r = true ∧ (b m).rpc r = .inn ∧ (b m).rst r = t ∧ (b m).rep r % 2 = q ∧
      ∀ k, sTerm (b k) = false := by
  rw [(T_inv hv hf hR m).1.rc_cnt] at h
  obtain ⟨r, hr⟩ := cnt_exists hv hf hR _ h
  simp [rcPred] at hr
  obtain ⟨⟨hin, hst⟩, hrep⟩ := hr
  have hrpc := hR.rpc m hm
  rcases hR.readers r with e | ⟨e, hview, hterm⟩
  · rw [hrpc, e] at hin; simp [RPc.inRC] at hin
  · exact ⟨r, hview, by rw [hrpc]; exact e, hst, hrep, hterm⟩

/-- An enabled waiter, in the tail, moves. -/
theorem T_moves (w : Who) {m : Nat} (hm : n ≤ m) (h1 : ((b m).wpc w).term = false)
    (h3 : (b m).wpc w = .block → (b m).wk w = .closed) :
    ∃ m', m ≤ m' ∧ Step (.ws w) (b m') (b (m' + 1)) ∧ (b m').wpc w = (b m).wpc w ∧
      (b m').wscan w = (b m).wscan w ∧ (b m').wres w = (b m).wres w ∧
      (b m').wpar w = (b m).wpar w :=
  ws_moves hv hf w m h1 (fun _ => hR.frozen m hm) h3

/-- A scan, in the tail, fails. -/
theorem T_scanFails (w : Who) : ∀ k m, n ≤ m → P.ns - (b m).wscan w ≤ k → (b m).wpc w = .scan →
    ∃ m', m ≤ m' ∧ (b m').wpc w = .scan ∧
      (∃ h : (b m').wscan w < P.ns, (b m').rc ⟨(b m').wscan w, h⟩ ((b m').wpar w) ≠ 0) ∧
      (b (m' + 1)).wpc w = .releasefail := by
  intro k; induction k with
  | zero =>
    intro m hm hk hsc
    obtain ⟨m', hm', hs, e1, e2, -, -⟩ := T_moves hv hf hR w hm (by rw [hsc]; rfl) (by rw [hsc]; simp)
    rcases next_scan hs (T_inv hv hf hR m').1 (by rw [e1, hsc]) with hd | ⟨-, -, hlt⟩ | ⟨hr, hz⟩
    · exact absurd ((hR.doneE _ (by omega)).trans (hR.doneE _ (by omega)).symm) hd
    · rw [e2] at hlt; omega
    · exact ⟨m', hm', by rw [e1, hsc], hz, hr⟩
  | succ k ih =>
    intro m hm hk hsc
    obtain ⟨m', hm', hs, e1, e2, -, -⟩ := T_moves hv hf hR w hm (by rw [hsc]; rfl) (by rw [hsc]; simp)
    rcases next_scan hs (T_inv hv hf hR m').1 (by rw [e1, hsc]) with hd | ⟨h1, h2, hlt⟩ | ⟨hr, hz⟩
    · exact absurd ((hR.doneE _ (by omega)).trans (hR.doneE _ (by omega)).symm) hd
    · obtain ⟨m'', hm'', r⟩ := ih (m' + 1) (by omega) (by rw [h2, e2]; omega) h1
      exact ⟨m'', by omega, r⟩
    · exact ⟨m', hm', by rw [e1, hsc], hz, hr⟩

/-- A scan in the tail is held up by a View: S never returns, and the View
is in S's way. -/
theorem T_scanView (w : Who) {m : Nat} (hm : n ≤ m) (hsc : (b m).wpc w = .scan) :
    (∀ k, sTerm (b k) = false) ∧ viewInWay (b n) := by
  obtain ⟨m', hm', hsc', ⟨hlt, hz⟩, -⟩ :=
    T_scanFails hv hf hR w _ m hm (Nat.le_refl _) hsc
  have ⟨hi, hl⟩ := T_inv hv hf hR m'
  obtain ⟨r, hview, hin, hst, hrep, hterm⟩ := T_posView hv hf hR (by omega) (Nat.pos_of_ne_zero hz)
  refine ⟨hterm, ?_⟩
  obtain ⟨hg, hp⟩ := hi.scan_on w hsc'
  have hc : cntPend (b m') w := by
    refine ⟨hlt, hg, hp, (hl.scan_done w hsc').1, Nat.pos_of_ne_zero hz, ?_⟩
    intro y hy h'
    exact absurd (one_holder hi (by rw [h']; rfl) (by rw [hsc']; rfl)) hy
  have hvt : viewThere (b m') w := ⟨r, hview, hin, by rw [hst], hrep⟩
  have := view_inway hi (hR.frozen m' (by omega)) hc hvt
  unfold viewInWay at this ⊢
  rwa [hR.views m' (by omega), hR.e0 m' (by omega), hR.epoch m' (by omega)] at this

end tail


/-- How far a waiter is from blocking, when it does not try again. -/
def bdist (s : St P) (w : Who) : Nat :=
  match s.wpc w with
  | .block => 0 | .busyagain => 1 | .missed => 2 | .check => 3 | .swapfail => 4
  | .releasefail => 5 | .scan => 6 + (P.ns - s.wscan w) | _ => 0

section block
variable {b : Nat → St P} (hv : Valid b) (hf : Fair b) {n : Nat} (hR : Rest b n)
  {w : Who} (hT : ∀ k, ((b k).wpc w).term = false) {m0 : Nat} (hm0 : n ≤ m0)
  (hno : ∀ k, m0 ≤ k → (b k).wpc w ≠ .try_)
include hv hf hR hT hm0 hno

theorem B_dead {k : Nat} (hk : m0 ≤ k) :
    (b k).wpc w ≠ .finish ∧ (b k).wpc w ≠ .swapdone ∧ (b k).wpc w ≠ .release ∧
    (b k).wpc w ≠ .prep ∧ (b k).wpc w ≠ .start ∧ (b k).wpc w ≠ .flip := by
  have mv := fun {k : Nat} (hk : m0 ≤ k) (p : WPc) (hp : (b k).wpc w = p) (ht : p.term = false)
      (hb : p ≠ .block) => T_moves hv hf hR w (m := k) (by omega) (by rw [hp]; exact ht)
        (by intro e; rw [hp] at e; exact absurd e hb)
  have fin : ∀ k, m0 ≤ k → (b k).wpc w ≠ .finish := by
    intro k hk hp
    obtain ⟨m', hm', hs, e1, -⟩ := mv hk _ hp rfl (by simp)
    have := next_finish hs (by rw [e1, hp]); rw [hT] at this; cases this
  have sd : ∀ k, m0 ≤ k → (b k).wpc w ≠ .swapdone := by
    intro k hk hp
    obtain ⟨m', hm', hs, e1, -⟩ := mv hk _ hp rfl (by simp)
    exact fin (m' + 1) (by omega) (next_swapdone hs (by rw [e1, hp])).1
  have rl : ∀ k, m0 ≤ k → (b k).wpc w ≠ .release := by
    intro k hk hp
    obtain ⟨m', hm', hs, e1, -⟩ := mv hk _ hp rfl (by simp)
    exact sd (m' + 1) (by omega) (next_release hs (by rw [e1, hp]))
  have pr : ∀ k, m0 ≤ k → (b k).wpc w ≠ .prep := by
    intro k hk hp
    obtain ⟨m', hm', hs, e1, -⟩ := mv hk _ hp rfl (by simp)
    exact hno (m' + 1) (by omega) (next_prep hs (by rw [e1, hp]))
  have st : ∀ k, m0 ≤ k → (b k).wpc w ≠ .start := by
    intro k hk hp
    obtain ⟨m', hm', hs, e1, -⟩ := mv hk _ hp rfl (by simp)
    exact pr (m' + 1) (by omega) (next_start hs (by rw [e1, hp]))
  have fl : ∀ k, m0 ≤ k → (b k).wpc w ≠ .flip := by
    intro k hk hp
    obtain ⟨m', hm', hs, e1, -⟩ := mv hk _ hp rfl (by simp)
    exact next_flip hs (by rw [e1, hp])
      ((hR.epoch _ (by omega)).trans (hR.epoch _ (by omega)).symm)
  exact ⟨fin k hk, sd k hk, rl k hk, pr k hk, st k hk, fl k hk⟩

theorem B_down {m : Nat} (hm : m0 ≤ m) (hb : (b m).wpc w ≠ .block) :
    ∃ m', m < m' ∧ bdist (b m') w < bdist (b m) w := by
  obtain ⟨d1, d2, d3, d4, d5, d6⟩ := B_dead hv hf hR hT hm0 hno hm
  have ht := hT m
  obtain ⟨m', hm', hs, e1, e2, -⟩ := T_moves hv hf hR w (m := m) (by omega) ht
    (fun e => absurd e hb)
  have hn1 : ((b (m' + 1)).wpc w).term = false := hT _
  have hno1 := hno (m' + 1) (by omega)
  refine ⟨m' + 1, by omega, ?_⟩
  unfold bdist
  cases hp : (b m).wpc w with
  | busyagain =>
    rcases next_busyagain hs (by rw [e1, hp]) with ⟨h, -⟩ | ⟨h, -⟩
    · exact absurd h hno1
    · rw [h]; simp
  | missed => rw [next_missed hs (by rw [e1, hp])]; simp
  | check =>
    rcases next_check hs (by rw [e1, hp]) with h | ⟨h | h, -⟩
    · rw [hn1] at h; cases h
    · rw [h]; simp
    · rw [h]; simp
  | swapfail => rw [(next_swapfail hs (by rw [e1, hp])).1]; simp
  | releasefail => rw [next_releasefail hs (by rw [e1, hp])]; simp
  | scan =>
    rcases next_scan hs (T_inv hv hf hR m').1 (by rw [e1, hp]) with hd | ⟨h1, h2, hlt⟩ | ⟨h1, -⟩
    · exact absurd ((hR.doneE _ (by omega)).trans (hR.doneE _ (by omega)).symm) hd
    · rw [h1, h2, e2]; simp only; rw [e2] at hlt; omega
    · rw [h1]; simp only; omega
  | block => exact absurd hp hb
  | try_ => exact absurd hp (hno m hm)
  | done | gaveup => rw [hp] at ht; cases ht
  | finish => exact absurd hp d1
  | swapdone => exact absurd hp d2
  | release => exact absurd hp d3
  | prep => exact absurd hp d4
  | start => exact absurd hp d5
  | flip => exact absurd hp d6

theorem B_reach : ∀ d m, m0 ≤ m → bdist (b m) w ≤ d → ∃ m', m ≤ m' ∧ (b m').wpc w = .block := by
  intro d; induction d with
  | zero =>
    intro m hm hd
    by_cases hb : (b m).wpc w = .block
    · exact ⟨m, Nat.le_refl _, hb⟩
    · obtain ⟨m', -, hlt⟩ := B_down hv hf hR hT hm0 hno hm hb; omega
  | succ d ih =>
    intro m hm hd
    by_cases hb : (b m).wpc w = .block
    · exact ⟨m, Nat.le_refl _, hb⟩
    · obtain ⟨m', hmm, hlt⟩ := B_down hv hf hR hT hm0 hno hm hb
      obtain ⟨m'', h1, h2⟩ := ih m' (by omega) (by omega)
      exact ⟨m'', by omega, h2⟩

/-- Blocked for good, its generation open. -/
theorem B_forever : ∃ m, m0 ≤ m ∧ ∀ k, m ≤ k → (b k).wpc w = .block ∧ (b k).wk w = .opened := by
  obtain ⟨m, hm, hb⟩ := B_reach hv hf hR hT hm0 hno _ m0 (Nat.le_refl _) (Nat.le_refl _)
  have stay : ∀ i, (b (m + i)).wpc w = .block := by
    intro i; induction i with
    | zero => exact hb
    | succ i ih =>
      rw [show m + (i + 1) = m + i + 1 by omega]
      rcases hv.2 (m + i) with ⟨l, hl⟩ | he
      · by_cases hlw : l = .ws w
        · subst hlw
          exact absurd (next_block hl ih) (B_dead hv hf hR hT hm0 hno (k := m + i + 1) (by omega)).2.2.2.1
        · rw [(frame_w hl w hlw).1]; exact ih
      · rw [he]; exact ih
  refine ⟨m, hm, fun k hk => ?_⟩
  have hbk : (b k).wpc w = .block := by
    have := stay (k - m); rwa [Nat.add_sub_cancel' hk] at this
  refine ⟨hbk, ?_⟩
  have hsome := (T_inv hv hf hR k).2.wk_some w (by rw [hbk]; simp) (by rw [hbk]; simp)
  cases hk' : (b k).wk w with
  | opened => rfl
  | none => exact absurd hk' hsome
  | closed =>
    exfalso
    obtain ⟨m', hm', hs, e1, -⟩ := T_moves hv hf hR w (m := k) (by omega) (hT k)
      (fun _ => hk')
    have h1 := next_block hs (by rw [e1, hbk])
    have h2 := stay (m' + 1 - m); rw [Nat.add_sub_cancel' (by omega)] at h2
    rw [h1] at h2; cases h2

end block


theorem holds_cases {p : WPc} (h : p.holds = true) :
    p = .scan ∨ p = .flip ∨ p = .release ∨ p = .releasefail := by
  cases p <;> simp_all [WPc.holds]

section ends
variable {b : Nat → St P} (hv : Valid b) (hf : Fair b) {n : Nat} (hR : Rest b n)
include hv hf hR

theorem T_viw {m : Nat} (hm : n ≤ m) : viewInWay (b m) ↔ viewInWay (b n) := by
  unfold viewInWay; rw [hR.views m hm, hR.e0 m hm, hR.epoch m hm]

/-- A swap still to come, by `x`, which holds graceBusy or is about to swap. -/
theorem T_swap (x : Who) : ∀ m, n ≤ m →
    ((b m).wpc x = .scan ∨ (b m).wpc x = .flip ∨ (b m).wpc x = .release ∨
      (b m).wpc x = .releasefail ∨ (b m).wpc x = .swapdone ∨ (b m).wpc x = .swapfail) →
    ∃ m', m ≤ m' ∧ (b (m' + 1)).wk = (swapMissed (b m')).2 := by
  have mv := fun {m : Nat} (hm : n ≤ m) (p : WPc) (hp : (b m).wpc x = p) (ht : p.term = false)
      (hb : p ≠ .block) => T_moves hv hf hR x (m := m) hm (by rw [hp]; exact ht)
        (by intro e; rw [hp] at e; exact absurd e hb)
  have sw : ∀ m, n ≤ m → ((b m).wpc x = .swapdone ∨ (b m).wpc x = .swapfail) →
      ∃ m', m ≤ m' ∧ (b (m' + 1)).wk = (swapMissed (b m')).2 := by
    intro m hm h
    rcases h with hp | hp
    · obtain ⟨m', hm', hs, e1, -⟩ := mv hm _ hp rfl (by simp)
      exact ⟨m', hm', (next_swapdone hs (by rw [e1, hp])).2⟩
    · obtain ⟨m', hm', hs, e1, -⟩ := mv hm _ hp rfl (by simp)
      exact ⟨m', hm', (next_swapfail hs (by rw [e1, hp])).2⟩
  have rel : ∀ m, n ≤ m → ((b m).wpc x = .release ∨ (b m).wpc x = .releasefail) →
      ∃ m', m ≤ m' ∧ (b (m' + 1)).wk = (swapMissed (b m')).2 := by
    intro m hm h
    rcases h with hp | hp
    · obtain ⟨m', hm', hs, e1, -⟩ := mv hm _ hp rfl (by simp)
      obtain ⟨m'', h1, h2⟩ := sw (m' + 1) (by omega) (Or.inl (next_release hs (by rw [e1, hp])))
      exact ⟨m'', by omega, h2⟩
    · obtain ⟨m', hm', hs, e1, -⟩ := mv hm _ hp rfl (by simp)
      obtain ⟨m'', h1, h2⟩ := sw (m' + 1) (by omega)
        (Or.inr (next_releasefail hs (by rw [e1, hp])))
      exact ⟨m'', by omega, h2⟩
  intro m hm h
  rcases h with hp | hp | hp | hp | hp | hp
  · obtain ⟨m1, hm1, -, -, h1⟩ := T_scanFails hv hf hR x _ m hm (Nat.le_refl _) hp
    obtain ⟨m'', h2, h3⟩ := rel (m1 + 1) (by omega) (Or.inr h1)
    exact ⟨m'', by omega, h3⟩
  · exfalso
    obtain ⟨m', hm', hs, e1, -⟩ := mv hm _ hp rfl (by simp)
    exact next_flip hs (by rw [e1, hp]) ((hR.epoch _ (by omega)).trans (hR.epoch _ (by omega)).symm)
  · exact rel m hm (Or.inl hp)
  · exact rel m hm (Or.inr hp)
  · exact sw m hm (Or.inl hp)
  · exact sw m hm (Or.inr hp)

/-- `missed` stays set while a waiter stays blocked with its generation open. -/
theorem T_missed (w : Who) {m : Nat} (hm : n ≤ m)
    (hbl : ∀ k, m ≤ k → (b k).wpc w = .block ∧ (b k).wk w = .opened)
    (hmi : (b m).missed = true) : ∀ k, m ≤ k → (b k).missed = true := by
  intro k hk
  obtain ⟨i, rfl⟩ : ∃ i, k = m + i := ⟨k - m, by omega⟩
  clear hk; induction i with
  | zero => exact hmi
  | succ i ih =>
    rw [show m + (i + 1) = m + i + 1 by omega]
    rcases hv.2 (m + i) with ⟨l, hl⟩ | he
    · have hp := act_pos (T_inv hv hf hR (m + i)).2 (x := w)
        (by rw [(hbl (m + i) (by omega)).1]; rfl)
      rcases missed_step hp hl ih with e | e
      · exact e
      · exact absurd (hbl (m + i + 1) (by omega)).2 (e w)
    · rw [he]; exact ih

/-- The counter a blocked waiter failed on holds a View that keeps S. -/
theorem T_cnt (w : Who) {m : Nat} (hm : n ≤ m) (hc : cntPend (b m) w) :
    viewThere (b m) w ∧ ∀ k, sTerm (b k) = false := by
  obtain ⟨hlt, -, -, -, hpos, -⟩ := hc
  obtain ⟨r, hview, hin, hst, hrep, ht⟩ := T_posView hv hf hR hm hpos
  exact ⟨⟨r, hview, hin, by rw [hst], hrep⟩, ht⟩

/-- S, if it never returns, is not blocked for good. -/
theorem T_S_unblocked (hQ : ∀ k, sTerm (b k) = false) {m : Nat} (hm : n ≤ m)
    (hbl : ∀ k, m ≤ k → (b k).wpc .S = .block ∧ (b k).wk .S = .opened) : False := by
  obtain ⟨hb, ho⟩ := hbl m (Nat.le_refl _)
  have hn := (T_inv hv hf hR m).2.nlw .S
  cases hres : (b m).wres .S with
  | scan =>
    rcases hn.cnt ho (Or.inr (Or.inr ⟨Or.inr hb, hres⟩)) with hp | hc
    · exact T_noPendR hv hf hR hm hp
    · have hvt := (T_cnt hv hf hR .S hm hc).1
      have ht := hn.timer ho rfl hb hres (T_noPendR hv hf hR hm) hc hvt
      rw [hR.tout m hm] at ht
      obtain ⟨k, hk⟩ := hR.armed ht
      rw [hQ k] at hk; cases hk
  | busy =>
    obtain ⟨hmi, hsp⟩ := hn.busy ho hb hres
    rcases hsp with ⟨x, hx⟩ | ha
    · cases x with
      | S => rw [hb] at hx; simp [WPc.holds] at hx
      | F =>
        have hx' : (b m).wpc .F = .scan ∨ (b m).wpc .F = .flip ∨ (b m).wpc .F = .release ∨
            (b m).wpc .F = .releasefail ∨ (b m).wpc .F = .swapdone ∨
            (b m).wpc .F = .swapfail := by
          rcases hx with h | h | h
          · rcases holds_cases h with e | e | e | e <;> simp [e]
          · simp [h]
          · simp [h]
        obtain ⟨m', hm', hwk⟩ := T_swap hv hf hR .F m hm hx'
        have hmm := T_missed hv hf hR .S hm hbl hmi m' hm'
        have hp := act_pos (T_inv hv hf hR m').2 (x := .S) (by rw [(hbl m' hm').1]; rfl)
        have : (b (m' + 1)).wk .S ≠ .opened := by
          rw [hwk]; simp only [swapMissed, hmm, ite_true]; exact wake_closed hp .S
        exact this (hbl (m' + 1) (by omega)).2
    · exact ha (hR.apc m hm)

end ends


theorem holds_new {x : Who} {s s' : St P} (hs : Step (.ws x) s s') (h0 : (s.wpc x).holds = false)
    (h1 : (s'.wpc x).holds = true) : s'.wpc x = .scan := by
  rcases holds_cases h1 with e | e | e | e
  · exact e
  all_goals exfalso
  all_goals (cases hs <;> simp_all [WPc.holds])
  all_goals (split at e <;> simp_all [WPc.holds])

section ends2
variable {b : Nat → St P} (hv : Valid b) (hf : Fair b) {n : Nat} (hR : Rest b n)
include hv hf hR

theorem T_S_check (hQ : ∀ k, sTerm (b k) = false) {m : Nat} (hm : n ≤ m)
    (hc : (b m).wpc .S = .check) : ¬ viewInWay (b n) := by
  intro hV
  obtain ⟨m', hm', hs, e1, -⟩ := T_moves hv hf hR .S hm (by rw [hc]; rfl) (by rw [hc]; simp)
  have hna : (b n).tout ≠ .armed := by
    intro e; obtain ⟨k, hk⟩ := hR.armed e; rw [hQ k] at hk; cases hk
  rcases next_check hs (by rw [e1, hc]) with ht | ⟨-, hnot, htout⟩
  · have := hQ (m' + 1); simp [sTerm] at this; rw [this] at ht; cases ht
  · have hsv : sView (b m') .S := ⟨rfl, (T_viw hv hf hR (by omega)).2 hV⟩
    rw [hR.tout _ (by omega), hR.tout _ (by omega)] at htout
    have hno : (b n).tout ≠ .out := fun e => hnot ⟨hsv, by rw [hR.tout _ (by omega)]; exact e⟩
    have e2 := hR.tout m' (by omega)
    cases e : (b n).tout
    · rw [e2, e] at htout; simp at htout; exact htout hsv
    · exact hna e
    · exact hno e

theorem T_noScan_of (hV : ¬ viewInWay (b n)) (x : Who) {m : Nat} (hm : n ≤ m) :
    (b m).wpc x ≠ .scan := fun e => hV (T_scanView hv hf hR x hm e).2

/-- With no View in S's way, graceBusy is in the end free for good. -/
theorem T_free (hV : ¬ viewInWay (b n)) : ∃ m1, n ≤ m1 ∧ ∀ k, m1 ≤ k → (b k).busy = none := by
  have keep : ∀ x k, n ≤ k → ((b k).wpc x).holds = false → ((b (k + 1)).wpc x).holds = false := by
    intro x k hk h0
    cases h1 : ((b (k + 1)).wpc x).holds
    · rfl
    · exfalso
      rcases hv.2 k with ⟨l, hl⟩ | he
      · by_cases hlx : l = .ws x
        · subst hlx; exact T_noScan_of hv hf hR hV x (by omega) (holds_new hl h0 h1)
        · rw [(frame_w hl x hlx).1, h0] at h1; cases h1
      · rw [he, h0] at h1; cases h1
  have ev : ∀ x, ∃ mx, n ≤ mx ∧ ∀ k, mx ≤ k → ((b k).wpc x).holds = false := by
    intro x
    have from_ : ∀ mx, n ≤ mx → ((b mx).wpc x).holds = false →
        ∀ k, mx ≤ k → ((b k).wpc x).holds = false := by
      intro mx hmx h0 k hk
      obtain ⟨i, rfl⟩ : ∃ i, k = mx + i := ⟨k - mx, by omega⟩
      clear hk; induction i with
      | zero => exact h0
      | succ i ih => exact keep x (mx + i) (by omega) ih
    cases h0 : ((b n).wpc x).holds
    · exact ⟨n, Nat.le_refl _, from_ n (Nat.le_refl _) h0⟩
    · rcases holds_cases h0 with e | e | e | e
      · exact absurd e (T_noScan_of hv hf hR hV x (Nat.le_refl _))
      · obtain ⟨m', hm', hs, e1, -⟩ := T_moves hv hf hR x (Nat.le_refl n) (by rw [e]; rfl)
          (by rw [e]; simp)
        exact absurd ((hR.epoch _ (by omega)).trans (hR.epoch _ (by omega)).symm)
          (next_flip hs (by rw [e1, e]))
      · obtain ⟨m', hm', hs, e1, -⟩ := T_moves hv hf hR x (Nat.le_refl n) (by rw [e]; rfl)
          (by rw [e]; simp)
        have := next_release hs (by rw [e1, e])
        exact ⟨m' + 1, by omega, from_ _ (by omega) (by rw [this]; rfl)⟩
      · obtain ⟨m', hm', hs, e1, -⟩ := T_moves hv hf hR x (Nat.le_refl n) (by rw [e]; rfl)
          (by rw [e]; simp)
        have := next_releasefail hs (by rw [e1, e])
        exact ⟨m' + 1, by omega, from_ _ (by omega) (by rw [this]; rfl)⟩
  obtain ⟨mF, hF, hF'⟩ := ev .F
  obtain ⟨mS, hS, hS'⟩ := ev .S
  refine ⟨max mF mS, by omega, fun k hk => ?_⟩
  have hi := (T_inv hv hf hR k).1
  cases e : (b k).busy with
  | none => rfl
  | some h =>
    cases h with
    | w x =>
      have := (hi.busy_w x).1 e
      cases x
      · rw [hF' k (by omega)] at this; cases this
      · rw [hS' k (by omega)] at this; cases this
    | A =>
      have := hi.busy_a.1 e; rw [hR.apc k (by omega)] at this; simp at this

/-- S, if it never returns, in the end never tries again. -/
theorem T_S_noTry (hQ : ∀ k, sTerm (b k) = false) :
    ∃ m0, n ≤ m0 ∧ ∀ k, m0 ≤ k → (b k).wpc .S ≠ .try_ := by
  have hT : ∀ k, ((b k).wpc .S).term = false := hQ
  have fin : ∀ k, n ≤ k → (b k).wpc .S ≠ .finish := by
    intro k hk hp
    obtain ⟨m', hm', hs, e1, -⟩ := T_moves hv hf hR .S hk (by rw [hp]; rfl) (by rw [hp]; simp)
    have := next_finish hs (by rw [e1, hp]); rw [hT] at this; cases this
  by_cases hV : viewInWay (b n)
  · -- a View in the way: S never reaches a check, so never tries
    have chk : ∀ k, n ≤ k → (b k).wpc .S ≠ .check := fun k hk e => T_S_check hv hf hR hQ hk e hV
    have swf : ∀ k, n ≤ k → (b k).wpc .S ≠ .swapfail := by
      intro k hk hp
      obtain ⟨m', hm', hs, e1, -⟩ := T_moves hv hf hR .S hk (by rw [hp]; rfl) (by rw [hp]; simp)
      exact chk (m' + 1) (by omega) (next_swapfail hs (by rw [e1, hp])).1
    have scn : ∀ k, n ≤ k → (b k).wpc .S ≠ .scan := by
      intro k hk hp
      obtain ⟨m1, hm1, -, -, h1⟩ := T_scanFails hv hf hR .S _ k hk (Nat.le_refl _) hp
      obtain ⟨m', hm', hs, e1, -⟩ := T_moves hv hf hR .S (m := m1 + 1) (by omega)
        (by rw [h1]; rfl) (by rw [h1]; simp)
      exact swf (m' + 1) (by omega) (next_releasefail hs (by rw [e1, h1]))
    refine ⟨n, Nat.le_refl _, fun k hk hp => ?_⟩
    obtain ⟨m', hm', hs, e1, -⟩ := T_moves hv hf hR .S hk (by rw [hp]; rfl) (by rw [hp]; simp)
    rcases next_try hs (by rw [e1, hp]) with h | ⟨h, -⟩ | ⟨h, -⟩
    · exact fin _ (by omega) h
    · exact chk _ (by omega) h
    · exact scn _ (by omega) h
  · -- no View in the way: nobody scans, graceBusy goes free, and a try would take it
    obtain ⟨m1, hm1, hfree⟩ := T_free hv hf hR hV
    refine ⟨m1, hm1, fun k hk hp => ?_⟩
    obtain ⟨m', hm', hs, e1, -⟩ := T_moves hv hf hR .S (m := k) (by omega) (by rw [hp]; rfl)
      (by rw [hp]; simp)
    rcases next_try hs (by rw [e1, hp]) with h | ⟨-, hb⟩ | ⟨h, -⟩
    · exact fin _ (by omega) h
    · exact hb (hfree m' (by omega))
    · exact T_noScan_of hv hf hR hV .S (by omega) h

/-- S returns. -/
theorem T_S_returns : ∃ k, sTerm (b k) = true := by
  apply Classical.byContradiction; intro hne
  have hQ : ∀ k, sTerm (b k) = false := by
    intro k; cases h : sTerm (b k)
    · rfl
    · exact absurd ⟨k, h⟩ hne
  obtain ⟨m0, hm0, hno⟩ := T_S_noTry hv hf hR hQ
  obtain ⟨m, hm, hbl⟩ := B_forever hv hf hR (w := .S) hQ hm0 hno
  exact T_S_unblocked hv hf hR hQ (by omega) hbl

end ends2


theorem settled_mono {b : Nat → St P} {n n' : Nat} (h : Settled b n) (hn : n ≤ n') : Settled b n' :=
  ⟨fun m hm => h.ws m (by omega), fun m hm => h.epoch m (by omega),
   fun m hm => h.doneE m (by omega), fun m hm => h.tout m (by omega),
   fun m hm => h.frozen m (by omega)⟩

theorem term_stays_b {b : Nat → St P} (hv : Valid b) (w : Who) {k : Nat}
    (h : ((b k).wpc w).term = true) : ∀ j, k ≤ j → ((b j).wpc w).term = true := by
  intro j hj
  obtain ⟨i, rfl⟩ : ∃ i, j = k + i := ⟨j - k, by omega⟩
  clear hj; induction i with
  | zero => exact h
  | succ i ih =>
    rw [show k + (i + 1) = k + i + 1 by omega]
    rcases hv.2 (k + i) with ⟨l, hl⟩ | he
    · exact term_stays hl ih
    · rw [he]; exact ih

/-- F returns, once S has. -/
theorem T_F_returns {b : Nat → St P} (hv : Valid b) (hf : Fair b) {n : Nat} (hR : Rest b n)
    {kS : Nat} (hS : sTerm (b kS) = true) : ∃ k, ((b k).wpc .F).term = true := by
  apply Classical.byContradiction; intro hne
  have hT : ∀ k, ((b k).wpc .F).term = false := by
    intro k; cases h : ((b k).wpc .F).term
    · rfl
    · exact absurd ⟨k, h⟩ hne
  let n' := max n kS
  have hR' : Rest b n' := rest hv hf (settled_mono hR.settled (Nat.le_max_left _ _))
  have sT : ∀ k, n' ≤ k → sTerm (b k) = true := fun k hk => sTerm_stays hv hS k (by omega)
  have kept : (∀ k, sTerm (b k) = false) → False := fun h => by
    have := h n'; rw [sT n' (Nat.le_refl _)] at this; cases this
  have noScan : ∀ x k, n' ≤ k → (b k).wpc x ≠ .scan :=
    fun x k hk e => kept (T_scanView hv hf hR' x hk e).1
  have noTry : ∀ k, n' ≤ k → (b k).wpc .F ≠ .try_ := by
    intro k hk hp
    obtain ⟨m', hm', hs, e1, -⟩ := T_moves hv hf hR' .F hk (by rw [hp]; rfl) (by rw [hp]; simp)
    rcases next_try hs (by rw [e1, hp]) with h | ⟨-, hb⟩ | ⟨h, -⟩
    · obtain ⟨m'', -, hs', e1', -⟩ := T_moves hv hf hR' .F (m := m' + 1) (by omega)
        (by rw [h]; rfl) (by rw [h]; simp)
      have := next_finish hs' (by rw [e1', h]); rw [hT] at this; cases this
    · apply hb
      have hi := (T_inv hv hf hR' m').1
      cases e : (b m').busy with
      | none => rfl
      | some hh =>
        exfalso
        cases hh with
        | w x =>
          have hx := (hi.busy_w x).1 e
          cases x
          · rw [e1, hp] at hx; cases hx
          · have := sT m' (by omega); simp [sTerm] at this
            revert hx this; cases (b m').wpc .S <;> simp [WPc.holds, WPc.term]
        | A => have := hi.busy_a.1 e; rw [hR'.apc m' (by omega)] at this; simp at this
    · exact noScan .F _ (by omega) h
  obtain ⟨m, hm, hbl⟩ := B_forever hv hf hR' (w := .F) hT (Nat.le_refl n') noTry
  obtain ⟨hb, ho⟩ := hbl m (Nat.le_refl _)
  have hn := (T_inv hv hf hR' m).2.nlw .F
  cases hres : (b m).wres .F with
  | scan =>
    rcases hn.cnt ho (Or.inr (Or.inr ⟨Or.inr hb, hres⟩)) with hp | hc
    · exact T_noPendR hv hf hR' hm hp
    · exact kept (T_cnt hv hf hR' .F hm hc).2
  | busy =>
    obtain ⟨-, hsp⟩ := hn.busy ho hb hres
    rcases hsp with ⟨x, hx⟩ | ha
    · cases x with
      | F => rw [hb] at hx; simp [WPc.holds] at hx
      | S =>
        have := sT m hm; simp [sTerm] at this
        revert hx this; cases (b m).wpc .S <;> simp [WPc.holds, WPc.term]
    · exact ha (hR'.apc m hm)

/-! ## `WaitersReturn` -/

/-- `WaitersReturn`, for every behavior of `Spec`: each waiter, F and S,
returns, and stays returned. -/
theorem waiters_return {b : Nat → St P} (hv : Valid b) (hf : Fair b) (w : Who) (m : Nat) :
    ∃ k, m ≤ k ∧ ((b k).wpc w).term = true := by
  obtain ⟨n, hS⟩ := settles hv
  have hR := rest hv hf hS
  obtain ⟨kS, hkS⟩ := T_S_returns hv hf hR
  have ⟨k, hk⟩ : ∃ k, ((b k).wpc w).term = true := by
    cases w
    · exact T_F_returns hv hf hR hkS
    · exact ⟨kS, hkS⟩
  exact ⟨max m k, Nat.le_max_left _ _, term_stays_b hv w hk _ (Nat.le_max_right _ _)⟩

end NewLocking.GraceWake
