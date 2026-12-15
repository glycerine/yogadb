/-
The grace-period wait of `formal/tla/GraceWake.tla` (MVCC.md 4.7; mvcc.go
graceWait, graceWaitReads; wake.go), as configured by `GraceWake_free.cfg`:
every wake source on, a broadcast wake, the generation taken before the try,
a View counted before it registers, S waiting for a View only until its
timer runs out, and the two waiters free to wait at once (`Coupled = FALSE`,
so r1's WriteTx never waits: `TCount`, `TWake` and `TAdmit` are never
enabled, and F never yields).

TLC checks that config for two readers (one a View), two stripes, one round
each and one run of advanceGrace. Here every number is a parameter: any
number of readers, any subset of them Views, any number of stripes, rounds
and runs. Two waiters, F and S, as in the config.

Proved:

* `grace_safe` (`GraceSafe`): a waiter is done only once every reader
  registered up to e0 has left.
* `waiters_return` (`WaitersReturn`), in `GraceWakeLive.lean`: under the
  spec's weak fairness, F and S each return.

Core Lean only, no Mathlib, no `sorry`.
-/
namespace NewLocking.GraceWake

set_option linter.unusedSectionVars false

/-! ## The model -/

/-- A reader's step (`rpc`). `vlate` is never reached (ViewCountFirst). -/
inductive RPc | idle | vinc | inc | recheck | inn | retrydec | retrywake | retryv | ldec | lwake
  deriving DecidableEq, Repr

/-- A waiter's step (`wpc`). `yield` is never reached (nothing awaits flushMu). -/
inductive WPc | start | prep | try_ | scan | flip | release | releasefail | swapdone | swapfail
  | check | missed | busyagain | block | finish | done | gaveup
  deriving DecidableEq, Repr

/-- The two waiters: F, the flusher, and S (graceWaitReads). -/
inductive Who | F | S
  deriving DecidableEq, Repr

/-- Who holds graceBusy. -/
inductive Holder | w (x : Who) | A
  deriving DecidableEq, Repr

inductive APc | idle | held | release | swap
  deriving DecidableEq, Repr

inductive Tout | none | armed | out
  deriving DecidableEq, Repr

inductive WRes | scan | busy
  deriving DecidableEq, Repr

/-- The generation a waiter took (`wk`). -/
inductive Gen | none | opened | closed
  deriving DecidableEq, Repr

/-- The constants: `nr` readers, `ns` stripes. -/
structure Params where
  nr : Nat
  ns : Nat
  isView : Fin nr → Bool
  maxRounds : Nat
  maxAdv : Nat

variable {P : Params}

/-- The state. Counters are indexed by parity, `0` or `1`; `frozen` is
`e0 # -1`. -/
structure St (P : Params) where
  epoch : Nat
  doneE : Nat
  graceOn : Bool
  busy : Option Holder
  missed : Bool
  rc : Fin P.ns → Nat → Nat
  views : Nat → Nat
  frozen : Bool
  e0 : Nat
  rpc : Fin P.nr → RPc
  rep : Fin P.nr → Nat
  rst : Fin P.nr → Fin P.ns
  rounds : Fin P.nr → Nat
  wpc : Who → WPc
  /-- The stripes still to read are those numbered `wscan w` and up. -/
  wscan : Who → Nat
  wpar : Who → Nat
  wres : Who → WRes
  waiters : Nat
  wk : Who → Gen
  tout : Tout
  apc : APc
  aruns : Nat

/-- `f` with `a` mapped to `b`. -/
def set {α β : Type} [DecidableEq α] (f : α → β) (a : α) (b : β) : α → β :=
  fun x => if x = a then b else f x

@[simp] theorem set_same {α β : Type} [DecidableEq α] (f : α → β) (a : α) (b : β) :
    set f a b a = b := by simp [set]

theorem set_ne {α β : Type} [DecidableEq α] (f : α → β) {a x : α} (b : β)
    (h : x ≠ a) : set f a b x = f x := by simp [set, h]

/-- A counter `c` (by parity) with parity `p % 2` changed by `f`. -/
def bump (c : Nat → Nat) (p : Nat) (f : Nat → Nat) : Nat → Nat :=
  fun q => if q = p % 2 then f (c q) else c q

/-- `rc` with stripe `s`, parity `p % 2` changed by `f`. -/
def bumpRC (rc : Fin P.ns → Nat → Nat) (s : Fin P.ns) (p : Nat) (f : Nat → Nat) :
    Fin P.ns → Nat → Nat :=
  fun t q => if t = s ∧ q = p % 2 then f (rc t q) else rc t q

/-- The counter reader `r` counts itself in. -/
def RCv (s : St P) (r : Fin P.nr) : Nat := s.rc (s.rst r) (s.rep r % 2)

/-- `Wake`: close every open generation, if anyone waits. -/
def wake (s : St P) : Who → Gen :=
  if s.waiters > 0 then fun w => if s.wk w = .opened then .closed else s.wk w else s.wk

def wakeIf (c : Bool) (s : St P) : Who → Gen := if c then wake s else s.wk

/-- `Term`: a waiter that has returned. -/
def WPc.term : WPc → Bool
  | .done | .gaveup => true
  | _ => false

/-- `STerm`: S has returned. -/
def sTerm (s : St P) : Bool := (s.wpc .S).term

def oldPar (s : St P) : Nat := (s.epoch + 1) % 2

def drained (s : St P) : Prop := ∀ t : Fin P.ns, s.rc t (oldPar s) = 0

instance (s : St P) : Decidable (drained s) := by unfold drained; infer_instance

/-- `ViewInWay`. -/
def viewInWay (s : St P) : Prop :=
  s.views (s.e0 % 2) ≠ 0 ∨ (s.epoch = s.e0 ∧ s.views ((s.e0 + 1) % 2) ≠ 0)

def sView (s : St P) (w : Who) : Prop := w = .S ∧ viewInWay s

instance (s : St P) (w : Who) : Decidable (sView s w) := by
  unfold sView viewInWay; infer_instance

/-- `SwapMissed`: the new `missed` and the new generations. -/
def swapMissed (s : St P) : Bool × (Who → Gen) :=
  if s.missed then (false, wake s) else (s.missed, s.wk)

/-- The labels of the steps: the fairness groups of `Fair`, and the steps
that are not fair (`rstart`, `astart`). -/
inductive Lbl (P : Params) | rstart (r : Fin P.nr) | rs (r : Fin P.nr) | ws (w : Who)
  | freeze | astart | as | stimeout

open RPc WPc in
/-- `Next`, one constructor per action, labelled by its fairness group. -/
inductive Step : Lbl P → St P → St P → Prop
  | rStart (s : St P) (r : Fin P.nr) (t : Fin P.ns) :
      s.rpc r = idle → s.rounds r < P.maxRounds →
      Step (.rstart r) s { s with
        rst := set s.rst r t, rep := set s.rep r s.epoch,
        rounds := set s.rounds r (s.rounds r + 1),
        rpc := set s.rpc r (if P.isView r then vinc else inc) }
  | rVInc (s : St P) (r : Fin P.nr) : s.rpc r = vinc →
      Step (.rs r) s { s with
        views := bump s.views (s.rep r) (· + 1), rpc := set s.rpc r inc }
  | rInc (s : St P) (r : Fin P.nr) : s.rpc r = inc →
      Step (.rs r) s { s with
        rc := bumpRC s.rc (s.rst r) (s.rep r) (· + 1),
        rpc := set s.rpc r recheck }
  | rRecheck (s : St P) (r : Fin P.nr) : s.rpc r = recheck →
      Step (.rs r) s { s with
        rpc := set s.rpc r (if s.epoch ≠ s.rep r then retrydec else inn) }
  | rRetryDec (s : St P) (r : Fin P.nr) : s.rpc r = retrydec →
      Step (.rs r) s { s with
        rc := bumpRC s.rc (s.rst r) (s.rep r) (· - 1),
        rpc := set s.rpc r (if RCv s r = 1 then retrywake else retryv) }
  | rRetryWake (s : St P) (r : Fin P.nr) : s.rpc r = retrywake →
      Step (.rs r) s { s with
        wk := wake s, rpc := set s.rpc r retryv }
  | rRetryV (s : St P) (r : Fin P.nr) : s.rpc r = retryv →
      Step (.rs r) s { s with
        views := if P.isView r then bump s.views (s.rep r) (· - 1) else s.views,
        rounds := set s.rounds r (s.rounds r - 1), rpc := set s.rpc r idle }
  | rLeaveV (s : St P) (r : Fin P.nr) : s.rpc r = inn → P.isView r = true → sTerm s = true →
      Step (.rs r) s { s with
        views := bump s.views (s.rep r) (· - 1), rpc := set s.rpc r ldec }
  | rLeave (s : St P) (r : Fin P.nr) :
      (s.rpc r = inn ∧ P.isView r = false) ∨ s.rpc r = ldec →
      Step (.rs r) s { s with
        rc := bumpRC s.rc (s.rst r) (s.rep r) (· - 1),
        rpc := set s.rpc r (if RCv s r = 1 then lwake else idle) }
  | rLwake (s : St P) (r : Fin P.nr) : s.rpc r = lwake →
      Step (.rs r) s { s with
        wk := wakeIf (s.epoch ≠ s.rep r) s, rpc := set s.rpc r idle }
  | freeze (s : St P) : s.frozen = false →
      Step .freeze s { s with
        frozen := true, e0 := s.epoch }
  | aStart (s : St P) : s.apc = .idle → s.busy = none → s.aruns < P.maxAdv →
      Step .astart s { s with
        busy := some .A, apc := .held, aruns := s.aruns + 1 }
  | aWorkWait (s : St P) : s.apc = .held → s.graceOn = true → ¬ drained s →
      Step .as s { s with
        apc := .release }
  | aWorkFlip (s : St P) : s.apc = .held → (s.graceOn = true → drained s) →
      Step .as s { s with
        doneE := if s.graceOn then s.epoch else s.doneE,
        epoch := s.epoch + 1, graceOn := true, apc := .release }
  | aWorkStop (s : St P) : s.apc = .held → (s.graceOn = true → drained s) →
      Step .as s { s with
        doneE := if s.graceOn then s.epoch else s.doneE,
        graceOn := false, apc := .release }
  | aRelease (s : St P) : s.apc = .release →
      Step .as s { s with
        busy := none, apc := .swap }
  | aSwap (s : St P) : s.apc = .swap →
      Step .as s { s with
        missed := (swapMissed s).1, wk := (swapMissed s).2, apc := .idle }
  | wStart (s : St P) (w : Who) : s.wpc w = start → s.frozen = true →
      Step (.ws w) s { s with
        waiters := s.waiters + 1, wpc := set s.wpc w prep }
  | wPrep (s : St P) (w : Who) : s.wpc w = prep →
      Step (.ws w) s { s with
        wk := set s.wk w .opened, wpc := set s.wpc w try_ }
  | wTryDone (s : St P) (w : Who) : s.wpc w = try_ → s.doneE > s.e0 →
      Step (.ws w) s { s with
        wpc := set s.wpc w finish }
  | wTryBusy (s : St P) (w : Who) : s.wpc w = try_ → s.doneE ≤ s.e0 → s.busy ≠ none →
      Step (.ws w) s { s with
        wpc := set s.wpc w check, wres := set s.wres w .busy }
  | wTryTake (s : St P) (w : Who) : s.wpc w = try_ → s.doneE ≤ s.e0 → s.busy = none →
      Step (.ws w) s { s with
        busy := some (.w w),
        epoch := if s.graceOn then s.epoch else s.epoch + 1, graceOn := true,
        wpar := set s.wpar w ((if s.graceOn then s.epoch + 1 else s.epoch) % 2),
        wscan := set s.wscan w 0, wres := set s.wres w .scan, wpc := set s.wpc w scan }
  | wScanEnd (s : St P) (w : Who) : s.wpc w = scan → s.wscan w ≥ P.ns →
      Step (.ws w) s { s with
        graceOn := false, doneE := s.epoch,
        wpc := set s.wpc w (if s.epoch > s.e0 then release else WPc.flip) }
  | wScanFail (s : St P) (w : Who) (h : s.wscan w < P.ns) : s.wpc w = scan →
      s.rc ⟨s.wscan w, h⟩ (s.wpar w) ≠ 0 →
      Step (.ws w) s { s with
        wpc := set s.wpc w releasefail }
  | wScanNext (s : St P) (w : Who) (h : s.wscan w < P.ns) : s.wpc w = scan →
      s.rc ⟨s.wscan w, h⟩ (s.wpar w) = 0 →
      Step (.ws w) s { s with
        wscan := set s.wscan w (s.wscan w + 1) }
  | wFlip (s : St P) (w : Who) : s.wpc w = WPc.flip →
      Step (.ws w) s { s with
        epoch := s.epoch + 1, graceOn := true,
        wpar := set s.wpar w (s.epoch % 2), wscan := set s.wscan w 0, wpc := set s.wpc w scan }
  | wRelease (s : St P) (w : Who) : s.wpc w = release ∨ s.wpc w = releasefail →
      Step (.ws w) s { s with
        busy := none,
        wpc := set s.wpc w (if s.wpc w = release then swapdone else swapfail) }
  | wSwap (s : St P) (w : Who) : s.wpc w = swapdone ∨ s.wpc w = swapfail →
      Step (.ws w) s { s with
        missed := (swapMissed s).1, wk := (swapMissed s).2,
        wpc := set s.wpc w (if s.wpc w = swapdone then finish else check) }
  | wCheckGiveUp (s : St P) (w : Who) : s.wpc w = check → sView s w → s.tout = .out →
      Step (.ws w) s { s with
        wpc := set s.wpc w gaveup, waiters := s.waiters - 1 }
  | wCheckWait (s : St P) (w : Who) : s.wpc w = check → ¬ (sView s w ∧ s.tout = .out) →
      Step (.ws w) s { s with
        wpc := set s.wpc w (if s.wres w = .busy then missed else block),
        tout := if sView s w ∧ s.tout = .none then .armed else s.tout }
  | sTimeout (s : St P) : s.tout = .armed → (s.wpc .S).term = false →
      Step .stimeout s { s with
        tout := .out, wk := wake s }
  | wMissed (s : St P) (w : Who) : s.wpc w = missed →
      Step (.ws w) s { s with
        missed := true, wpc := set s.wpc w busyagain }
  | wBusyAgain (s : St P) (w : Who) : s.wpc w = busyagain →
      Step (.ws w) s { s with
        wpc := set s.wpc w (if s.busy = none then try_ else block) }
  | wBlock (s : St P) (w : Who) : s.wpc w = block → s.wk w = .closed →
      Step (.ws w) s { s with
        wpc := set s.wpc w prep }
  | wFinish (s : St P) (w : Who) : s.wpc w = finish →
      Step (.ws w) s { s with
        waiters := s.waiters - 1, wpc := set s.wpc w done }

/-- `Init`. The stripe a reader starts on is any (`CHOOSE`). -/
def Init (s : St P) : Prop :=
  s.epoch = 0 ∧ s.doneE = 0 ∧ s.graceOn = false ∧ s.busy = none ∧ s.missed = false ∧
  (∀ t q, s.rc t q = 0) ∧ (∀ q, s.views q = 0) ∧ s.frozen = false ∧
  (∀ r, s.rpc r = .idle) ∧ (∀ r, s.rep r = 0) ∧ (∀ r, s.rounds r = 0) ∧
  (∀ w, s.wpc w = .start) ∧ (∀ w, s.wk w = .none) ∧ (∀ w, s.wpar w = 0) ∧
  (∀ w, s.wres w = .scan) ∧ s.waiters = 0 ∧ s.tout = .none ∧ s.apc = .idle ∧ s.aruns = 0

def Next (s s' : St P) : Prop := ∃ l, Step l s s'

/-- Reachable states. -/
inductive Reach : St P → Prop
  | init (s : St P) : Init s → Reach s
  | step (s s' : St P) (l : Lbl P) : Reach s → Step l s s' → Reach s'

/-! ## Counting readers -/

/-- How many of the `n` readers satisfy `f`. -/
def cnt {n : Nat} (f : Fin n → Bool) : Nat := (List.finRange n).countP f

theorem countP_update {α : Type} [DecidableEq α] (f g : α → Bool) (r : α)
    (h : ∀ x, x ≠ r → f x = g x) (l : List α) :
    l.countP g + (if f r then l.count r else 0) = l.countP f + (if g r then l.count r else 0) := by
  induction l with
  | nil => simp
  | cons a l ih =>
    simp only [List.countP_cons, List.count_cons]
    by_cases ha : a = r
    · subst ha
      cases hf : f a <;> cases hg : g a <;> simp_all <;> omega
    · have := h a ha
      have hb : (a == r) = false := by simp [ha]
      simp only [hb, this]
      cases hf : f r <;> cases hg : g r <;> simp_all <;> omega

/-- Changing one reader's predicate changes the count by at most one. -/
theorem cnt_update {n : Nat} (f g : Fin n → Bool) (r : Fin n)
    (h : ∀ x, x ≠ r → f x = g x) :
    cnt g + (if f r then 1 else 0) = cnt f + (if g r then 1 else 0) := by
  have := countP_update f g r h (List.finRange n)
  have hc : (List.finRange n).count r = 1 := by
    rw [List.Nodup.count (List.nodup_finRange n)]; simp [List.mem_finRange]
  unfold cnt; rw [hc] at this; exact this

theorem cnt_ext {n : Nat} (f g : Fin n → Bool) (h : ∀ x, f x = g x) : cnt f = cnt g := by
  have : f = g := funext h
  subst this; rfl

theorem cnt_pos {n : Nat} (f : Fin n → Bool) (r : Fin n) (h : f r = true) : 0 < cnt f := by
  unfold cnt; rw [List.countP_pos_iff]; exact ⟨r, List.mem_finRange r, h⟩

theorem cnt_zero {n : Nat} (f : Fin n → Bool) (h : cnt f = 0) (r : Fin n) : f r = false := by
  unfold cnt at h; rw [List.countP_eq_zero] at h
  have := h r (List.mem_finRange r); simpa using this

theorem cnt_le {n : Nat} (f : Fin n → Bool) : cnt f ≤ n := by
  unfold cnt; have := @List.countP_le_length _ f (List.finRange n)
  simpa [List.length_finRange] using this

/-! ## Safety -/

/-- The steps at which a reader is counted in `rc`. -/
def RPc.inRC : RPc → Bool
  | .recheck | .inn | .retrydec | .ldec => true
  | _ => false

/-- The steps at which a View is counted in `views`. -/
def RPc.inViews : RPc → Bool
  | .inc | .recheck | .inn | .retrydec | .retrywake | .retryv => true
  | _ => false

/-- Registered: past its re-check (`Counted` in the spec). -/
def RPc.reg : RPc → Bool
  | .inn | .ldec => true
  | _ => false

/-- Holding graceBusy. -/
def WPc.holds : WPc → Bool
  | .scan | .flip | .release | .releasefail => true
  | _ => false

def rcPred (s : St P) (t : Fin P.ns) (q : Nat) (x : Fin P.nr) : Bool :=
  (s.rpc x).inRC && s.rst x == t && s.rep x % 2 == q

def vPred (s : St P) (q : Nat) (x : Fin P.nr) : Bool :=
  P.isView x && (s.rpc x).inViews && s.rep x % 2 == q

/-- Stripe `i` holds no registered reader of an earlier epoch. -/
def clean (s : St P) (i : Nat) : Prop :=
  ∀ r, (s.rst r).val = i → (s.rpc r).reg = true → s.rep r = s.epoch

/-- The inductive invariant for safety. -/
structure Inv (s : St P) : Prop where
  rc_cnt : ∀ t q, s.rc t q = cnt (rcPred s t q)
  views_cnt : ∀ q, s.views q = cnt (vPred s q)
  grace_off : s.graceOn = false → s.doneE = s.epoch
  grace_on : s.graceOn = true → s.doneE + 1 = s.epoch
  rep_le : ∀ r, s.rep r ≤ s.epoch
  reg_rep : ∀ r, (s.rpc r).reg = true → s.doneE ≤ s.rep r
  busy_w : ∀ w, s.busy = some (.w w) ↔ (s.wpc w).holds = true
  busy_a : s.busy = some .A ↔ (s.apc = .held ∨ s.apc = .release)
  scan_on : ∀ w, s.wpc w = .scan → s.graceOn = true ∧ s.wpar w = (s.epoch + 1) % 2
  scan_clean : ∀ w, s.wpc w = .scan → ∀ i, i < s.wscan w → clean s i
  flip_off : ∀ w, s.wpc w = .flip → s.graceOn = false ∧ s.epoch ≤ s.e0
  done_e0 : ∀ w, (s.wpc w = .release ∨ s.wpc w = .swapdone ∨ s.wpc w = .finish ∨
      s.wpc w = .done) → s.e0 < s.doneE
  started : ∀ w, s.wpc w ≠ .start → s.frozen = true
  e0_le : s.frozen = true → s.e0 ≤ s.epoch
  vinc_view : ∀ r, s.rpc r = .vinc → P.isView r = true

theorem inv_init (s : St P) (h : Init s) : Inv s := by
  obtain ⟨he, hd, hg, hb, hm, hrc, hv, hf, hrpc, hrep, hr, hw, hk, hp, hres, hwt, ht, ha, har⟩ := h
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
  · intro t q; rw [hrc]; symm
    unfold cnt; rw [List.countP_eq_zero]; intro x _; simp [rcPred, hrpc, RPc.inRC]
  · intro q; rw [hv]; symm
    unfold cnt; rw [List.countP_eq_zero]; intro x _; simp [vPred, hrpc, RPc.inViews]
  · intro _; rw [hd, he]
  · intro h'; rw [hg] at h'; cases h'
  · intro r; rw [hrep, he]; exact Nat.le_refl _
  · intro r h'; rw [hrpc] at h'; cases h'
  · intro w; rw [hb, hw]; simp [WPc.holds]
  · rw [hb, ha]; simp
  · intro w h'; rw [hw] at h'; cases h'
  · intro w h'; rw [hw] at h'; cases h'
  · intro w h'; rw [hw] at h'; cases h'
  · intro w h'; rcases h' with h' | h' | h' | h' <;> rw [hw] at h' <;> cases h'
  · intro w h'; exact absurd (hw w) h'
  · intro h'; rw [hf] at h'; cases h'
  · intro r h'; rw [hrpc] at h'; cases h'

/-- A step that changes reader `r` only, as `rc` sees it, keeps `rc_cnt`
if it changes `rc` as `r`'s membership changed. -/
theorem rc_upd {s s' : St P} (h : Inv s) (r : Fin P.nr)
    (hx : ∀ x, x ≠ r → s'.rpc x = s.rpc x ∧ s'.rst x = s.rst x ∧ s'.rep x = s.rep x)
    (hrc : ∀ t q, s'.rc t q + (if rcPred s t q r then 1 else 0) =
      s.rc t q + (if rcPred s' t q r then 1 else 0)) :
    ∀ t q, s'.rc t q = cnt (rcPred s' t q) := by
  intro t q
  have hu := cnt_update (rcPred s t q) (rcPred s' t q) r (by
    intro x hxr; obtain ⟨a, b, c⟩ := hx x hxr; simp [rcPred, a, b, c])
  have := hrc t q; rw [h.rc_cnt t q] at this; omega

theorem views_upd {s s' : St P} (h : Inv s) (r : Fin P.nr)
    (hx : ∀ x, x ≠ r → s'.rpc x = s.rpc x ∧ s'.rep x = s.rep x)
    (hv : ∀ q, s'.views q + (if vPred s q r then 1 else 0) =
      s.views q + (if vPred s' q r then 1 else 0)) :
    ∀ q, s'.views q = cnt (vPred s' q) := by
  intro q
  have hu := cnt_update (vPred s q) (vPred s' q) r (by
    intro x hxr; obtain ⟨a, b⟩ := hx x hxr; simp [vPred, a, b])
  have := hv q; rw [h.views_cnt q] at this; omega

theorem rc_same {s s' : St P} (h : Inv s) (h1 : s'.rc = s.rc) (h2 : s'.rpc = s.rpc)
    (h3 : s'.rst = s.rst) (h4 : s'.rep = s.rep) : ∀ t q, s'.rc t q = cnt (rcPred s' t q) := by
  intro t q; rw [h1, h.rc_cnt t q]; apply cnt_ext; intro x; simp [rcPred, h2, h3, h4]

theorem views_same {s s' : St P} (h : Inv s) (h1 : s'.views = s.views) (h2 : s'.rpc = s.rpc)
    (h4 : s'.rep = s.rep) : ∀ q, s'.views q = cnt (vPred s' q) := by
  intro q; rw [h1, h.views_cnt q]; apply cnt_ext; intro x; simp [vPred, h2, h4]

theorem step_rc {l : Lbl P} {s s' : St P} (h : Inv s) (hs : Step l s s') :
    ∀ t q, s'.rc t q = cnt (rcPred s' t q) := by
  cases hs with
  | rStart _ r t' hi _ =>
    apply rc_upd h r
    · intro x hx; simp [set_ne _ _ hx]
    · intro t q; cases P.isView r <;> simp [rcPred, hi, RPc.inRC]
  | rInc _ r hi =>
    apply rc_upd h r
    · intro x hx; simp [set_ne _ _ hx]
    · intro t q; simp only [rcPred, hi, set_same, bumpRC, RPc.inRC]
      by_cases ht : t = s.rst r <;> by_cases hq : q = s.rep r % 2 <;> simp [ht, hq] <;>
        first | omega | (intro h; omega) | skip
  | rRetryDec _ r hi =>
    have hg : (if RCv s r = 1 then RPc.retrywake else RPc.retryv).inRC = false := by
      split <;> rfl
    apply rc_upd h r
    · intro x hx; simp [set_ne _ _ hx]
    · intro t q; simp only [rcPred, hi, set_same, bumpRC, hg]
      have hpos : 0 < s.rc (s.rst r) (s.rep r % 2) := by
        rw [h.rc_cnt]; exact cnt_pos _ r (by simp [rcPred, hi, RPc.inRC])
      by_cases ht : t = s.rst r <;> by_cases hq : q = s.rep r % 2 <;>
        simp [ht, hq, RPc.inRC] <;> first | omega | (intro; omega) | skip
  | rLeave _ r hi =>
    have hin : (s.rpc r).inRC = true := by
      rcases hi with ⟨a, _⟩ | a <;> rw [a] <;> rfl
    have hg : (if RCv s r = 1 then RPc.lwake else RPc.idle).inRC = false := by
      split <;> rfl
    apply rc_upd h r
    · intro x hx; simp [set_ne _ _ hx]
    · intro t q; simp only [rcPred, hin, set_same, bumpRC, hg]
      have hpos : 0 < s.rc (s.rst r) (s.rep r % 2) := by
        rw [h.rc_cnt]; exact cnt_pos _ r (by simp [rcPred, hin])
      by_cases ht : t = s.rst r <;> by_cases hq : q = s.rep r % 2 <;>
        simp [ht, hq] <;> first | omega | (intro; omega) | skip
  | rRecheck _ r hi =>
    apply rc_upd h r
    · intro x hx; simp [set_ne _ _ hx]
    · have hg : (if s.epoch ≠ s.rep r then RPc.retrydec else RPc.inn).inRC = true := by
        split <;> rfl
      intro t q; simp only [rcPred, hi, set_same, hg]; simp [RPc.inRC]
  | rVInc _ r hi | rRetryWake _ r hi | rRetryV _ r hi | rLwake _ r hi =>
    apply rc_upd h r
    · intro x hx; simp [set_ne _ _ hx]
    · intro t q; simp [rcPred, hi, RPc.inRC]
  | rLeaveV _ r hi _ _ =>
    apply rc_upd h r
    · intro x hx; simp [set_ne _ _ hx]
    · intro t q; simp [rcPred, hi, RPc.inRC]
  | _ => exact rc_same h rfl rfl rfl rfl

theorem step_views {l : Lbl P} {s s' : St P} (h : Inv s) (hs : Step l s s') :
    ∀ q, s'.views q = cnt (vPred s' q) := by
  cases hs with
  | rStart _ r t' hi _ =>
    apply views_upd h r
    · intro x hx; simp [set_ne _ _ hx]
    · intro q; cases hv : P.isView r <;> simp [vPred, hi, hv, RPc.inViews]
  | rVInc _ r hi =>
    have hv := h.vinc_view r hi
    apply views_upd h r
    · intro x hx; simp [set_ne _ _ hx]
    · intro q; simp only [vPred, hi, set_same, bump, hv]
      by_cases hq : q = s.rep r % 2 <;> simp [hq, RPc.inViews] <;> omega
  | rRetryV _ r hi =>
    apply views_upd h r
    · intro x hx; simp [set_ne _ _ hx]
    · intro q
      cases hv : P.isView r
      · simp [vPred, hv]
      · have hpos : 0 < s.views (s.rep r % 2) := by
          rw [h.views_cnt]; exact cnt_pos _ r (by simp [vPred, hi, hv, RPc.inViews])
        simp only [vPred, hi, set_same, hv, ite_true]
        by_cases hq : q = s.rep r % 2 <;> simp [hq, bump, RPc.inViews] <;> omega
  | rLeaveV _ r hi hv _ =>
    apply views_upd h r
    · intro x hx; simp [set_ne _ _ hx]
    · intro q
      have hpos : 0 < s.views (s.rep r % 2) := by
        rw [h.views_cnt]; exact cnt_pos _ r (by simp [vPred, hi, hv, RPc.inViews])
      simp only [vPred, hi, set_same, bump, hv]
      by_cases hq : q = s.rep r % 2 <;> simp [hq, RPc.inViews] <;> omega
  | rRecheck _ r hi =>
    have hg : (if s.epoch ≠ s.rep r then RPc.retrydec else RPc.inn).inViews = true := by
      split <;> rfl
    apply views_upd h r
    · intro x hx; simp [set_ne _ _ hx]
    · intro q; simp only [vPred, hi, set_same, hg]; simp [RPc.inViews]
  | rRetryDec _ r hi =>
    have hg : (if RCv s r = 1 then RPc.retrywake else RPc.retryv).inViews = true := by
      split <;> rfl
    apply views_upd h r
    · intro x hx; simp [set_ne _ _ hx]
    · intro q; simp only [vPred, hi, set_same, hg]; simp [RPc.inViews]
  | rLeave _ r hi =>
    have hg : (if RCv s r = 1 then RPc.lwake else RPc.idle).inViews = false := by
      split <;> rfl
    apply views_upd h r
    · intro x hx; simp [set_ne _ _ hx]
    · intro q; simp only [vPred, set_same, hg]
      rcases hi with ⟨a, b⟩ | a
      · simp [a, b]
      · simp [a, RPc.inViews]
  | rInc _ r hi | rRetryWake _ r hi | rLwake _ r hi =>
    apply views_upd h r
    · intro x hx; simp [set_ne _ _ hx]
    · intro q; simp [vPred, hi, RPc.inViews]
  | _ => exact views_same h rfl rfl rfl

theorem Inv.doneE_le {s : St P} (h : Inv s) : s.doneE ≤ s.epoch := by
  cases hg : s.graceOn
  · rw [h.grace_off hg]; exact Nat.le_refl _
  · have := h.grace_on hg; omega

/-- With a grace period under way, a registered reader of an earlier epoch
is counted in the old parity. -/
theorem Inv.reg_old {s : St P} (h : Inv s) (hg : s.graceOn = true) (r : Fin P.nr)
    (hr : (s.rpc r).reg = true) (hne : s.rep r ≠ s.epoch) :
    0 < s.rc (s.rst r) (oldPar s) := by
  have h1 := h.grace_on hg; have h2 := h.reg_rep r hr; have h3 := h.rep_le r
  rw [h.rc_cnt]; apply cnt_pos _ r
  have hin : (s.rpc r).inRC = true := by
    revert hr; cases s.rpc r <;> simp [RPc.reg, RPc.inRC]
  simp only [rcPred, hin, oldPar, Bool.true_and, beq_self_eq_true, Bool.true_and, beq_iff_eq]
  omega

/-- After a drained grace period every registered reader is of this epoch. -/
theorem Inv.drained_reg {s : St P} (h : Inv s) (hg : s.graceOn = true) (hd : drained s)
    (r : Fin P.nr) (hr : (s.rpc r).reg = true) : s.rep r = s.epoch := by
  apply Classical.byContradiction; intro hne
  have := h.reg_old hg r hr hne; rw [hd (s.rst r)] at this; exact Nat.lt_irrefl _ this

theorem who_cases (w : Who) : w = .F ∨ w = .S := by cases w <;> simp

theorem holds_ite {c : Prop} [Decidable c] {a b : WPc} :
    (if c then a else b).holds = if c then a.holds else b.holds := by split <;> rfl

theorem reg_ite {c : Prop} [Decidable c] {a b : RPc} :
    (if c then a else b).reg = if c then a.reg else b.reg := by split <;> rfl

/-- A waiter's step changes only its own `wpc`. -/
theorem wpc_other {w w' : Who} {f : Who → WPc} {v : WPc} (h : w' ≠ w) : set f w v w' = f w' :=
  set_ne _ _ h

/-- A step that changes one reader's step, and of what `Inv` reads only
the counters besides, keeps `Inv`. -/
theorem inv_reader {s s' : St P} (h : Inv s) (r : Fin P.nr) (p : RPc)
    (hrc : ∀ t q, s'.rc t q = cnt (rcPred s' t q)) (hv : ∀ q, s'.views q = cnt (vPred s' q))
    (a1 : s'.graceOn = s.graceOn) (a2 : s'.doneE = s.doneE) (a3 : s'.epoch = s.epoch)
    (a4 : s'.rep = s.rep) (a5 : s'.rst = s.rst) (a6 : s'.busy = s.busy) (a7 : s'.apc = s.apc)
    (a8 : s'.wpc = s.wpc) (a9 : s'.wpar = s.wpar) (a10 : s'.wscan = s.wscan)
    (a11 : s'.e0 = s.e0) (a12 : s'.frozen = s.frozen) (hr : s'.rpc = set s.rpc r p)
    (hreg : p.reg = true → (s.rpc r).reg = true) (hvinc : p = .vinc → P.isView r = true) :
    Inv s' := by
  have reg' : ∀ x, (s'.rpc x).reg = true → (s.rpc x).reg = true := by
    intro x hx; rw [hr] at hx; by_cases hxr : x = r
    · subst hxr; rw [set_same] at hx; exact hreg hx
    · rwa [set_ne _ _ hxr] at hx
  refine ⟨hrc, hv, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
  · rw [a1, a2, a3]; exact h.grace_off
  · rw [a1, a2, a3]; exact h.grace_on
  · rw [a4, a3]; exact h.rep_le
  · intro x hx; rw [a2, a4]; exact h.reg_rep x (reg' x hx)
  · rw [a6, a8]; exact h.busy_w
  · rw [a6, a7]; exact h.busy_a
  · rw [a8, a1, a9, a3]; exact h.scan_on
  · intro w hw i hi x hx hreg'; rw [a8] at hw; rw [a10] at hi
    rw [a5] at hx; rw [a4, a3]; exact h.scan_clean w hw i hi x hx (reg' x hreg')
  · rw [a8, a1, a3, a11]; exact h.flip_off
  · rw [a8, a11, a2]; exact h.done_e0
  · rw [a8, a12]; exact h.started
  · rw [a12, a11, a3]; exact h.e0_le
  · intro x hx; rw [hr] at hx; by_cases hxr : x = r
    · subst hxr; rw [set_same] at hx; exact hvinc hx
    · rw [set_ne _ _ hxr] at hx; exact h.vinc_view x hx

/-- A step that changes one waiter's step to one not holding graceBusy,
from one not holding it, and of what `Inv` reads nothing else, keeps
`Inv`. -/
theorem inv_waiter {s s' : St P} (h : Inv s) (w : Who) (p : WPc)
    (hrc : ∀ t q, s'.rc t q = cnt (rcPred s' t q)) (hv : ∀ q, s'.views q = cnt (vPred s' q))
    (a1 : s'.graceOn = s.graceOn) (a2 : s'.doneE = s.doneE) (a3 : s'.epoch = s.epoch)
    (a4 : s'.rep = s.rep) (a5 : s'.rst = s.rst) (a6 : s'.busy = s.busy) (a7 : s'.apc = s.apc)
    (a0 : s'.rpc = s.rpc) (a9 : s'.wpar = s.wpar) (a10 : s'.wscan = s.wscan)
    (a11 : s'.e0 = s.e0) (a12 : s'.frozen = s.frozen) (hw : s'.wpc = set s.wpc w p)
    (hp : p.holds = false) (hp0 : (s.wpc w).holds = false)
    (hd : (p = .release ∨ p = .swapdone ∨ p = .finish ∨ p = .done) → s.e0 < s.doneE)
    (hst : s.frozen = true) :
    Inv s' := by
  have other : ∀ x, x ≠ w → s'.wpc x = s.wpc x := by intro x hx; rw [hw, set_ne _ _ hx]
  have nscan : ∀ x, s'.wpc x = .scan → s.wpc x = .scan := by
    intro x hx; by_cases hxw : x = w
    · subst hxw; rw [hw, set_same] at hx; rw [hx] at hp; cases hp
    · rwa [other x hxw] at hx
  have nflip : ∀ x, s'.wpc x = .flip → s.wpc x = .flip := by
    intro x hx; by_cases hxw : x = w
    · subst hxw; rw [hw, set_same] at hx; rw [hx] at hp; cases hp
    · rwa [other x hxw] at hx
  refine ⟨hrc, hv, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
  · rw [a1, a2, a3]; exact h.grace_off
  · rw [a1, a2, a3]; exact h.grace_on
  · rw [a4, a3]; exact h.rep_le
  · rw [a0, a2, a4]; exact h.reg_rep
  · intro x; rw [a6]; by_cases hxw : x = w
    · subst hxw; rw [hw, set_same, hp]
      have := h.busy_w x; rw [hp0] at this; simpa using this
    · rw [other x hxw]; exact h.busy_w x
  · rw [a6, a7]; exact h.busy_a
  · intro x hx; rw [a1, a9, a3]; exact h.scan_on x (nscan x hx)
  · intro x hx i hi r hr hreg; rw [a10] at hi; rw [a5] at hr; rw [a0] at hreg; rw [a4, a3]
    exact h.scan_clean x (nscan x hx) i hi r hr hreg
  · intro x hx; rw [a1, a3, a11]; exact h.flip_off x (nflip x hx)
  · intro x hx; rw [a11, a2]; by_cases hxw : x = w
    · subst hxw; rw [hw, set_same] at hx; exact hd hx
    · rw [other x hxw] at hx; exact h.done_e0 x hx
  · intro x hx; rw [a12]; by_cases hxw : x = w
    · exact hst
    · rw [other x hxw] at hx; exact h.started x hx
  · rw [a12, a11, a3]; exact h.e0_le
  · intro x hx; rw [a0] at hx; exact h.vinc_view x hx

theorem Inv.not_holds {s : St P} (h : Inv s) {b : Holder} (hb : s.busy = some b) (x : Who)
    (hx : b ≠ .w x) : (s.wpc x).holds = false := by
  cases hh : (s.wpc x).holds
  · rfl
  · have := (h.busy_w x).2 hh; rw [hb] at this; cases this; exact absurd rfl hx

theorem Inv.none_holds {s : St P} (h : Inv s) (hb : s.busy = none) (x : Who) :
    (s.wpc x).holds = false := by
  cases hh : (s.wpc x).holds
  · rfl
  · have := (h.busy_w x).2 hh; rw [hb] at this; cases this

theorem holds_scan {p : WPc} (h : p.holds = false) : p ≠ .scan := by intro e; subst e; cases h
theorem holds_flip {p : WPc} (h : p.holds = false) : p ≠ .flip := by intro e; subst e; cases h

theorem inv_step {l : Lbl P} {s s' : St P} (h : Inv s) (hs : Step l s s') : Inv s' := by
  have hrc := step_rc h hs
  have hv := step_views h hs
  have hdl := h.doneE_le
  cases hs with
  | rStart _ r t' hi _ =>
    refine ⟨hrc, hv, h.grace_off, h.grace_on, ?_, ?_, h.busy_w, h.busy_a, h.scan_on, ?_,
      h.flip_off, h.done_e0, h.started, h.e0_le, ?_⟩
    · intro x; by_cases hx : x = r
      · subst hx; simp
      · simp [set_ne _ _ hx]; exact h.rep_le x
    · intro x; by_cases hx : x = r
      · subst hx; cases P.isView x <;> simp [RPc.reg]
      · simp [set_ne _ _ hx]; exact h.reg_rep x
    · intro w hw i hi' x; by_cases hx : x = r
      · subst hx; cases P.isView x <;> simp [RPc.reg]
      · simp [set_ne _ _ hx]; exact h.scan_clean w hw i hi' x
    · intro x; by_cases hx : x = r
      · subst hx; cases hv' : P.isView x <;> simp
      · simp [set_ne _ _ hx]; exact h.vinc_view x
  | rRecheck _ r hi =>
    refine ⟨hrc, hv, h.grace_off, h.grace_on, h.rep_le, ?_, h.busy_w, h.busy_a, h.scan_on, ?_,
      h.flip_off, h.done_e0, h.started, h.e0_le, ?_⟩
    · intro x; by_cases hx : x = r
      · subst hx; simp only [set_same, reg_ite]
        split
        · simp [RPc.reg]
        · intro _; omega
      · simp [set_ne _ _ hx]; exact h.reg_rep x
    · intro w hw i hi' x; by_cases hx : x = r
      · subst hx; simp only [set_same, reg_ite]
        split
        · simp [RPc.reg]
        · intro _ _; omega
      · simp [set_ne _ _ hx]; exact h.scan_clean w hw i hi' x
    · intro x; by_cases hx : x = r
      · subst hx; simp only [set_same]; split <;> simp
      · simp [set_ne _ _ hx]; exact h.vinc_view x
  | rVInc _ r hi =>
    exact inv_reader h r (.inc) hrc hv rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl
      (by intro hx; revert hx; first | (split <;> simp [RPc.reg]) | simp [RPc.reg]) (by intro hx; revert hx; first | (split <;> simp) | simp)
  | rInc _ r hi =>
    exact inv_reader h r (.recheck) hrc hv rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl
      (by intro hx; revert hx; first | (split <;> simp [RPc.reg]) | simp [RPc.reg]) (by intro hx; revert hx; first | (split <;> simp) | simp)
  | rRetryDec _ r hi =>
    exact inv_reader h r (if RCv s r = 1 then .retrywake else .retryv) hrc hv rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl
      (by intro hx; revert hx; first | (split <;> simp [RPc.reg]) | simp [RPc.reg]) (by intro hx; revert hx; first | (split <;> simp) | simp)
  | rRetryWake _ r hi =>
    exact inv_reader h r (.retryv) hrc hv rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl
      (by intro hx; revert hx; first | (split <;> simp [RPc.reg]) | simp [RPc.reg]) (by intro hx; revert hx; first | (split <;> simp) | simp)
  | rRetryV _ r hi =>
    exact inv_reader h r (.idle) hrc hv rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl
      (by intro hx; revert hx; first | (split <;> simp [RPc.reg]) | simp [RPc.reg]) (by intro hx; revert hx; first | (split <;> simp) | simp)
  | rLeaveV _ r hi _ _ =>
    exact inv_reader h r (.ldec) hrc hv rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl
      (by intro _; rw [hi]; rfl) (by intro hx; revert hx; first | (split <;> simp) | simp)
  | rLeave _ r hi =>
    exact inv_reader h r (if RCv s r = 1 then .lwake else .idle) hrc hv rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl
      (by intro hx; revert hx; first | (split <;> simp [RPc.reg]) | simp [RPc.reg]) (by intro hx; revert hx; first | (split <;> simp) | simp)
  | rLwake _ r hi =>
    exact inv_reader h r (.idle) hrc hv rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl
      (by intro hx; revert hx; first | (split <;> simp [RPc.reg]) | simp [RPc.reg]) (by intro hx; revert hx; first | (split <;> simp) | simp)
  | wPrep _ w hi =>
    have hfz := h.started w (by rw [hi]; simp)
    exact inv_waiter h w (.try_) hrc hv rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl
      (by first | (split <;> rfl) | rfl) (by rw [hi]; rfl) (by intro hx; first | (split at hx <;> simp at hx) | simp at hx) hfz
  | wTryDone _ w hi hd =>
    have hfz := h.started w (by rw [hi]; simp)
    exact inv_waiter h w (.finish) hrc hv rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl
      (by first | (split <;> rfl) | rfl) (by rw [hi]; rfl) (fun _ => hd) hfz
  | wTryBusy _ w hi _ _ =>
    have hfz := h.started w (by rw [hi]; simp)
    exact inv_waiter h w (.check) hrc hv rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl
      (by first | (split <;> rfl) | rfl) (by rw [hi]; rfl) (by intro hx; first | (split at hx <;> simp at hx) | simp at hx) hfz
  | wCheckGiveUp _ w hi _ _ =>
    have hfz := h.started w (by rw [hi]; simp)
    exact inv_waiter h w (.gaveup) hrc hv rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl
      (by first | (split <;> rfl) | rfl) (by rw [hi]; rfl) (by intro hx; first | (split at hx <;> simp at hx) | simp at hx) hfz
  | wCheckWait _ w hi _ =>
    have hfz := h.started w (by rw [hi]; simp)
    exact inv_waiter h w (if s.wres w = .busy then .missed else .block) hrc hv rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl
      (by first | (split <;> rfl) | rfl) (by rw [hi]; rfl) (by intro hx; first | (split at hx <;> simp at hx) | simp at hx) hfz
  | wMissed _ w hi =>
    have hfz := h.started w (by rw [hi]; simp)
    exact inv_waiter h w (.busyagain) hrc hv rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl
      (by first | (split <;> rfl) | rfl) (by rw [hi]; rfl) (by intro hx; first | (split at hx <;> simp at hx) | simp at hx) hfz
  | wBusyAgain _ w hi =>
    have hfz := h.started w (by rw [hi]; simp)
    exact inv_waiter h w (if s.busy = none then .try_ else .block) hrc hv rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl
      (by first | (split <;> rfl) | rfl) (by rw [hi]; rfl) (by intro hx; first | (split at hx <;> simp at hx) | simp at hx) hfz
  | wBlock _ w hi _ =>
    have hfz := h.started w (by rw [hi]; simp)
    exact inv_waiter h w (.prep) hrc hv rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl
      (by first | (split <;> rfl) | rfl) (by rw [hi]; rfl) (by intro hx; first | (split at hx <;> simp at hx) | simp at hx) hfz
  | wFinish _ w hi =>
    have hfz := h.started w (by rw [hi]; simp)
    exact inv_waiter h w (.done) hrc hv rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl
      (by first | (split <;> rfl) | rfl) (by rw [hi]; rfl) (fun _ => h.done_e0 w (by rw [hi]; simp)) hfz
  | wStart _ w hi hf =>
    have hfz := hf
    exact inv_waiter h w (.prep) hrc hv rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl
      (by first | (split <;> rfl) | rfl) (by rw [hi]; rfl) (by intro hx; first | (split at hx <;> simp at hx) | simp at hx) hfz
  | wSwap _ w hi =>
    have hfz := h.started w (by rcases hi with hi | hi <;> rw [hi] <;> simp)
    exact inv_waiter h w (if s.wpc w = .swapdone then .finish else .check) hrc hv rfl rfl rfl
      rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl (by split <;> rfl)
      (by rcases hi with hi | hi <;> rw [hi] <;> rfl)
      (by intro hx; split at hx
          · exact h.done_e0 w (by simp_all)
          · simp at hx) hfz
  | sTimeout _ _ _ =>
    exact ⟨hrc, hv, h.grace_off, h.grace_on, h.rep_le, h.reg_rep, h.busy_w, h.busy_a, h.scan_on,
      h.scan_clean, h.flip_off, h.done_e0, h.started, h.e0_le, h.vinc_view⟩
  | freeze _ hf =>
    have hst : ∀ w, s.wpc w = .start := fun w =>
      Classical.byContradiction fun hne => by have := h.started w hne; rw [hf] at this; cases this
    refine ⟨hrc, hv, h.grace_off, h.grace_on, h.rep_le, h.reg_rep, h.busy_w, h.busy_a,
      h.scan_on, h.scan_clean, ?_, ?_, fun _ _ => rfl, fun _ => Nat.le_refl _, h.vinc_view⟩
    · intro w hw; rw [hst w] at hw; cases hw
    · intro w hw; rw [hst w] at hw; rcases hw with hw | hw | hw | hw <;> cases hw
  | aStart _ ha hb _ =>
    have nh : ∀ w, (s.wpc w).holds = false := by
      intro w; have := h.busy_w w; rw [hb] at this; simpa using this
    refine ⟨hrc, hv, h.grace_off, h.grace_on, h.rep_le, h.reg_rep, ?_, ?_, h.scan_on,
      h.scan_clean, h.flip_off, h.done_e0, h.started, h.e0_le, h.vinc_view⟩
    · intro w; simp [nh w]
    · simp
  | aWorkWait _ ha _ _ =>
    refine ⟨hrc, hv, h.grace_off, h.grace_on, h.rep_le, h.reg_rep, h.busy_w, ?_, h.scan_on,
      h.scan_clean, h.flip_off, h.done_e0, h.started, h.e0_le, h.vinc_view⟩
    have := h.busy_a; rw [ha] at this; simp at this; simp [this]
  | aRelease _ ha =>
    have hb : s.busy = some .A := by rw [h.busy_a]; simp [ha]
    have nh : ∀ w, (s.wpc w).holds = false := by
      intro w; have := h.busy_w w; rw [hb] at this; simpa using this
    refine ⟨hrc, hv, h.grace_off, h.grace_on, h.rep_le, h.reg_rep, ?_, ?_, h.scan_on,
      h.scan_clean, h.flip_off, h.done_e0, h.started, h.e0_le, h.vinc_view⟩
    · intro w; simp [nh w]
    · simp
  | aSwap _ ha =>
    refine ⟨hrc, hv, h.grace_off, h.grace_on, h.rep_le, h.reg_rep, h.busy_w, ?_, h.scan_on,
      h.scan_clean, h.flip_off, h.done_e0, h.started, h.e0_le, h.vinc_view⟩
    have := h.busy_a; rw [ha] at this; simpa using this
  | aWorkFlip _ ha hd | aWorkStop _ ha hd =>
    have hb : s.busy = some .A := by rw [h.busy_a]; simp [ha]
    have nh : ∀ w, (s.wpc w).holds = false := by
      intro w; have := h.busy_w w; rw [hb] at this; simpa using this
    have nscan : ∀ w, s.wpc w ≠ .scan := by intro w hw; have := nh w; rw [hw] at this; cases this
    have nflip : ∀ w, s.wpc w ≠ .flip := by intro w hw; have := nh w; rw [hw] at this; cases this
    refine ⟨hrc, hv, ?_, ?_, ?_, ?_, h.busy_w, ?_, ?_, ?_, ?_, ?_, h.started, ?_, h.vinc_view⟩
    all_goals first
      | (intro w hw; exact absurd hw (nscan w))
      | (intro w hw; exact absurd hw (nflip w))
      | (intro w hw; exact absurd hw (nscan w))
      | skip
    all_goals (try simp [ha])
    all_goals (cases hg : s.graceOn <;> simp_all)
    all_goals first
      | omega
      | exact h.grace_off hg
      | (have := h.grace_off hg; omega)
      | (intro x hx; have := h.drained_reg hg hd x hx; omega)
      | (intro x hx; have := h.reg_rep x hx; omega)
      | (intro x; have := h.rep_le x; omega)
      | (intro w hw; have := h.done_e0 w hw; omega)
      | (intro hf; have := h.e0_le hf; omega)
      | skip
  | wScanFail _ w hlt hi _ =>
    have hfz := h.started w (by rw [hi]; simp)
    refine ⟨hrc, hv, h.grace_off, h.grace_on, h.rep_le, h.reg_rep, ?_, h.busy_a, ?_, ?_, ?_,
      ?_, ?_, h.e0_le, h.vinc_view⟩
    · intro x; by_cases hxw : x = w
      · subst hxw; simp only [set_same]; rw [h.busy_w x, hi]; rfl
      · simp only [set_ne _ _ hxw]; exact h.busy_w x
    · intro x hx; by_cases hxw : x = w
      · subst hxw; simp at hx
      · simp only [set_ne _ _ hxw] at hx; exact h.scan_on x hx
    · intro x hx; by_cases hxw : x = w
      · subst hxw; simp at hx
      · simp only [set_ne _ _ hxw] at hx; exact h.scan_clean x hx
    · intro x hx; by_cases hxw : x = w
      · subst hxw; simp at hx
      · simp only [set_ne _ _ hxw] at hx; exact h.flip_off x hx
    · intro x hx; by_cases hxw : x = w
      · subst hxw; simp at hx
      · simp only [set_ne _ _ hxw] at hx; exact h.done_e0 x hx
    · intro x hx; exact hfz
  | wScanNext _ w hlt hi hz =>
    have hb := (h.busy_w w).2 (by rw [hi]; rfl)
    have ⟨hg, hp⟩ := h.scan_on w hi
    refine ⟨hrc, hv, h.grace_off, h.grace_on, h.rep_le, h.reg_rep, h.busy_w, h.busy_a,
      h.scan_on, ?_, h.flip_off, h.done_e0, h.started, h.e0_le, h.vinc_view⟩
    intro x hx i hi' r hr hreg
    have hx' : s.wpc x = .scan := hx
    have hxw : x = w := by
      have := (h.busy_w x).2 (by rw [hx']; rfl); rw [hb] at this; cases this; rfl
    subst hxw
    simp only [set_same] at hi'
    by_cases hlt' : i < s.wscan x
    · exact h.scan_clean x hx' i hlt' r hr hreg
    · have hi_eq : i = s.wscan x := by omega
      apply Classical.byContradiction; intro hne
      have := h.reg_old hg r hreg hne
      have hst : s.rst r = ⟨s.wscan x, hlt⟩ := Fin.ext (by rw [hr, hi_eq])
      rw [hst, oldPar, ← hp, hz] at this; exact Nat.lt_irrefl _ this
  | wTryTake _ w hi hd hb =>
    have hfz := h.started w (by rw [hi]; simp)
    have nh := h.none_holds hb
    have ha : ¬ (s.apc = .held ∨ s.apc = .release) := by
      rw [← h.busy_a, hb]; simp
    refine ⟨hrc, hv, ?_, ?_, ?_, h.reg_rep, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, h.vinc_view⟩
    · intro hg; cases hg
    · intro _; cases hg : s.graceOn
      · simp; have := h.grace_off hg; omega
      · simp; exact h.grace_on hg
    · intro x; have := h.rep_le x; cases s.graceOn <;> simp <;> omega
    · intro x; by_cases hxw : x = w
      · subst hxw; simp [WPc.holds]
      · simp only [set_ne _ _ hxw, nh x]; simp; exact fun e => hxw e.symm
    · simp; exact not_or.mp ha
    · intro x hx; by_cases hxw : x = w
      · subst hxw; refine ⟨rfl, ?_⟩; show set s.wpar x _ x = _; simp only [set_same]
        cases s.graceOn <;> simp <;> omega
      · simp only [set_ne _ _ hxw] at hx; exact absurd hx (holds_scan (nh x))
    · intro x hx; by_cases hxw : x = w
      · subst hxw; simp
      · simp only [set_ne _ _ hxw] at hx; exact absurd hx (holds_scan (nh x))
    · intro x hx; by_cases hxw : x = w
      · subst hxw; simp at hx
      · simp only [set_ne _ _ hxw] at hx; exact absurd hx (holds_flip (nh x))
    · intro x hx; by_cases hxw : x = w
      · subst hxw; simp at hx
      · simp only [set_ne _ _ hxw] at hx; exact h.done_e0 x hx
    · intro x _; exact hfz
    · intro hf; have := h.e0_le hf; cases s.graceOn <;> simp <;> omega
  | wScanEnd _ w hi hge =>
    have hfz := h.started w (by rw [hi]; simp)
    have hb := (h.busy_w w).2 (by rw [hi]; rfl)
    have nh : ∀ x, x ≠ w → (s.wpc x).holds = false :=
      fun x hx => h.not_holds hb x (by intro e; cases e; exact hx rfl)
    have hg := (h.scan_on w hi).1
    refine ⟨hrc, hv, fun _ => rfl, (fun hg' => by cases hg'), h.rep_le, ?_, ?_, h.busy_a, ?_, ?_,
      ?_, ?_, ?_, h.e0_le, h.vinc_view⟩
    · intro x hx
      exact Nat.le_of_eq (h.scan_clean w hi (s.rst x).val (by have := (s.rst x).isLt; omega) x
        rfl hx).symm
    · intro x; by_cases hxw : x = w
      · subst hxw; simp only [set_same, holds_ite]; split <;> simp [WPc.holds, hb]
      · simp only [set_ne _ _ hxw]; exact h.busy_w x
    · intro x hx; by_cases hxw : x = w
      · subst hxw; simp only [set_same] at hx; split at hx <;> cases hx
      · simp only [set_ne _ _ hxw] at hx; exact absurd hx (holds_scan (nh x hxw))
    · intro x hx; by_cases hxw : x = w
      · subst hxw; simp only [set_same] at hx; split at hx <;> cases hx
      · simp only [set_ne _ _ hxw] at hx; exact absurd hx (holds_scan (nh x hxw))
    · intro x hx; by_cases hxw : x = w
      · subst hxw; simp only [set_same] at hx; split at hx
        · cases hx
        · exact ⟨rfl, by show s.epoch ≤ s.e0; omega⟩
      · simp only [set_ne _ _ hxw] at hx; exact absurd hx (holds_flip (nh x hxw))
    · intro x hx; by_cases hxw : x = w
      · subst hxw; simp only [set_same] at hx; split at hx
        · simpa using ‹_›
        · rcases hx with hx | hx | hx | hx <;> cases hx
      · simp only [set_ne _ _ hxw] at hx; have := h.done_e0 x hx; simp; omega
    · intro x _; exact hfz
  | wFlip _ w hi =>
    have hfz := h.started w (by rw [hi]; simp)
    have hb := (h.busy_w w).2 (by rw [hi]; rfl)
    have nh : ∀ x, x ≠ w → (s.wpc x).holds = false :=
      fun x hx => h.not_holds hb x (by intro e; cases e; exact hx rfl)
    have ⟨hg, hle⟩ := h.flip_off w hi
    have hde := h.grace_off hg
    refine ⟨hrc, hv, (fun hg' => by cases hg'), (fun _ => by simp; omega), ?_, ?_, ?_, h.busy_a,
      ?_, ?_, ?_, ?_, fun x _ => hfz, ?_, h.vinc_view⟩
    · intro x; have := h.rep_le x; simp; omega
    · intro x hx; have := h.reg_rep x hx; simpa using this
    · intro x; by_cases hxw : x = w
      · subst hxw; simp [WPc.holds, hb]
      · simp only [set_ne _ _ hxw]; exact h.busy_w x
    · intro x hx; by_cases hxw : x = w
      · subst hxw; simp; omega
      · simp only [set_ne _ _ hxw] at hx; exact absurd hx (holds_scan (nh x hxw))
    · intro x hx; by_cases hxw : x = w
      · subst hxw; simp
      · simp only [set_ne _ _ hxw] at hx; exact absurd hx (holds_scan (nh x hxw))
    · intro x hx; by_cases hxw : x = w
      · subst hxw; simp at hx
      · simp only [set_ne _ _ hxw] at hx; exact absurd hx (holds_flip (nh x hxw))
    · intro x hx; by_cases hxw : x = w
      · subst hxw; simp at hx
      · simp only [set_ne _ _ hxw] at hx; exact h.done_e0 x hx
    · intro hf; have := h.e0_le hf; simp; omega
  | wRelease _ w hi =>
    have hfz := h.started w (by rcases hi with hi | hi <;> rw [hi] <;> simp)
    have hb := (h.busy_w w).2 (by rcases hi with hi | hi <;> rw [hi] <;> rfl)
    have nh : ∀ x, x ≠ w → (s.wpc x).holds = false :=
      fun x hx => h.not_holds hb x (by intro e; cases e; exact hx rfl)
    have ha : ¬ (s.apc = .held ∨ s.apc = .release) := by rw [← h.busy_a, hb]; simp
    refine ⟨hrc, hv, h.grace_off, h.grace_on, h.rep_le, h.reg_rep, ?_, ?_, ?_, ?_, ?_, ?_,
      fun x _ => hfz, h.e0_le, h.vinc_view⟩
    · intro x; by_cases hxw : x = w
      · subst hxw; simp only [set_same, holds_ite]; split <;> simp [WPc.holds]
      · simp only [set_ne _ _ hxw, nh x hxw]; simp
    · simp; exact not_or.mp ha
    · intro x hx; by_cases hxw : x = w
      · subst hxw; simp only [set_same] at hx; split at hx <;> cases hx
      · simp only [set_ne _ _ hxw] at hx; exact absurd hx (holds_scan (nh x hxw))
    · intro x hx; by_cases hxw : x = w
      · subst hxw; simp only [set_same] at hx; split at hx <;> cases hx
      · simp only [set_ne _ _ hxw] at hx; exact absurd hx (holds_scan (nh x hxw))
    · intro x hx; by_cases hxw : x = w
      · subst hxw; simp only [set_same] at hx; split at hx <;> cases hx
      · simp only [set_ne _ _ hxw] at hx; exact absurd hx (holds_flip (nh x hxw))
    · intro x hx; by_cases hxw : x = w
      · subst hxw; simp only [set_same] at hx; split at hx
        · exact h.done_e0 x (by simp_all)
        · rcases hx with hx | hx | hx | hx <;> cases hx
      · simp only [set_ne _ _ hxw] at hx; exact h.done_e0 x hx

theorem reach_inv {s : St P} (h : Reach s) : Inv s := by
  induction h with
  | init s hi => exact inv_init s hi
  | step s s' l _ hs ih => exact inv_step ih hs

/-- `GraceSafe`: a waiter is done only once every reader registered up to
e0 has left. -/
theorem grace_safe {s : St P} (h : Reach s) (w : Who) (hw : s.wpc w = .done) (r : Fin P.nr)
    (hr : s.rpc r = .inn ∨ s.rpc r = .ldec) : s.e0 < s.rep r := by
  have hi := reach_inv h
  have h1 := hi.done_e0 w (by simp [hw])
  have h2 := hi.reg_rep r (by rcases hr with hr | hr <;> rw [hr] <;> rfl)
  omega

end NewLocking.GraceWake
