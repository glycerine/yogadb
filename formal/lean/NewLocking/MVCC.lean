/-
The MVCC locking of MVCC.md, for any number of writers, readers, keys,
reader-counter shards, rotations and steps.

The state machine is the one in `formal/tla/MVCC.tla` (less maintenance and
the shard mutexes; see the notes at the end). Every step of it is a
constructor of `Step`. `Inv` is an inductive invariant: it holds initially
and every step keeps it. From it:

* `snapshot_reads`: every key a reader looks up is what that key held at the
  reader's snapshot: the write with the greatest HLC at or below it, among
  every write that has taken an HLC, finished or not. Batches share one HLC,
  so a reader sees all of a batch or none of it.
* `read_after_return`: a snapshot includes every write that had returned
  when the reader took it.
* `visible_complete`: no write at or below the watermark is still being
  applied.
* `readers_never_wait`: whatever the other threads are doing, a reader
  always has a next step; a lookup always has an answer.

Core Lean only, no Mathlib, no `sorry`.
-/
import NewLocking.Basic

namespace NewLocking.MVCC

set_option linter.unusedSectionVars false

/-- `f` with `a` mapped to `b`. -/
def set {α β : Type} [DecidableEq α] (f : α → β) (a : α) (b : β) : α → β :=
  fun x => if x = a then b else f x

@[simp] theorem set_same {α β : Type} [DecidableEq α] (f : α → β) (a : α) (b : β) :
    set f a b a = b := by simp [set]

@[simp] theorem set_ne {α β : Type} [DecidableEq α] (f : α → β) {a x : α} (b : β)
    (h : x ≠ a) : set f a b x = f x := by simp [set, h]

/-! ## State -/

/-- A writer: idle; holding a write stripe; applying (it has its HLC and its
reservation is set); computing the watermark; in its commit wait. -/
inductive WPh | idle | held | applying | scan | wait
  deriving DecidableEq

structure Wr (W K : Type) where
  ph : WPh
  /-- Its HLC. While applying, its reservation is `h - 1`. -/
  h : Nat
  /-- The keys of its operation: one for a Put, many for a Batch. -/
  keys : K → Prop
  /-- The keys it has still to apply. -/
  rem : K → Prop
  /-- The watermark computation: the clock it read first, the least
  reservation seen so far (`none`: none), and the slots read. -/
  wt : Nat
  wm : Option Nat
  scanned : W → Prop

def Wr.holds {W K : Type} (w : Wr W K) : Prop := w.ph = .held ∨ w.ph = .applying

/-- A reader: idle; has read the epoch; has counted itself in a parity
counter; has passed the epoch re-check; has its snapshot; has loaded the
published version and may look up keys. -/
inductive RPh | idle | loaded | counted | passed | snapped | ready
  deriving DecidableEq

def RPh.isCounted : RPh → Prop
  | .counted | .passed | .snapped | .ready => True
  | _ => False

def RPh.isPassed : RPh → Prop
  | .passed | .snapped | .ready => True
  | _ => False

def RPh.hasS : RPh → Prop
  | .snapped | .ready => True
  | _ => False

structure Rd (K Sh : Type) where
  ph : RPh
  /-- The epoch it read, and the counter shard it counted itself in. -/
  e : Nat
  sh : Sh
  /-- Its snapshot, and (ghost) the greatest HLC returned when it took it. -/
  S : Nat
  rmin : Nat
  /-- The published version it loaded: the active generation, and the
  oldest generation not yet dropped. -/
  vact : Nat
  vlo : Nat
  /-- Its last lookup: key and answer. -/
  lk : Option (K × Option Nat)

/-- The rotator: idle; writers stopped (waiting for those in flight);
publishing the watermark; swapping in a new active memtable; letting the
writers go. -/
inductive RotPh | idle | stop | vis | swap | rel
  deriving DecidableEq

/-- The flusher, on the oldest frozen generation `lo`: idle; about to flip
the epoch; waiting for the old parity's counters (`F`: shards still to read
as zero); installing (`D`: keys done); dropping. -/
inductive FPh (K Sh : Type) | idle | flip | wait (F : Sh → Prop) | inst (D : K → Prop) | drop

def FPh.busy {K Sh : Type} : FPh K Sh → Prop
  | .idle => False
  | _ => True

def FPh.installing {K Sh : Type} : FPh K Sh → Prop
  | .inst _ | .drop => True
  | _ => False

def FPh.grace {K Sh : Type} : FPh K Sh → Prop
  | .wait _ | .inst _ | .drop => True
  | _ => False

def FPh.done {K Sh : Type} : FPh K Sh → K → Prop
  | .inst D, k => D k
  | .drop, _ => True
  | _, _ => False

/-- Generations are numbered: `act` is the active memtable, `lo` the oldest
not yet dropped; the frozen ones are `lo .. act - 1`. `mem g k h`: the
memtable of generation `g` has a version of `k` with HLC `h` (a version is
named by its HLC). `lower k`: the HLC of the lower layer's entry for `k`.
`hist k h`: a write of `k` has taken HLC `h` (ghost). -/
structure St (W R K Sh : Type) where
  w : W → Wr W K
  r : R → Rd K Sh
  rot : RotPh
  fl : FPh K Sh
  clock : Nat
  visible : Nat
  retMax : Nat
  epoch : Nat
  act : Nat
  lo : Nat
  mem : Nat → K → Nat → Prop
  lower : K → Option Nat
  hist : K → Nat → Prop

variable {W R K Sh : Type} [DecidableEq W] [DecidableEq R] [DecidableEq K] [DecidableEq Sh]

def minO : Option Nat → Nat → Option Nat
  | none, p => some p
  | some m, p => some (min m p)

def minv (t : Nat) : Option Nat → Nat
  | none => t
  | some m => min t m

def par (e : Nat) : Nat := e % 2

/-- A version a reader with snapshot `S` may see. -/
def St.Vis (s : St W R K Sh) (g : Nat) (k : K) (S h : Nat) : Prop := s.mem g k h ∧ h ≤ S

/-- What a lookup of `k` returns, for a reader with snapshot `S` and version
`(vlo, vact)`: the newest version at or below `S` in the first memtable,
newest first, that has one; otherwise the lower layer's entry as it is now. -/
def St.Lookup (s : St W R K Sh) (vlo vact S : Nat) (k : K) (res : Option Nat) : Prop :=
  (∃ g h, vlo ≤ g ∧ g ≤ vact ∧ s.Vis g k S h ∧ (∀ h', s.Vis g k S h' → h' ≤ h) ∧
     (∀ g' h', g < g' → g' ≤ vact → ¬ s.Vis g' k S h') ∧ res = some h) ∨
  ((∀ g h, vlo ≤ g → g ≤ vact → ¬ s.Vis g k S h) ∧ res = s.lower k)

/-- The specification: `res` is what `k` held at `S`, the write of `k` with
the greatest HLC at or below `S`. -/
def St.Newest (s : St W R K Sh) (k : K) (S : Nat) : Option Nat → Prop
  | some h => s.hist k h ∧ h ≤ S ∧ ∀ h', s.hist k h' → h' ≤ S → h' ≤ h
  | none => ∀ h', s.hist k h' → ¬ h' ≤ S

/-- Installing `k` from generation `lo`: its newest version there replaces
the lower entry; if it has none, the lower layer is unchanged. -/
def NewLower (s : St W R K Sh) (k : K) (lw : K → Option Nat) : Prop :=
  (∃ h, s.mem s.lo k h ∧ (∀ h', s.mem s.lo k h' → h' ≤ h) ∧ lw = set s.lower k (some h)) ∨
  ((∀ h, ¬ s.mem s.lo k h) ∧ lw = s.lower)

/-- Generations whose install has begun. -/
def St.Started (s : St W R K Sh) (g : Nat) : Prop := g < s.lo ∨ (g = s.lo ∧ s.fl.installing)

/-- The versions the lower layer has taken in: every generation dropped,
and the keys of `lo` installed so far. -/
def St.Inst (s : St W R K Sh) (k : K) (h : Nat) : Prop :=
  (∃ g, g < s.lo ∧ s.mem g k h) ∨ (s.fl.done k ∧ s.mem s.lo k h)

/-! ## Steps -/

inductive Step : St W R K Sh → St W R K Sh → Prop
  /- Writers: Put, Delete, Batch commit. -/
  | wStart (s : St W R K Sh) (w : W) (ks : K → Prop) :
      (s.w w).ph = .idle → s.rot = .idle →
      Step s { s with w := set s.w w { s.w w with ph := .held, keys := ks } }
  /-- Reserve (`h - 1`, the clock as it is) and take the HLC, in one step. -/
  | wReserve (s : St W R K Sh) (w : W) :
      (s.w w).ph = .held →
      Step s { s with
        w := set s.w w { s.w w with ph := .applying, h := s.clock + 1, rem := (s.w w).keys },
        clock := s.clock + 1,
        hist := fun k h => s.hist k h ∨ ((s.w w).keys k ∧ h = s.clock + 1) }
  /-- Append one key's version to the active memtable. -/
  | wApply (s : St W R K Sh) (w : W) (k : K) :
      (s.w w).ph = .applying → (s.w w).rem k →
      Step s { s with
        w := set s.w w { s.w w with rem := fun x => x ≠ k ∧ (s.w w).rem x },
        mem := fun g x h => s.mem g x h ∨ (g = s.act ∧ x = k ∧ h = (s.w w).h) }
  /-- Clear the reservation, let the stripe go; start the watermark
  computation by reading the clock. -/
  | wFinish (s : St W R K Sh) (w : W) :
      (s.w w).ph = .applying → (∀ k, ¬ (s.w w).rem k) →
      Step s { s with w := set s.w w { s.w w with
        ph := .scan, wt := s.clock, wm := none, scanned := fun _ => False } }
  /-- Read one writer's reservation slot. -/
  | wScan (s : St W R K Sh) (w x : W) :
      (s.w w).ph = .scan → ¬ (s.w w).scanned x →
      Step s { s with w := set s.w w { s.w w with
        wm := if (s.w x).ph = .applying then minO (s.w w).wm ((s.w x).h - 1) else (s.w w).wm,
        scanned := fun y => y = x ∨ (s.w w).scanned y } }
  /-- CAS-max into the watermark. -/
  | wPub (s : St W R K Sh) (w : W) :
      (s.w w).ph = .scan → (∀ x, (s.w w).scanned x) →
      Step s { s with w := set s.w w { s.w w with ph := .wait },
                      visible := max s.visible (minv (s.w w).wt (s.w w).wm) }
  /-- Commit wait over: return. -/
  | wRet (s : St W R K Sh) (w : W) :
      (s.w w).ph = .wait → (s.w w).h ≤ s.visible →
      Step s { s with w := set s.w w { s.w w with ph := .idle },
                      retMax := max s.retMax (s.w w).h }
  /- Readers: Get, View, iterators. -/
  | rLoad (s : St W R K Sh) (r : R) :
      (s.r r).ph = .idle →
      Step s { s with r := set s.r r { s.r r with ph := .loaded, e := s.epoch } }
  | rInc (s : St W R K Sh) (r : R) (sh : Sh) :
      (s.r r).ph = .loaded →
      Step s { s with r := set s.r r { s.r r with ph := .counted, sh := sh } }
  | rOk (s : St W R K Sh) (r : R) :
      (s.r r).ph = .counted → (s.r r).e = s.epoch →
      Step s { s with r := set s.r r { s.r r with ph := .passed } }
  /-- The epoch moved: uncount and start again. -/
  | rFail (s : St W R K Sh) (r : R) :
      (s.r r).ph = .counted → (s.r r).e ≠ s.epoch →
      Step s { s with r := set s.r r { s.r r with ph := .idle } }
  | rSnap (s : St W R K Sh) (r : R) :
      (s.r r).ph = .passed →
      Step s { s with r := set s.r r { s.r r with ph := .snapped, S := s.visible, rmin := s.retMax } }
  | rVer (s : St W R K Sh) (r : R) :
      (s.r r).ph = .snapped →
      Step s { s with r := set s.r r { s.r r with ph := .ready, vact := s.act, vlo := s.lo, lk := none } }
  | rLook (s : St W R K Sh) (r : R) (k : K) (res : Option Nat) :
      (s.r r).ph = .ready → s.Lookup (s.r r).vlo (s.r r).vact (s.r r).S k res →
      Step s { s with r := set s.r r { s.r r with lk := some (k, res) } }
  | rUnreg (s : St W R K Sh) (r : R) :
      (s.r r).ph = .ready →
      Step s { s with r := set s.r r { s.r r with ph := .idle, lk := none } }
  /- The rotator. -/
  | rtStart (s : St W R K Sh) : s.rot = .idle → Step s { s with rot := .stop }
  | rtWait (s : St W R K Sh) : s.rot = .stop → (∀ w, ¬ (s.w w).holds) → Step s { s with rot := .vis }
  | rtVis (s : St W R K Sh) : s.rot = .vis →
      Step s { s with rot := .swap, visible := max s.visible s.clock }
  | rtSwap (s : St W R K Sh) : s.rot = .swap → Step s { s with rot := .rel, act := s.act + 1 }
  | rtRel (s : St W R K Sh) : s.rot = .rel → Step s { s with rot := .idle }
  /- The flusher. -/
  | fStart (s : St W R K Sh) : s.fl = .idle → s.lo < s.act → Step s { s with fl := .flip }
  | fFlip (s : St W R K Sh) : s.fl = .flip →
      Step s { s with fl := .wait (fun _ => True), epoch := s.epoch + 1 }
  /-- Read one shard of the old parity's counter as zero: no reader counted
  there with an epoch of that parity. -/
  | fScan (s : St W R K Sh) (F : Sh → Prop) (sh : Sh) :
      s.fl = .wait F →
      (∀ r, (s.r r).ph.isCounted → par (s.r r).e = par (s.epoch - 1) → (s.r r).sh ≠ sh) →
      Step s { s with fl := .wait (fun x => x ≠ sh ∧ F x) }
  | fRestart (s : St W R K Sh) (F : Sh → Prop) :
      s.fl = .wait F → Step s { s with fl := .wait (fun _ => True) }
  | fWaitDone (s : St W R K Sh) (F : Sh → Prop) :
      s.fl = .wait F → (∀ x, ¬ F x) → Step s { s with fl := .inst (fun _ => False) }
  | fInst (s : St W R K Sh) (D : K → Prop) (k : K) (lw : K → Option Nat) :
      s.fl = .inst D → ¬ D k → NewLower s k lw →
      Step s { s with fl := .inst (fun x => x = k ∨ D x), lower := lw }
  | fDone (s : St W R K Sh) (D : K → Prop) :
      s.fl = .inst D → (∀ k, D k) → Step s { s with fl := .drop }
  | fDrop (s : St W R K Sh) : s.fl = .drop → Step s { s with fl := .idle, lo := s.lo + 1 }

def Init (s : St W R K Sh) : Prop :=
  (∀ w, (s.w w).ph = .idle) ∧ (∀ r, (s.r r).ph = .idle) ∧ s.rot = .idle ∧ s.fl = .idle ∧
  s.clock = 0 ∧ s.visible = 0 ∧ s.retMax = 0 ∧ s.epoch = 0 ∧ s.act = 0 ∧ s.lo = 0 ∧
  (∀ g k h, ¬ s.mem g k h) ∧ (∀ k, s.lower k = none) ∧ (∀ k h, ¬ s.hist k h)

inductive Reach : St W R K Sh → Prop
  | init (s : St W R K Sh) : Init s → Reach s
  | step (s s' : St W R K Sh) : Reach s → Step s s' → Reach s'

/-! ## The invariant -/

structure Inv (s : St W R K Sh) : Prop where
  vis_clock : s.visible ≤ s.clock
  ret_vis : s.retMax ≤ s.visible
  /-- A writer applying has its HLC above the watermark (its reservation,
  `h - 1`, is at or above it). -/
  pend_h : ∀ w, (s.w w).ph = .applying → s.visible < (s.w w).h ∧ (s.w w).h ≤ s.clock
  pend_hist : ∀ w k, (s.w w).ph = .applying → (s.w w).rem k → s.hist k (s.w w).h
  /-- A watermark computation in progress: each applying writer whose slot
  it has read is covered by the clock it read or by the least reservation. -/
  scan_inv : ∀ w, (s.w w).ph = .scan → (s.w w).wt ≤ s.clock ∧
    ∀ x, (s.w x).ph = .applying → (s.w w).scanned x →
      ((s.w w).wt < (s.w x).h ∨ ∃ m, (s.w w).wm = some m ∧ m < (s.w x).h)
  mem_hist : ∀ g k h, s.mem g k h → s.hist k h ∧ h ≤ s.clock ∧ g ≤ s.act
  /-- A write that has taken its HLC is in a memtable, or still being
  applied. -/
  hist_done : ∀ k h, s.hist k h →
    (∃ g, s.mem g k h) ∨ (∃ w, (s.w w).ph = .applying ∧ (s.w w).h = h ∧ (s.w w).rem k)
  hist_clock : ∀ k h, s.hist k h → h ≤ s.clock
  /-- A writer applying is newer than every frozen version. -/
  pend_newer : ∀ w, (s.w w).ph = .applying → ∀ g k h, g < s.act → s.mem g k h → h < (s.w w).h
  /-- Writers are stopped from the rotator's wait to its release. -/
  rot_quiet : s.rot = .vis ∨ s.rot = .swap ∨ s.rot = .rel → ∀ w, ¬ (s.w w).holds
  swap_clock : s.rot = .swap → s.clock ≤ s.visible
  /-- Generations are in HLC order. -/
  gen_order : ∀ g k h g' k' h', s.mem g k h → s.mem g' k' h' → g < g' → h < h'
  /-- Every frozen version is at or below the watermark. -/
  frozen_vis : ∀ g k h, g < s.act → s.mem g k h → h ≤ s.visible
  lo_act : s.lo ≤ s.act ∧ (s.fl.busy → s.lo < s.act)
  /-- The lower layer holds, for each key, the newest version it has taken in. -/
  lower_some : ∀ k h, s.lower k = some h → s.Inst k h ∧ ∀ h', s.Inst k h' → h' ≤ h
  lower_none : ∀ k, s.lower k = none → ∀ h', ¬ s.Inst k h'
  epoch_le : ∀ r, ((s.r r).ph.isCounted ∨ (s.r r).ph = .loaded) → (s.r r).e ≤ s.epoch
  /-- A reader past its check registered in this epoch, or in the last one
  and its shard has still to be read by the grace period in progress. -/
  passed_e : ∀ r, (s.r r).ph.isPassed →
    (s.r r).e = s.epoch ∨ ((s.r r).e + 1 = s.epoch ∧ ∃ F, s.fl = .wait F ∧ F (s.r r).sh)
  /-- During a grace period and the install after it, a reader registered in
  the current epoch has a snapshot covering the generation being flushed. -/
  grace_cur : ∀ r, (s.r r).ph.hasS → (s.r r).e = s.epoch → s.fl.grace →
    ∀ k h, s.mem s.lo k h → h ≤ (s.r r).S
  /-- Every generation whose install has begun is covered by every snapshot. -/
  grace_all : ∀ r, (s.r r).ph.hasS → ∀ g k h, s.Started g → s.mem g k h → h ≤ (s.r r).S
  snap_le : ∀ r, (s.r r).ph.hasS → (s.r r).S ≤ s.visible ∧ (s.r r).rmin ≤ (s.r r).S
  /-- A loaded version: generations below `vlo` are dropped, and those above
  `vact` hold nothing at or below the snapshot. -/
  ready_v : ∀ r, (s.r r).ph = .ready → (s.r r).vlo ≤ s.lo ∧ (s.r r).vlo ≤ (s.r r).vact ∧
    ∀ g k h, (s.r r).vact < g → s.mem g k h → (s.r r).S < h
  lk_ok : ∀ r k res, (s.r r).ph = .ready → (s.r r).lk = some (k, res) → s.Newest k (s.r r).S res

/-! ## A lookup returns what the key held at the snapshot -/

theorem FPh.done_installing {fl : FPh K Sh} {k : K} (h : fl.done k) : fl.installing := by
  cases fl <;> simp_all [FPh.done, FPh.installing]

theorem Inst_started {s : St W R K Sh} {k : K} {h : Nat} (hi : s.Inst k h) :
    ∃ g, s.Started g ∧ s.mem g k h := by
  rcases hi with ⟨g, hg, hm⟩ | ⟨hd, hm⟩
  · exact ⟨g, Or.inl hg, hm⟩
  · exact ⟨s.lo, Or.inr ⟨rfl, FPh.done_installing hd⟩, hm⟩

/-- Every write at or below a reader's snapshot is in a memtable. -/
theorem hist_applied {s : St W R K Sh} (hi : Inv s) {r : R} (hr : (s.r r).ph.hasS)
    {k : K} {h : Nat} (hh : s.hist k h) (hle : h ≤ (s.r r).S) : ∃ g, s.mem g k h := by
  rcases hi.hist_done k h hh with hm | ⟨w, hw, hwh, _⟩
  · exact hm
  · have := (hi.pend_h w hw).1
    have := (hi.snap_le r hr).1
    omega

theorem lookup_newest {s : St W R K Sh} (hi : Inv s) {r : R} (hr : (s.r r).ph = .ready)
    {k : K} {res : Option Nat}
    (hl : s.Lookup (s.r r).vlo (s.r r).vact (s.r r).S k res) : s.Newest k (s.r r).S res := by
  have hS : (s.r r).ph.hasS := by rw [hr]; trivial
  obtain ⟨hvlo, _, habove⟩ := hi.ready_v r hr
  -- where a visible write is: in a generation of the loaded version, or below it
  have place : ∀ h', s.hist k h' → h' ≤ (s.r r).S →
      ∃ g', s.mem g' k h' ∧ g' ≤ (s.r r).vact := by
    intro h' hh hle
    obtain ⟨g', hm⟩ := hist_applied hi hS hh hle
    refine ⟨g', hm, ?_⟩
    by_cases hg : (s.r r).vact < g'
    · have := habove g' k h' hg hm; omega
    · omega
  rcases hl with ⟨g, h, hg1, hg2, ⟨hm, hhS⟩, hmax, hnone, rfl⟩ | ⟨hnone, hres⟩
  · refine ⟨(hi.mem_hist g k h hm).1, hhS, ?_⟩
    intro h' hh hle
    obtain ⟨g', hm', hg'⟩ := place h' hh hle
    rcases Nat.lt_trichotomy g' g with hlt | heq | hgt
    · exact Nat.le_of_lt (hi.gen_order g' k h' g k h hm' hm hlt)
    · subst heq; exact hmax h' ⟨hm', hle⟩
    · exact absurd ⟨hm', hle⟩ (hnone g' h' hgt hg')
  · -- nothing in the loaded memtables: what is visible is below vlo
    have below : ∀ h', s.hist k h' → h' ≤ (s.r r).S → s.Inst k h' := by
      intro h' hh hle
      obtain ⟨g', hm', hg'⟩ := place h' hh hle
      by_cases hlo : (s.r r).vlo ≤ g'
      · exact absurd ⟨hm', hle⟩ (hnone g' h' hlo hg')
      · exact Or.inl ⟨g', by omega, hm'⟩
    subst hres
    cases hlow : s.lower k with
    | none =>
      intro h' hh hle
      exact hi.lower_none k hlow h' (below h' hh hle)
    | some h0 =>
      obtain ⟨hin, hmax⟩ := hi.lower_some k h0 hlow
      obtain ⟨gi, hst, hmi⟩ := Inst_started hin
      exact ⟨(hi.mem_hist gi k h0 hmi).1, hi.grace_all r hS gi k h0 hst hmi,
        fun h' hh hle => hmax h' (below h' hh hle)⟩

/-! ## Each step keeps the invariant -/

theorem FPh.done_busy {fl : FPh K Sh} {k : K} (h : fl.done k) : fl.busy := by
  cases fl <;> simp_all [FPh.done, FPh.busy]

theorem FPh.grace_busy {fl : FPh K Sh} (h : fl.grace) : fl.busy := by
  cases fl <;> simp_all [FPh.grace, FPh.busy]

theorem FPh.installing_busy {fl : FPh K Sh} (h : fl.installing) : fl.busy := by
  cases fl <;> simp_all [FPh.installing, FPh.busy]

theorem RPh.hasS_passed {p : RPh} (h : p.hasS) : p.isPassed := by
  cases p <;> simp_all [RPh.hasS, RPh.isPassed]

theorem RPh.passed_counted {p : RPh} (h : p.isPassed) : p.isCounted := by
  cases p <;> simp_all [RPh.isCounted, RPh.isPassed]

/-- A generation whose install has begun is frozen. -/
theorem Inv.started_lt {s : St W R K Sh} (hi : Inv s) {g : Nat} (h : s.Started g) : g < s.act := by
  rcases h with h | ⟨rfl, h⟩
  · have := hi.lo_act.1; omega
  · exact hi.lo_act.2 (FPh.installing_busy h)

theorem minv_le_wt (t : Nat) (o : Option Nat) : minv t o ≤ t := by
  cases o <;> simp [minv]; omega

theorem minv_le_m (t m : Nat) : minv t (some m) ≤ m := by simp [minv]; omega

theorem minO_le (o : Option Nat) (p : Nat) : ∃ m, minO o p = some m ∧ m ≤ p := by
  cases o <;> simp [minO]; omega

theorem minO_le_old (m p : Nat) : ∃ m', minO (some m) p = some m' ∧ m' ≤ m := by
  simp [minO]; omega

/-- Lookups already answered stay right while new writes come in above every
snapshot. -/
theorem newest_extend {s s' : St W R K Sh} {k : K} {S : Nat} {res : Option Nat}
    (hsub : ∀ k h, s.hist k h → s'.hist k h) (hnew : ∀ k h, s'.hist k h → h ≤ S → s.hist k h)
    (hn : s.Newest k S res) : s'.Newest k S res := by
  cases res with
  | none => exact fun h' hh hle => hn h' (hnew k h' hh hle) hle
  | some h => exact ⟨hsub k h hn.1, hn.2.1, fun h' hh hle => hn.2.2 h' (hnew k h' hh hle) hle⟩

/-! ### Writers -/

theorem inv_wStart {s : St W R K Sh} (hi : Inv s) (w0 : W) (ks : K → Prop)
    (h1 : (s.w w0).ph = .idle) (h2 : s.rot = .idle) :
    Inv { s with w := set s.w w0 { s.w w0 with ph := .held, keys := ks } } := by
  have ap : ∀ w, (set s.w w0 { s.w w0 with ph := .held, keys := ks } w).ph = .applying →
      w ≠ w0 ∧ (s.w w).ph = .applying := by
    intro w hw; by_cases e : w = w0
    · subst e; simp at hw
    · simp only [set_ne _ _ e] at hw; exact ⟨e, hw⟩
  have sc : ∀ w, (set s.w w0 { s.w w0 with ph := .held, keys := ks } w).ph = .scan →
      w ≠ w0 ∧ (s.w w).ph = .scan := by
    intro w hw; by_cases e : w = w0
    · subst e; simp at hw
    · simp only [set_ne _ _ e] at hw; exact ⟨e, hw⟩
  exact { hi with
    pend_h := fun w hw => by
      obtain ⟨e, hw⟩ := ap w hw; simp only [set_ne _ _ e]; exact hi.pend_h w hw
    pend_hist := fun w k hw hr => by
      obtain ⟨e, hw⟩ := ap w hw; simp only [set_ne _ _ e] at hr ⊢; exact hi.pend_hist w k hw hr
    scan_inv := fun w hw => by
      obtain ⟨e, hw⟩ := sc w hw; simp only [set_ne _ _ e]
      refine ⟨(hi.scan_inv w hw).1, fun x hx hsc => ?_⟩
      obtain ⟨ex, hx⟩ := ap x hx; simp only [set_ne _ _ ex]; exact (hi.scan_inv w hw).2 x hx hsc
    hist_done := fun k h hh => by
      rcases hi.hist_done k h hh with A | ⟨w, hw, hwh, hr⟩
      · exact Or.inl A
      · have e : w ≠ w0 := by intro e; subst e; rw [h1] at hw; cases hw
        exact Or.inr ⟨w, by simp only [set_ne _ _ e]; exact ⟨hw, hwh, hr⟩⟩
    pend_newer := fun w hw => by
      obtain ⟨e, hw⟩ := ap w hw; simp only [set_ne _ _ e]; exact hi.pend_newer w hw
    rot_quiet := by intro h; rw [h2] at h; simp at h }

theorem inv_wReserve {s : St W R K Sh} (hi : Inv s) (w0 : W) (h1 : (s.w w0).ph = .held) :
    Inv { s with
        w := set s.w w0 { s.w w0 with ph := .applying, h := s.clock + 1, rem := (s.w w0).keys },
        clock := s.clock + 1,
        hist := fun k h => s.hist k h ∨ ((s.w w0).keys k ∧ h = s.clock + 1) } := by
  have hold0 : (s.w w0).holds := Or.inl h1
  have notrot : ¬ (s.rot = .vis ∨ s.rot = .swap ∨ s.rot = .rel) := fun h => hi.rot_quiet h w0 hold0
  have vc := hi.vis_clock
  refine { hi with
    vis_clock := by simp; omega
    pend_h := fun w hw => ?_
    pend_hist := fun w k hw hr => ?_
    scan_inv := fun w hw => ?_
    mem_hist := fun g k h hm => ?_
    hist_done := fun k h hh => ?_
    hist_clock := fun k h hh => ?_
    pend_newer := fun w hw => ?_
    rot_quiet := fun h => absurd h notrot
    swap_clock := fun h => absurd (Or.inr (Or.inl h)) notrot
    lk_ok := fun r k res hr hl => newest_extend (fun _ _ h => Or.inl h) ?_ (hi.lk_ok r k res hr hl) }
  · by_cases e : w = w0
    · subst e; simp; omega
    · simp only [set_ne _ _ e] at *; have := hi.pend_h w hw; omega
  · by_cases e : w = w0
    · subst e; simp at hr ⊢; simp [hr]
    · simp only [set_ne _ _ e] at hw hr ⊢; exact Or.inl (hi.pend_hist w k hw hr)
  · have e : w ≠ w0 := by intro e; subst e; simp at hw
    simp only [set_ne _ _ e] at hw ⊢
    refine ⟨by have := (hi.scan_inv w hw).1; simp; omega, fun x hx hsc => ?_⟩
    by_cases ex : x = w0
    · subst ex; simp; left; have := (hi.scan_inv w hw).1; omega
    · simp only [set_ne _ _ ex] at hx ⊢; exact (hi.scan_inv w hw).2 x hx hsc
  · obtain ⟨a, b, c⟩ := hi.mem_hist g k h hm; exact ⟨Or.inl a, by simp; omega, c⟩
  · rcases hh with hh | ⟨hk, rfl⟩
    · rcases hi.hist_done k h hh with A | ⟨w, hw, hwh, hr⟩
      · exact Or.inl A
      · have e : w ≠ w0 := by intro e; subst e; rw [h1] at hw; cases hw
        exact Or.inr ⟨w, by simp only [set_ne _ _ e]; exact ⟨hw, hwh, hr⟩⟩
    · exact Or.inr ⟨w0, by simp; exact hk⟩
  · rcases hh with hh | ⟨_, rfl⟩
    · have := hi.hist_clock k h hh; simp; omega
    · simp
  · intro g k h hg hm
    by_cases e : w = w0
    · subst e; simp; have := (hi.mem_hist g k h hm).2.1; omega
    · simp only [set_ne _ _ e] at hw ⊢; exact hi.pend_newer w hw g k h hg hm
  · intro k h hh hle
    rcases hh with hh | ⟨_, rfl⟩
    · exact hh
    · have := (hi.snap_le r (by rw [hr]; trivial)).1; dsimp only at *; omega

theorem inv_wApply {s : St W R K Sh} (hi : Inv s) (w0 : W) (k0 : K)
    (h1 : (s.w w0).ph = .applying) (h2 : (s.w w0).rem k0) :
    Inv { s with
        w := set s.w w0 { s.w w0 with rem := fun x => x ≠ k0 ∧ (s.w w0).rem x },
        mem := fun g x h => s.mem g x h ∨ (g = s.act ∧ x = k0 ∧ h = (s.w w0).h) } := by
  -- every writer keeps its phase and HLC
  have ph : ∀ w, (set s.w w0 { s.w w0 with rem := fun x => x ≠ k0 ∧ (s.w w0).rem x } w).ph = (s.w w).ph := by
    intro w; by_cases e : w = w0
    · subst e; simp
    · simp only [set_ne _ _ e]
  have hh : ∀ w, (set s.w w0 { s.w w0 with rem := fun x => x ≠ k0 ∧ (s.w w0).rem x } w).h = (s.w w).h := by
    intro w; by_cases e : w = w0
    · subst e; simp
    · simp only [set_ne _ _ e]
  have p0 := hi.pend_h w0 h1
  have nhist := hi.pend_hist w0 k0 h1 h2
  -- the new version is in the active generation, which is not frozen and
  -- whose install has not begun
  have notlo : s.fl.busy → s.lo ≠ s.act := fun h => by have := hi.lo_act.2 h; omega
  have inst_iff : ∀ k h, ({ s with mem := fun g x h => s.mem g x h ∨ (g = s.act ∧ x = k0 ∧ h = (s.w w0).h) } : St W R K Sh).Inst k h ↔ s.Inst k h := by
    intro k h
    constructor
    · rintro (⟨g, hg, hm | ⟨rfl, _, _⟩⟩ | ⟨hd, hm | ⟨he, _, _⟩⟩)
      · exact Or.inl ⟨g, hg, hm⟩
      · have := hi.lo_act.1; simp at hg; omega
      · exact Or.inr ⟨hd, hm⟩
      · exact absurd he (notlo (FPh.done_busy hd))
    · rintro (⟨g, hg, hm⟩ | ⟨hd, hm⟩)
      · exact Or.inl ⟨g, hg, Or.inl hm⟩
      · exact Or.inr ⟨hd, Or.inl hm⟩
  refine { hi with
    pend_h := fun w hw => by simp only [ph] at hw; simp only [hh]; exact hi.pend_h w hw
    pend_hist := fun w k hw hr => ?_
    scan_inv := fun w hw => ?_
    mem_hist := fun g k h hm => ?_
    hist_done := fun k h hh' => ?_
    pend_newer := fun w hw g k h hg hm => ?_
    rot_quiet := fun h w => by simp only [Wr.holds, ph]; exact hi.rot_quiet h w
    gen_order := fun g k h g' k' h' hm hm' hlt => ?_
    frozen_vis := fun g k h hg hm => ?_
    lower_some := fun k h hl => ?_
    lower_none := fun k hl h' hin => hi.lower_none k hl h' ((inst_iff k h').1 hin)
    grace_cur := fun r hr he hg k h hm => ?_
    grace_all := fun r hr g k h hst hm => ?_
    ready_v := fun r hr => ?_ }
  · simp only [ph] at hw; simp only [hh]
    by_cases e : w = w0
    · subst e; simp at hr; exact hi.pend_hist w k hw hr.2
    · simp only [set_ne _ _ e] at hr; exact hi.pend_hist w k hw hr
  · simp only [ph] at hw
    have e : w ≠ w0 := by intro e; subst e; rw [h1] at hw; cases hw
    simp only [set_ne _ _ e]
    refine ⟨(hi.scan_inv w hw).1, fun x hx hsc => ?_⟩
    simp only [ph] at hx; simp only [hh]; exact (hi.scan_inv w hw).2 x hx hsc
  · rcases hm with hm | ⟨rfl, rfl, rfl⟩
    · exact hi.mem_hist g k h hm
    · exact ⟨nhist, p0.2, Nat.le_refl _⟩
  · rcases hi.hist_done k h hh' with ⟨g, hm⟩ | ⟨w, hw, hwh, hr⟩
    · exact Or.inl ⟨g, Or.inl hm⟩
    · by_cases e : w = w0
      · subst e
        by_cases ek : k = k0
        · subst ek; exact Or.inl ⟨s.act, Or.inr ⟨rfl, rfl, hwh.symm⟩⟩
        · exact Or.inr ⟨w, by simp; exact ⟨hw, hwh, ek, hr⟩⟩
      · exact Or.inr ⟨w, by simp only [set_ne _ _ e]; exact ⟨hw, hwh, hr⟩⟩
  · simp only [ph] at hw; simp only [hh]
    rcases hm with hm | ⟨rfl, _, _⟩
    · exact hi.pend_newer w hw g k h hg hm
    · simp at hg
  · rcases hm with hm | ⟨rfl, rfl, rfl⟩ <;> rcases hm' with hm' | ⟨rfl, rfl, rfl⟩
    · exact hi.gen_order g k h g' k' h' hm hm' hlt
    · exact hi.pend_newer w0 h1 g k h hlt hm
    · have := (hi.mem_hist g' k' h' hm').2.2; omega
    · simp at hlt
  · rcases hm with hm | ⟨rfl, _, _⟩
    · exact hi.frozen_vis g k h hg hm
    · simp at hg
  · obtain ⟨hin, hmax⟩ := hi.lower_some k h hl
    exact ⟨(inst_iff k h).2 hin, fun h' hi' => hmax h' ((inst_iff k h').1 hi')⟩
  · rcases hm with hm | ⟨he, _, _⟩
    · exact hi.grace_cur r hr he hg k h hm
    · exact absurd he (notlo (FPh.grace_busy hg))
  · rcases hm with hm | ⟨rfl, _, _⟩
    · exact hi.grace_all r hr g k h hst hm
    · have := hi.started_lt hst; simp at this
  · obtain ⟨a, b, c⟩ := hi.ready_v r hr
    refine ⟨a, b, fun g k h hg hm => ?_⟩
    rcases hm with hm | ⟨rfl, _, rfl⟩
    · exact c g k h hg hm
    · have := (hi.snap_le r (by rw [hr]; trivial)).1; dsimp only at *; omega

theorem inv_wFinish {s : St W R K Sh} (hi : Inv s) (w0 : W)
    (h1 : (s.w w0).ph = .applying) (h2 : ∀ k, ¬ (s.w w0).rem k) :
    Inv { s with w := set s.w w0 { s.w w0 with
        ph := .scan, wt := s.clock, wm := none, scanned := fun _ => False } } := by
  have ap : ∀ w, (set s.w w0 { s.w w0 with ph := .scan, wt := s.clock, wm := none, scanned := fun _ => False } w).ph = .applying →
      w ≠ w0 ∧ (s.w w).ph = .applying := by
    intro w hw; by_cases e : w = w0
    · subst e; simp at hw
    · simp only [set_ne _ _ e] at hw; exact ⟨e, hw⟩
  refine { hi with
    pend_h := fun w hw => by
      obtain ⟨e, hw⟩ := ap w hw; simp only [set_ne _ _ e]; exact hi.pend_h w hw
    pend_hist := fun w k hw hr => by
      obtain ⟨e, hw⟩ := ap w hw; simp only [set_ne _ _ e] at hr ⊢; exact hi.pend_hist w k hw hr
    scan_inv := fun w hw => ?_
    hist_done := fun k h hh => ?_
    pend_newer := fun w hw => by
      obtain ⟨e, hw⟩ := ap w hw; simp only [set_ne _ _ e]; exact hi.pend_newer w hw
    rot_quiet := fun h w hw => ?_ }
  · by_cases e : w = w0
    · subst e; simp
    · simp only [set_ne _ _ e] at hw ⊢
      refine ⟨(hi.scan_inv w hw).1, fun x hx hsc => ?_⟩
      obtain ⟨ex, hx⟩ := ap x hx; simp only [set_ne _ _ ex]; exact (hi.scan_inv w hw).2 x hx hsc
  · rcases hi.hist_done k h hh with A | ⟨w, hw, hwh, hr⟩
    · exact Or.inl A
    · have e : w ≠ w0 := by intro e; subst e; exact h2 k hr
      exact Or.inr ⟨w, by simp only [set_ne _ _ e]; exact ⟨hw, hwh, hr⟩⟩
  · by_cases e : w = w0
    · subst e; simp [Wr.holds] at hw
    · simp only [set_ne _ _ e] at hw; exact hi.rot_quiet h w hw

theorem inv_wScan {s : St W R K Sh} (hi : Inv s) (w0 x0 : W)
    (h1 : (s.w w0).ph = .scan) (_h2 : ¬ (s.w w0).scanned x0) :
    Inv { s with w := set s.w w0 { s.w w0 with
        wm := if (s.w x0).ph = .applying then minO (s.w w0).wm ((s.w x0).h - 1) else (s.w w0).wm,
        scanned := fun y => y = x0 ∨ (s.w w0).scanned y } } := by
  have ph : ∀ w, (set s.w w0 { s.w w0 with
        wm := if (s.w x0).ph = .applying then minO (s.w w0).wm ((s.w x0).h - 1) else (s.w w0).wm,
        scanned := fun y => y = x0 ∨ (s.w w0).scanned y } w).ph = (s.w w).ph ∧
      (set s.w w0 { s.w w0 with
        wm := if (s.w x0).ph = .applying then minO (s.w w0).wm ((s.w x0).h - 1) else (s.w w0).wm,
        scanned := fun y => y = x0 ∨ (s.w w0).scanned y } w).h = (s.w w).h ∧
      (set s.w w0 { s.w w0 with
        wm := if (s.w x0).ph = .applying then minO (s.w w0).wm ((s.w x0).h - 1) else (s.w w0).wm,
        scanned := fun y => y = x0 ∨ (s.w w0).scanned y } w).rem = (s.w w).rem := by
    intro w; by_cases e : w = w0
    · subst e; simp
    · simp only [set_ne _ _ e]; simp
  refine { hi with
    pend_h := fun w hw => by simp only [(ph w).1] at hw; simp only [(ph w).2.1]; exact hi.pend_h w hw
    pend_hist := fun w k hw hr => by
      simp only [(ph w).1] at hw; simp only [(ph w).2.2] at hr; simp only [(ph w).2.1]
      exact hi.pend_hist w k hw hr
    scan_inv := fun w hw => ?_
    hist_done := fun k h hh => ?_
    pend_newer := fun w hw => by
      simp only [(ph w).1] at hw; simp only [(ph w).2.1]; exact hi.pend_newer w hw
    rot_quiet := fun h w => by simp only [Wr.holds, (ph w).1]; exact hi.rot_quiet h w }
  · simp only [(ph w).1] at hw
    by_cases e : w = w0
    · subst e
      simp only [set_same]
      refine ⟨(hi.scan_inv w h1).1, fun x hx hsc => ?_⟩
      simp only [(ph x).1] at hx; simp only [(ph x).2.1]
      have hx0 := (hi.pend_h x hx).1
      rcases hsc with rfl | hsc
      · simp only [hx, ite_true]
        obtain ⟨m, hm, hle⟩ := minO_le (s.w w).wm ((s.w x).h - 1)
        exact Or.inr ⟨m, hm, by omega⟩
      · rcases (hi.scan_inv w h1).2 x hx hsc with h | ⟨m, hm, hlt⟩
        · exact Or.inl h
        · right
          split
          · rw [hm]; obtain ⟨m', h', hle⟩ := minO_le_old m ((s.w x0).h - 1); exact ⟨m', h', by omega⟩
          · exact ⟨m, hm, hlt⟩
    · simp only [set_ne _ _ e]
      refine ⟨(hi.scan_inv w hw).1, fun x hx hsc => ?_⟩
      simp only [(ph x).1] at hx; simp only [(ph x).2.1]; exact (hi.scan_inv w hw).2 x hx hsc
  · rcases hi.hist_done k h hh with A | ⟨w, hw, hwh, hr⟩
    · exact Or.inl A
    · exact Or.inr ⟨w, by simp only [(ph w).1, (ph w).2.1, (ph w).2.2]; exact ⟨hw, hwh, hr⟩⟩

theorem inv_wPub {s : St W R K Sh} (hi : Inv s) (w0 : W)
    (h1 : (s.w w0).ph = .scan) (h2 : ∀ x, (s.w w0).scanned x) :
    Inv { s with w := set s.w w0 { s.w w0 with ph := .wait },
                 visible := max s.visible (minv (s.w w0).wt (s.w w0).wm) } := by
  have ap : ∀ w, (set s.w w0 { s.w w0 with ph := .wait } w).ph = .applying →
      w ≠ w0 ∧ (s.w w).ph = .applying := by
    intro w hw; by_cases e : w = w0
    · subst e; simp at hw
    · simp only [set_ne _ _ e] at hw; exact ⟨e, hw⟩
  have wt0 := (hi.scan_inv w0 h1).1
  have mle := minv_le_wt (s.w w0).wt (s.w w0).wm
  have vc := hi.vis_clock
  refine { hi with
    vis_clock := by (try dsimp only); omega
    ret_vis := by have := hi.ret_vis; (try dsimp only); omega
    pend_h := fun w hw => ?_
    pend_hist := fun w k hw hr => by
      obtain ⟨e, hw⟩ := ap w hw; simp only [set_ne _ _ e] at hr ⊢; exact hi.pend_hist w k hw hr
    scan_inv := fun w hw => ?_
    hist_done := fun k h hh => ?_
    pend_newer := fun w hw => by
      obtain ⟨e, hw⟩ := ap w hw; simp only [set_ne _ _ e]; exact hi.pend_newer w hw
    rot_quiet := fun h w hw => ?_
    swap_clock := fun h => by have := hi.swap_clock h; (try dsimp only); omega
    frozen_vis := fun g k h hg hm => by have := hi.frozen_vis g k h hg hm; (try dsimp only); omega
    grace_cur := fun r hr he hg k h hm => hi.grace_cur r hr he hg k h hm
    snap_le := fun r hr => by have := hi.snap_le r hr; (try dsimp only); omega }
  · obtain ⟨e, hw⟩ := ap w hw; simp only [set_ne _ _ e]
    have := hi.pend_h w hw
    rcases (hi.scan_inv w0 h1).2 w hw (h2 w) with h | ⟨m, hm, hlt⟩
    · (try dsimp only); omega
    · have := minv_le_m (s.w w0).wt m; rw [← hm] at this; (try dsimp only); omega
  · have e : w ≠ w0 := by intro e; subst e; simp at hw
    simp only [set_ne _ _ e] at hw ⊢
    refine ⟨(hi.scan_inv w hw).1, fun x hx hsc => ?_⟩
    obtain ⟨ex, hx⟩ := ap x hx; simp only [set_ne _ _ ex]; exact (hi.scan_inv w hw).2 x hx hsc
  · rcases hi.hist_done k h hh with A | ⟨w, hw, hwh, hr⟩
    · exact Or.inl A
    · have e : w ≠ w0 := by intro e; subst e; rw [h1] at hw; cases hw
      exact Or.inr ⟨w, by simp only [set_ne _ _ e]; exact ⟨hw, hwh, hr⟩⟩
  · by_cases e : w = w0
    · subst e; simp [Wr.holds] at hw
    · simp only [set_ne _ _ e] at hw; exact hi.rot_quiet h w hw

theorem inv_wRet {s : St W R K Sh} (hi : Inv s) (w0 : W)
    (h1 : (s.w w0).ph = .wait) (h2 : (s.w w0).h ≤ s.visible) :
    Inv { s with w := set s.w w0 { s.w w0 with ph := .idle },
                 retMax := max s.retMax (s.w w0).h } := by
  have ap : ∀ w, (set s.w w0 { s.w w0 with ph := .idle } w).ph = .applying →
      w ≠ w0 ∧ (s.w w).ph = .applying := by
    intro w hw; by_cases e : w = w0
    · subst e; simp at hw
    · simp only [set_ne _ _ e] at hw; exact ⟨e, hw⟩
  refine { hi with
    ret_vis := by have := hi.ret_vis; (try dsimp only); omega
    pend_h := fun w hw => by obtain ⟨e, hw⟩ := ap w hw; simp only [set_ne _ _ e]; exact hi.pend_h w hw
    pend_hist := fun w k hw hr => by
      obtain ⟨e, hw⟩ := ap w hw; simp only [set_ne _ _ e] at hr ⊢; exact hi.pend_hist w k hw hr
    scan_inv := fun w hw => ?_
    hist_done := fun k h hh => ?_
    pend_newer := fun w hw => by
      obtain ⟨e, hw⟩ := ap w hw; simp only [set_ne _ _ e]; exact hi.pend_newer w hw
    rot_quiet := fun h w hw => ?_
    snap_le := fun r hr => hi.snap_le r hr }
  · have e : w ≠ w0 := by intro e; subst e; simp at hw
    simp only [set_ne _ _ e] at hw ⊢
    refine ⟨(hi.scan_inv w hw).1, fun x hx hsc => ?_⟩
    obtain ⟨ex, hx⟩ := ap x hx; simp only [set_ne _ _ ex]; exact (hi.scan_inv w hw).2 x hx hsc
  · rcases hi.hist_done k h hh with A | ⟨w, hw, hwh, hr⟩
    · exact Or.inl A
    · have e : w ≠ w0 := by intro e; subst e; rw [h1] at hw; cases hw
      exact Or.inr ⟨w, by simp only [set_ne _ _ e]; exact ⟨hw, hwh, hr⟩⟩
  · by_cases e : w = w0
    · subst e; simp [Wr.holds] at hw
    · simp only [set_ne _ _ e] at hw; exact hi.rot_quiet h w hw

/-! ### Readers -/

/-- The fields of `Inv` about readers, for a step that changes only reader
`r0`: reader `r0` is checked by `h0`; every other reader by `hi`. -/
theorem inv_reader {s : St W R K Sh} (hi : Inv s) (r0 : R) (v : Rd K Sh)
    (he : (v.ph.isCounted ∨ v.ph = .loaded) → v.e ≤ s.epoch)
    (hp : v.ph.isPassed → v.e = s.epoch ∨ (v.e + 1 = s.epoch ∧ ∃ F, s.fl = .wait F ∧ F v.sh))
    (hgc : v.ph.hasS → v.e = s.epoch → s.fl.grace → ∀ k h, s.mem s.lo k h → h ≤ v.S)
    (hga : v.ph.hasS → ∀ g k h, s.Started g → s.mem g k h → h ≤ v.S)
    (hs : v.ph.hasS → v.S ≤ s.visible ∧ v.rmin ≤ v.S)
    (hr : v.ph = .ready → v.vlo ≤ s.lo ∧ v.vlo ≤ v.vact ∧
      ∀ g k h, v.vact < g → s.mem g k h → v.S < h)
    (hl : ∀ k res, v.ph = .ready → v.lk = some (k, res) → s.Newest k v.S res) :
    Inv { s with r := set s.r r0 v } := by
  have pick : ∀ r, set s.r r0 v r = (if r = r0 then v else s.r r) := fun _ => rfl
  refine { hi with
    epoch_le := fun r h => ?_
    passed_e := fun r h => ?_
    grace_cur := fun r h => ?_
    grace_all := fun r h => ?_
    snap_le := fun r h => ?_
    ready_v := fun r h => ?_
    lk_ok := fun r k res h => ?_ }
  all_goals
    by_cases e : r = r0
    · subst e; simp only [set_same] at *
      first | exact he h | exact hp h | exact hgc h | exact hga h | exact hs h | exact hr h
            | exact hl k res h
    · simp only [set_ne _ _ e] at *
      first | exact hi.epoch_le r h | exact hi.passed_e r h | exact hi.grace_cur r h
            | exact hi.grace_all r h | exact hi.snap_le r h | exact hi.ready_v r h
            | exact hi.lk_ok r k res h

theorem inv_rLoad {s : St W R K Sh} (hi : Inv s) (r0 : R) (_h1 : (s.r r0).ph = .idle) :
    Inv { s with r := set s.r r0 { s.r r0 with ph := .loaded, e := s.epoch } } :=
  inv_reader hi r0 _ (fun _ => Nat.le_refl _)
    (by simp [RPh.isPassed]) (by simp [RPh.hasS]) (by simp [RPh.hasS]) (by simp [RPh.hasS])
    (by simp) (by simp)

theorem inv_rInc {s : St W R K Sh} (hi : Inv s) (r0 : R) (sh : Sh) (h1 : (s.r r0).ph = .loaded) :
    Inv { s with r := set s.r r0 { s.r r0 with ph := .counted, sh := sh } } :=
  inv_reader hi r0 _ (fun _ => hi.epoch_le r0 (Or.inr h1))
    (by simp [RPh.isPassed]) (by simp [RPh.hasS]) (by simp [RPh.hasS]) (by simp [RPh.hasS])
    (by simp) (by simp)

theorem inv_rOk {s : St W R K Sh} (hi : Inv s) (r0 : R) (h1 : (s.r r0).ph = .counted)
    (h2 : (s.r r0).e = s.epoch) :
    Inv { s with r := set s.r r0 { s.r r0 with ph := .passed } } :=
  inv_reader hi r0 _ (fun _ => hi.epoch_le r0 (Or.inl (by rw [h1]; trivial)))
    (fun _ => Or.inl h2) (by simp [RPh.hasS]) (by simp [RPh.hasS]) (by simp [RPh.hasS])
    (by simp) (by simp)

theorem inv_rFail {s : St W R K Sh} (hi : Inv s) (r0 : R) :
    Inv { s with r := set s.r r0 { s.r r0 with ph := .idle } } :=
  inv_reader hi r0 _ (by simp [RPh.isCounted])
    (by simp [RPh.isPassed]) (by simp [RPh.hasS]) (by simp [RPh.hasS]) (by simp [RPh.hasS])
    (by simp) (by simp)

theorem inv_rSnap {s : St W R K Sh} (hi : Inv s) (r0 : R) (h1 : (s.r r0).ph = .passed) :
    Inv { s with r := set s.r r0 { s.r r0 with ph := .snapped, S := s.visible, rmin := s.retMax } } := by
  have hp : (s.r r0).ph.isPassed := by rw [h1]; trivial
  exact inv_reader hi r0 _
    (fun _ => hi.epoch_le r0 (Or.inl (RPh.passed_counted hp)))
    (fun _ => hi.passed_e r0 hp)
    (fun _ _ hg k h hm => hi.frozen_vis s.lo k h (hi.lo_act.2 (FPh.grace_busy hg)) hm)
    (fun _ g k h hst hm => hi.frozen_vis g k h (hi.started_lt hst) hm)
    (fun _ => ⟨Nat.le_refl _, hi.ret_vis⟩) (by simp) (by simp)

theorem inv_rVer {s : St W R K Sh} (hi : Inv s) (r0 : R) (h1 : (s.r r0).ph = .snapped) :
    Inv { s with r := set s.r r0 { s.r r0 with ph := .ready, vact := s.act, vlo := s.lo, lk := none } } := by
  have hs : (s.r r0).ph.hasS := by rw [h1]; trivial
  exact inv_reader hi r0 _
    (fun _ => hi.epoch_le r0 (Or.inl (RPh.passed_counted (RPh.hasS_passed hs))))
    (fun _ => hi.passed_e r0 (RPh.hasS_passed hs))
    (fun _ => hi.grace_cur r0 hs) (fun _ => hi.grace_all r0 hs) (fun _ => hi.snap_le r0 hs)
    (fun _ => ⟨Nat.le_refl _, hi.lo_act.1, fun g k h hg hm => by
      have := (hi.mem_hist g k h hm).2.2; simp at hg; omega⟩)
    (by simp)

theorem inv_rLook {s : St W R K Sh} (hi : Inv s) (r0 : R) (k0 : K) (res0 : Option Nat)
    (h1 : (s.r r0).ph = .ready) (h2 : s.Lookup (s.r r0).vlo (s.r r0).vact (s.r r0).S k0 res0) :
    Inv { s with r := set s.r r0 { s.r r0 with lk := some (k0, res0) } } := by
  have hs : (s.r r0).ph.hasS := by rw [h1]; trivial
  exact inv_reader hi r0 _
    (fun _ => hi.epoch_le r0 (Or.inl (RPh.passed_counted (RPh.hasS_passed hs))))
    (fun _ => hi.passed_e r0 (RPh.hasS_passed hs))
    (fun _ => hi.grace_cur r0 hs) (fun _ => hi.grace_all r0 hs) (fun _ => hi.snap_le r0 hs)
    (fun _ => hi.ready_v r0 h1)
    (fun k res _ hl => by
      simp at hl; obtain ⟨rfl, rfl⟩ := hl; exact lookup_newest hi h1 h2)

theorem inv_rUnreg {s : St W R K Sh} (hi : Inv s) (r0 : R) :
    Inv { s with r := set s.r r0 { s.r r0 with ph := .idle, lk := none } } :=
  inv_reader hi r0 _ (by simp [RPh.isCounted])
    (by simp [RPh.isPassed]) (by simp [RPh.hasS]) (by simp [RPh.hasS]) (by simp [RPh.hasS])
    (by simp) (by simp)

/-! ### The rotator -/

theorem inv_rtStart {s : St W R K Sh} (hi : Inv s) (_h1 : s.rot = .idle) :
    Inv { s with rot := .stop } :=
  { hi with
    rot_quiet := by intro h; simp at h
    swap_clock := by intro h; simp at h }

theorem inv_rtWait {s : St W R K Sh} (hi : Inv s) (_h1 : s.rot = .stop) (h2 : ∀ w, ¬ (s.w w).holds) :
    Inv { s with rot := .vis } :=
  { hi with
    rot_quiet := fun _ => h2
    swap_clock := by intro h; simp at h }

theorem inv_rtVis {s : St W R K Sh} (hi : Inv s) (h1 : s.rot = .vis) :
    Inv { s with rot := .swap, visible := max s.visible s.clock } := by
  have quiet := hi.rot_quiet (Or.inl h1)
  have vc := hi.vis_clock
  exact { hi with
    vis_clock := by dsimp only; omega
    ret_vis := by have := hi.ret_vis; dsimp only; omega
    pend_h := fun w hw => absurd (Or.inr hw) (quiet w)
    rot_quiet := fun _ => quiet
    swap_clock := fun _ => by dsimp only; omega
    frozen_vis := fun g k h hg hm => by have := hi.frozen_vis g k h hg hm; dsimp only; omega
    snap_le := fun r hr => by have := hi.snap_le r hr; dsimp only; omega }

theorem inv_rtSwap {s : St W R K Sh} (hi : Inv s) (h1 : s.rot = .swap) :
    Inv { s with rot := .rel, act := s.act + 1 } := by
  have quiet := hi.rot_quiet (Or.inr (Or.inl h1))
  have sc := hi.swap_clock h1
  exact { hi with
    mem_hist := fun g k h hm => by
      obtain ⟨a, b, c⟩ := hi.mem_hist g k h hm; exact ⟨a, b, by dsimp only; omega⟩
    pend_newer := fun w hw => absurd (Or.inr hw) (quiet w)
    rot_quiet := fun _ => quiet
    swap_clock := by intro h; simp at h
    frozen_vis := fun g k h hg hm => by
      dsimp only at hg ⊢
      by_cases e : g < s.act
      · exact hi.frozen_vis g k h e hm
      · have := (hi.mem_hist g k h hm).2.1; omega
    lo_act := by have := hi.lo_act; dsimp only; omega }

theorem inv_rtRel {s : St W R K Sh} (hi : Inv s) (_h1 : s.rot = .rel) :
    Inv { s with rot := .idle } :=
  { hi with
    rot_quiet := by intro h; simp at h
    swap_clock := by intro h; simp at h }

/-! ### The flusher -/

/-- `Inst` and `Started` depend on the flusher only through `done` and
`installing`. -/
theorem inst_congr {s s' : St W R K Sh} (hlo : s'.lo = s.lo) (hmem : s'.mem = s.mem)
    (hd : ∀ k, s'.fl.done k ↔ s.fl.done k) (k : K) (h : Nat) : s'.Inst k h ↔ s.Inst k h := by
  unfold St.Inst; rw [hlo, hmem, hd]

theorem started_congr {s s' : St W R K Sh} (hlo : s'.lo = s.lo)
    (hd : s'.fl.installing ↔ s.fl.installing) (g : Nat) : s'.Started g ↔ s.Started g := by
  unfold St.Started; rw [hlo, hd]

/-- A flusher step that changes only `fl` (and maybe the epoch) and keeps
`done`. -/
theorem inv_fl {s : St W R K Sh} (hi : Inv s) (fl' : FPh K Sh) (ep : Nat)
    (hep : s.epoch ≤ ep)
    (hd : ∀ k, fl'.done k ↔ s.fl.done k)
    (hb : fl'.busy → s.lo < s.act)
    (hp : ∀ r, (s.r r).ph.isPassed →
      (s.r r).e = ep ∨ ((s.r r).e + 1 = ep ∧ ∃ F, fl' = .wait F ∧ F (s.r r).sh))
    (hgc : ∀ r, (s.r r).ph.hasS → (s.r r).e = ep → fl'.grace → ∀ k h, s.mem s.lo k h → h ≤ (s.r r).S)
    (hga : ∀ r, (s.r r).ph.hasS → ∀ g k h,
      (g < s.lo ∨ (g = s.lo ∧ fl'.installing)) → s.mem g k h → h ≤ (s.r r).S) :
    Inv { s with fl := fl', epoch := ep } := by
  have ii := inst_congr (s := s) (s' := { s with fl := fl', epoch := ep }) rfl rfl hd
  exact { hi with
    lo_act := ⟨hi.lo_act.1, hb⟩
    lower_some := fun k h hl => by
      obtain ⟨a, b⟩ := hi.lower_some k h hl
      exact ⟨(ii k h).2 a, fun h' x => b h' ((ii k h').1 x)⟩
    lower_none := fun k hl h' x => hi.lower_none k hl h' ((ii k h').1 x)
    epoch_le := fun r h => by have := hi.epoch_le r h; dsimp only; omega
    passed_e := hp
    grace_cur := hgc
    grace_all := hga }

theorem inv_fStart {s : St W R K Sh} (hi : Inv s) (h1 : s.fl = .idle) (h2 : s.lo < s.act) :
    Inv { s with fl := .flip } := by
  have := inv_fl hi .flip s.epoch (Nat.le_refl _) (by rw [h1]; simp [FPh.done]) (fun _ => h2)
    (fun r hr => by
      rcases hi.passed_e r hr with h | ⟨_, F, hF, _⟩
      · exact Or.inl h
      · rw [h1] at hF; cases hF)
    (by simp [FPh.grace])
    (fun r hr g k h hg hm => hi.grace_all r hr g k h (by simp [FPh.installing] at hg; exact Or.inl hg) hm)
  exact this

theorem inv_fFlip {s : St W R K Sh} (hi : Inv s) (h1 : s.fl = .flip) :
    Inv { s with fl := .wait (fun _ => True), epoch := s.epoch + 1 } :=
  inv_fl hi _ _ (by omega) (by rw [h1]; simp [FPh.done])
    (fun _ => hi.lo_act.2 (by rw [h1]; trivial))
    (fun r hr => by
      rcases hi.passed_e r hr with h | ⟨_, F, hF, _⟩
      · exact Or.inr ⟨by omega, _, rfl, trivial⟩
      · rw [h1] at hF; cases hF)
    (fun r hr he _ => by
      have := hi.epoch_le r (Or.inl (RPh.passed_counted (RPh.hasS_passed hr))); omega)
    (fun r hr g k h hg hm => hi.grace_all r hr g k h (by simp [FPh.installing] at hg; exact Or.inl hg) hm)

theorem inv_fScan {s : St W R K Sh} (hi : Inv s) (F : Sh → Prop) (sh : Sh) (h1 : s.fl = .wait F)
    (h2 : ∀ r, (s.r r).ph.isCounted → par (s.r r).e = par (s.epoch - 1) → (s.r r).sh ≠ sh) :
    Inv { s with fl := .wait (fun x => x ≠ sh ∧ F x) } := by
  have := inv_fl hi (.wait (fun x => x ≠ sh ∧ F x)) s.epoch (Nat.le_refl _)
    (by rw [h1]; simp [FPh.done])
    (fun _ => hi.lo_act.2 (by rw [h1]; trivial))
    (fun r hr => by
      rcases hi.passed_e r hr with h | ⟨he, F', hF, hs⟩
      · exact Or.inl h
      · rw [h1] at hF; cases hF
        refine Or.inr ⟨he, _, rfl, h2 r (RPh.passed_counted hr) ?_, hs⟩
        unfold par; rw [← he]; simp)
    (fun r hr he _ => hi.grace_cur r hr he (by rw [h1]; trivial))
    (fun r hr g k h hg hm => hi.grace_all r hr g k h (by simp [FPh.installing] at hg; exact Or.inl hg) hm)
  exact this

theorem inv_fRestart {s : St W R K Sh} (hi : Inv s) (F : Sh → Prop) (h1 : s.fl = .wait F) :
    Inv { s with fl := .wait (fun _ => True) } := by
  have := inv_fl hi (.wait (fun _ => True)) s.epoch (Nat.le_refl _)
    (by rw [h1]; simp [FPh.done])
    (fun _ => hi.lo_act.2 (by rw [h1]; trivial))
    (fun r hr => by
      rcases hi.passed_e r hr with h | ⟨he, _, _, _⟩
      · exact Or.inl h
      · exact Or.inr ⟨he, _, rfl, trivial⟩)
    (fun r hr he _ => hi.grace_cur r hr he (by rw [h1]; trivial))
    (fun r hr g k h hg hm => hi.grace_all r hr g k h (by simp [FPh.installing] at hg; exact Or.inl hg) hm)
  exact this

/-- The grace period is over: every reader past its check registered after
the flip, so its snapshot covers the generation about to be installed. -/
theorem inv_fWaitDone {s : St W R K Sh} (hi : Inv s) (F : Sh → Prop) (h1 : s.fl = .wait F)
    (h2 : ∀ x, ¬ F x) :
    Inv { s with fl := .inst (fun _ => False) } := by
  have cur : ∀ r, (s.r r).ph.isPassed → (s.r r).e = s.epoch := fun r hr => by
    rcases hi.passed_e r hr with h | ⟨_, F', hF, hs⟩
    · exact h
    · rw [h1] at hF; cases hF; exact absurd hs (h2 _)
  have := inv_fl hi (.inst (fun _ => False)) s.epoch (Nat.le_refl _)
    (by rw [h1]; simp [FPh.done])
    (fun _ => hi.lo_act.2 (by rw [h1]; trivial))
    (fun r hr => Or.inl (cur r hr))
    (fun r hr he _ => hi.grace_cur r hr he (by rw [h1]; trivial))
    (fun r hr g k h hg hm => by
      rcases hg with hg | ⟨rfl, _⟩
      · exact hi.grace_all r hr g k h (Or.inl hg) hm
      · exact hi.grace_cur r hr (cur r (RPh.hasS_passed hr)) (by rw [h1]; trivial) k h hm)
  exact this

theorem inv_fInst {s : St W R K Sh} (hi : Inv s) (D : K → Prop) (k0 : K) (lw : K → Option Nat)
    (h1 : s.fl = .inst D) (h2 : ¬ D k0) (h3 : NewLower s k0 lw) :
    Inv { s with fl := .inst (fun x => x = k0 ∨ D x), lower := lw } := by
  have notwait : ∀ r, (s.r r).ph.isPassed → (s.r r).e = s.epoch := fun r hr => by
    rcases hi.passed_e r hr with h | ⟨_, F', hF, _⟩
    · exact h
    · rw [h1] at hF; cases hF
  -- the Inst of the new state, against the old
  have inst' : ∀ k h, ({ s with fl := .inst (fun x => x = k0 ∨ D x), lower := lw } : St W R K Sh).Inst k h ↔
      ((∃ g, g < s.lo ∧ s.mem g k h) ∨ ((k = k0 ∨ D k) ∧ s.mem s.lo k h)) := by
    intro k h; simp [St.Inst, FPh.done]
  have old : ∀ k h, s.Inst k h ↔ ((∃ g, g < s.lo ∧ s.mem g k h) ∨ (D k ∧ s.mem s.lo k h)) := by
    intro k h; simp [St.Inst, FPh.done, h1]
  have other : ∀ k h, k ≠ k0 →
      (({ s with fl := .inst (fun x => x = k0 ∨ D x), lower := lw } : St W R K Sh).Inst k h ↔ s.Inst k h) := by
    intro k h e; rw [inst', old]; simp [e]
  have lwk : ∀ k, k ≠ k0 → lw k = s.lower k := by
    intro k e; rcases h3 with ⟨_, _, _, rfl⟩ | ⟨_, rfl⟩
    · simp [e]
    · rfl
  have busy := hi.lo_act.2 (by rw [h1]; trivial)
  refine { hi with
    lo_act := ⟨hi.lo_act.1, fun _ => busy⟩
    lower_some := fun k h hl => ?_
    lower_none := fun k hl h' hin => ?_
    passed_e := fun r hr => Or.inl (notwait r hr)
    grace_cur := fun r hr he _ => hi.grace_cur r hr he (by rw [h1]; trivial)
    grace_all := fun r hr g k h hg hm => hi.grace_all r hr g k h (by
      rcases hg with hg | ⟨hg, _⟩
      · exact Or.inl hg
      · exact Or.inr ⟨hg, by rw [h1]; trivial⟩) hm }
  · by_cases e : k = k0
    · subst e
      rcases h3 with ⟨hmax, hm, hmaxp, rfl⟩ | ⟨hnone, rfl⟩
      · have hl' : some hmax = some h := by simpa using hl
        cases hl'
        refine ⟨(inst' k _).2 (Or.inr ⟨Or.inl rfl, hm⟩), fun h' x => ?_⟩
        rcases (inst' k h').1 x with ⟨g, hg, hm'⟩ | ⟨_, hm'⟩
        · exact Nat.le_of_lt (hi.gen_order g k h' s.lo k _ hm' hm hg)
        · exact hmaxp h' hm'
      · obtain ⟨a, b⟩ := hi.lower_some k h hl
        refine ⟨(inst' k h).2 ?_, fun h' x => b h' ((old k h').2 ?_)⟩
        · rcases (old k h).1 a with y | ⟨d, m⟩
          · exact Or.inl y
          · exact Or.inr ⟨Or.inr d, m⟩
        · rcases (inst' k h').1 x with y | ⟨_, m⟩
          · exact Or.inl y
          · exact absurd m (hnone h')
    · have hl' : s.lower k = some h := by rw [← lwk k e]; exact hl
      obtain ⟨a, b⟩ := hi.lower_some k h hl'
      exact ⟨(other k h e).2 a, fun h' x => b h' ((other k h' e).1 x)⟩
  · by_cases e : k = k0
    · subst e
      rcases h3 with ⟨hmax, _, _, rfl⟩ | ⟨hnone, rfl⟩
      · simp at hl
      · rcases (inst' k h').1 hin with x | ⟨_, hm⟩
        · exact hi.lower_none k hl h' (Or.inl x)
        · exact hnone h' hm
    · have hl' : s.lower k = none := by rw [← lwk k e]; exact hl
      exact hi.lower_none k hl' h' ((other k h' e).1 hin)

theorem inv_fDone {s : St W R K Sh} (hi : Inv s) (D : K → Prop) (h1 : s.fl = .inst D)
    (h2 : ∀ k, D k) : Inv { s with fl := .drop } := by
  have := inv_fl hi .drop s.epoch (Nat.le_refl _)
    (by rw [h1]; simp [FPh.done, h2])
    (fun _ => hi.lo_act.2 (by rw [h1]; trivial))
    (fun r hr => by
      rcases hi.passed_e r hr with h | ⟨_, F, hF, _⟩
      · exact Or.inl h
      · rw [h1] at hF; cases hF)
    (fun r hr he _ => hi.grace_cur r hr he (by rw [h1]; trivial))
    (fun r hr g k h hg hm => hi.grace_all r hr g k h (by
      rcases hg with hg | ⟨hg, _⟩
      · exact Or.inl hg
      · exact Or.inr ⟨hg, by rw [h1]; trivial⟩) hm)
  exact this

theorem inv_fDrop {s : St W R K Sh} (hi : Inv s) (h1 : s.fl = .drop) :
    Inv { s with fl := .idle, lo := s.lo + 1 } := by
  have busy := hi.lo_act.2 (by rw [h1]; trivial)
  have ii : ∀ k h, ({ s with fl := .idle, lo := s.lo + 1 } : St W R K Sh).Inst k h ↔ s.Inst k h := by
    intro k h
    simp only [St.Inst, FPh.done, h1, true_and]
    constructor
    · rintro (⟨g, hg, hm⟩ | ⟨⟨⟩, _⟩)
      by_cases e : g = s.lo
      · subst e; exact Or.inr hm
      · exact Or.inl ⟨g, by omega, hm⟩
    · rintro (⟨g, hg, hm⟩ | hm)
      · exact Or.inl ⟨g, by omega, hm⟩
      · exact Or.inl ⟨s.lo, by omega, hm⟩
  exact { hi with
    lo_act := ⟨by dsimp only; omega, fun h => by simp [FPh.busy] at h⟩
    lower_some := fun k h hl => by
      obtain ⟨a, b⟩ := hi.lower_some k h hl
      exact ⟨(ii k h).2 a, fun h' x => b h' ((ii k h').1 x)⟩
    lower_none := fun k hl h' x => hi.lower_none k hl h' ((ii k h').1 x)
    passed_e := fun r hr => by
      rcases hi.passed_e r hr with h | ⟨_, F, hF, _⟩
      · exact Or.inl h
      · rw [h1] at hF; cases hF
    grace_cur := fun r hr he hg => by simp [FPh.grace] at hg
    grace_all := fun r hr g k h hg hm => hi.grace_all r hr g k h (by
      rcases hg with hg | ⟨_, hg⟩
      · by_cases e : g = s.lo
        · exact Or.inr ⟨e, by rw [h1]; trivial⟩
        · exact Or.inl (by dsimp only at hg; omega)
      · simp [FPh.installing] at hg) hm
    ready_v := fun r hr => by
      obtain ⟨a, b, c⟩ := hi.ready_v r hr; exact ⟨by dsimp only; omega, b, c⟩ }

/-! ## The invariant holds in every reachable state -/

theorem inv_step {s s' : St W R K Sh} (hi : Inv s) (hs : Step s s') : Inv s' := by
  cases hs with
  | wStart w ks h1 h2 => exact inv_wStart hi w ks h1 h2
  | wReserve w h1 => exact inv_wReserve hi w h1
  | wApply w k h1 h2 => exact inv_wApply hi w k h1 h2
  | wFinish w h1 h2 => exact inv_wFinish hi w h1 h2
  | wScan w x h1 h2 => exact inv_wScan hi w x h1 h2
  | wPub w h1 h2 => exact inv_wPub hi w h1 h2
  | wRet w h1 h2 => exact inv_wRet hi w h1 h2
  | rLoad r h1 => exact inv_rLoad hi r h1
  | rInc r sh h1 => exact inv_rInc hi r sh h1
  | rOk r h1 h2 => exact inv_rOk hi r h1 h2
  | rFail r _ _ => exact inv_rFail hi r
  | rSnap r h1 => exact inv_rSnap hi r h1
  | rVer r h1 => exact inv_rVer hi r h1
  | rLook r k res h1 h2 => exact inv_rLook hi r k res h1 h2
  | rUnreg r _ => exact inv_rUnreg hi r
  | rtStart h1 => exact inv_rtStart hi h1
  | rtWait h1 h2 => exact inv_rtWait hi h1 h2
  | rtVis h1 => exact inv_rtVis hi h1
  | rtSwap h1 => exact inv_rtSwap hi h1
  | rtRel h1 => exact inv_rtRel hi h1
  | fStart h1 h2 => exact inv_fStart hi h1 h2
  | fFlip h1 => exact inv_fFlip hi h1
  | fScan F sh h1 h2 => exact inv_fScan hi F sh h1 h2
  | fRestart F h1 => exact inv_fRestart hi F h1
  | fWaitDone F h1 h2 => exact inv_fWaitDone hi F h1 h2
  | fInst D k lw h1 h2 h3 => exact inv_fInst hi D k lw h1 h2 h3
  | fDone D h1 h2 => exact inv_fDone hi D h1 h2
  | fDrop h1 => exact inv_fDrop hi h1

theorem inv_init {s : St W R K Sh} (h : Init s) : Inv s := by
  obtain ⟨hw, hr, hrot, hfl, hc, hv, hret, _, hact, hlo, hmem, hlow, hhist⟩ := h
  have nomem : ∀ k h, ¬ s.Inst k h := by
    rintro k h (⟨g, _, hm⟩ | ⟨_, hm⟩) <;> exact hmem _ _ _ hm
  exact {
    vis_clock := by omega
    ret_vis := by omega
    pend_h := fun w h => by rw [hw w] at h; cases h
    pend_hist := fun w _ h => by rw [hw w] at h; cases h
    scan_inv := fun w h => by rw [hw w] at h; cases h
    mem_hist := fun g k h hm => absurd hm (hmem g k h)
    hist_done := fun k h hh => absurd hh (hhist k h)
    hist_clock := fun k h hh => absurd hh (hhist k h)
    pend_newer := fun w h => by rw [hw w] at h; cases h
    rot_quiet := fun h => by rw [hrot] at h; simp at h
    swap_clock := fun h => by rw [hrot] at h; cases h
    gen_order := fun g k h _ _ _ hm => absurd hm (hmem g k h)
    frozen_vis := fun g k h _ hm => absurd hm (hmem g k h)
    lo_act := ⟨by omega, fun h => by rw [hfl] at h; cases h⟩
    lower_some := fun k h hl => by rw [hlow k] at hl; cases hl
    lower_none := fun k _ h' => nomem k h'
    epoch_le := fun r h => by rw [hr r] at h; simp [RPh.isCounted] at h
    passed_e := fun r h => by rw [hr r] at h; cases h
    grace_cur := fun r h => by rw [hr r] at h; cases h
    grace_all := fun r h => by rw [hr r] at h; cases h
    snap_le := fun r h => by rw [hr r] at h; cases h
    ready_v := fun r h => by rw [hr r] at h; cases h
    lk_ok := fun r _ _ h => by rw [hr r] at h; cases h }

theorem reach_inv {s : St W R K Sh} (h : Reach s) : Inv s := by
  induction h with
  | init _ h => exact inv_init h
  | step _ _ _ hs ih => exact inv_step ih hs

/-! ## The properties -/

/-- Snapshot reads, and so atomic batches: every lookup a reader has made
returned what its key held at the reader's snapshot. -/
theorem snapshot_reads {s : St W R K Sh} (h : Reach s) {r : R} {k : K} {res : Option Nat}
    (hr : (s.r r).ph = .ready) (hl : (s.r r).lk = some (k, res)) :
    s.Newest k (s.r r).S res :=
  (reach_inv h).lk_ok r k res hr hl

/-- A snapshot includes every write that had returned when it was taken. -/
theorem read_after_return {s : St W R K Sh} (h : Reach s) {r : R} (hr : (s.r r).ph.hasS) :
    (s.r r).rmin ≤ (s.r r).S :=
  ((reach_inv h).snap_le r hr).2

/-- No write at or below the watermark is still being applied. -/
theorem visible_complete {s : St W R K Sh} (h : Reach s) {w : W} (hw : (s.w w).ph = .applying) :
    s.visible < (s.w w).h :=
  ((reach_inv h).pend_h w hw).1

/-- The memtable part of a lookup may be read over many steps: the versions
at or below a snapshot never change while the reader holds it. -/
theorem vis_stable {s s' : St W R K Sh} (hi : Inv s) (hs : Step s s') {r : R}
    (hr : (s.r r).ph.hasS) (g : Nat) (k : K) {h : Nat} (hle : h ≤ (s.r r).S) :
    s'.mem g k h ↔ s.mem g k h := by
  cases hs with
  | wApply w0 k0 h1 _ =>
    constructor
    · rintro (hm | ⟨_, _, rfl⟩)
      · exact hm
      · have := (hi.pend_h w0 h1).1; have := (hi.snap_le r hr).1; omega
    · exact Or.inl
  | _ => exact Iff.rfl

/-! ## Readers never wait -/

theorem exists_max (P : Nat → Prop) (B : Nat) (h : ∃ x, x ≤ B ∧ P x) :
    ∃ x, x ≤ B ∧ P x ∧ ∀ y, y ≤ B → P y → y ≤ x := by
  induction B with
  | zero =>
    obtain ⟨x, hx, px⟩ := h
    exact ⟨x, hx, px, fun y hy _ => by omega⟩
  | succ n ih =>
    by_cases hp : P (n + 1)
    · exact ⟨n + 1, Nat.le_refl _, hp, fun y hy _ => hy⟩
    · obtain ⟨x, hx, px⟩ := h
      have hxn : x ≤ n := by
        by_cases e : x = n + 1
        · subst e; exact absurd px hp
        · omega
      obtain ⟨m, hm, pm, mx⟩ := ih ⟨x, hxn, px⟩
      refine ⟨m, by omega, pm, fun y hy py => ?_⟩
      by_cases e : y = n + 1
      · subst e; exact absurd py hp
      · exact mx y (by omega) py

/-- A lookup always has an answer. -/
theorem lookup_exists (s : St W R K Sh) (vlo vact S : Nat) (k : K) :
    ∃ res, s.Lookup vlo vact S k res := by
  by_cases hany : ∃ g, g ≤ vact ∧ (vlo ≤ g ∧ ∃ h, s.Vis g k S h)
  · obtain ⟨g, hg, ⟨hlo, hex⟩, gmax⟩ := exists_max _ vact hany
    obtain ⟨h0, hv0⟩ := hex
    obtain ⟨h, _, hv, hmax⟩ := exists_max (fun h => s.Vis g k S h) S ⟨h0, hv0.2, hv0⟩
    refine ⟨some h, Or.inl ⟨g, h, hlo, hg, hv, fun h' hv' => hmax h' hv'.2 hv', ?_, rfl⟩⟩
    intro g' h' hlt hle hv'
    have := gmax g' hle ⟨by omega, h', hv'⟩
    omega
  · refine ⟨s.lower k, Or.inr ⟨fun g h hlo hle hv => hany ⟨g, hle, hlo, h, hv⟩, rfl⟩⟩

/-- Whatever the writers, the rotator and the flusher are doing, a reader
has a next step that changes only its own state. A reader never waits. -/
theorem readers_never_wait (s : St W R K Sh) (r : R) :
    ∃ v : Rd K Sh, Step s { s with r := set s.r r v } := by
  cases hp : (s.r r).ph with
  | idle => exact ⟨_, Step.rLoad s r hp⟩
  | loaded => exact ⟨_, Step.rInc s r (s.r r).sh hp⟩
  | counted =>
    by_cases he : (s.r r).e = s.epoch
    · exact ⟨_, Step.rOk s r hp he⟩
    · exact ⟨_, Step.rFail s r hp he⟩
  | passed => exact ⟨_, Step.rSnap s r hp⟩
  | snapped => exact ⟨_, Step.rVer s r hp⟩
  | ready => exact ⟨_, Step.rUnreg s r hp⟩

#print axioms snapshot_reads
#print axioms readers_never_wait
#print axioms lookup_exists
#print axioms vis_stable

end NewLocking.MVCC
