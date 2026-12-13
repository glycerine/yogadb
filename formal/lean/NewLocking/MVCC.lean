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
* `vis_stable`, `newest_kept`: while a reader holds its snapshot, no version
  at or below it appears in a memtable, and the newest one at or below it is
  never dropped, so a walk down a version chain may take many steps.

Writers publish the watermark with the targeted commit wait (`ScanOK`), and
replaced versions are dropped below a floor that grace periods move up
(`vDrop`, `floor_ok`, `fRStart` .. `fRDone`).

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
reservation is set); in its commit wait, reading the reservation slots
(`scan`); its commit wait over, about to return (`wait`). -/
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
  /-- The commit wait (MVCC.md, section 3.1): the slot it is waiting on to
  change, with the HLC of the writer whose reservation it found there
  (`none`: none), and the slots it is done with. -/
  wo : Option (W × Nat)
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

/-- The flusher, which also runs the grace periods: idle; flush started;
the flush's grace period, `F` the counter shards still to read as zero;
installing, `D` the keys done; dropping the installed memtable. `rwait F`:
a reclaim grace period, run without a flush to move the version floor
(MVCC.md, section 3.2). -/
inductive FPh (K Sh : Type)
  | idle | flip | wait (F : Sh → Prop) | inst (D : K → Prop) | drop | rwait (F : Sh → Prop)

def FPh.busy {K Sh : Type} : FPh K Sh → Prop
  | .idle | .rwait _ => False
  | _ => True

/-- A grace period, of a flush or a reclaim, waiting on shards `F`. -/
def FPh.waits {K Sh : Type} (fl : FPh K Sh) (F : Sh → Prop) : Prop :=
  fl = .wait F ∨ fl = .rwait F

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
  /-- Versions dropped from their memtable (keyStable.setHV): a lookup no
  longer sees them. `mem` keeps every version ever written, as a ghost. -/
  gone : Nat → K → Nat → Prop
  /-- The version floor: at or below the watermark and every snapshot held.
  `fcand`: the watermark as the grace period in progress (or the last one)
  flipped the epoch; it becomes the floor when that grace period ends. -/
  floor : Nat
  fcand : Nat
  lower : K → Option Nat
  hist : K → Nat → Prop
  /-- (ghost) The epoch when generation `g` was dropped, and the epoch when
  the last grace period, of a flush or a reclaim, ended: a dropped
  memtable's memory may be reused once `dropE g < doneE` (`reuse_safe`). -/
  dropE : Nat → Nat
  doneE : Nat

variable {W R K Sh : Type} [DecidableEq W] [DecidableEq R] [DecidableEq K] [DecidableEq Sh]

def par (e : Nat) : Nat := e % 2

/-- A version a reader with snapshot `S` may see. -/
def St.Vis (s : St W R K Sh) (g : Nat) (k : K) (S h : Nat) : Prop :=
  s.mem g k h ∧ ¬ s.gone g k h ∧ h ≤ S

/-- `h` is at or below the floor: the watermark, and every snapshot held.
Every snapshot taken from now on is too, being the watermark when taken. -/
def St.Floor (s : St W R K Sh) (h : Nat) : Prop :=
  h ≤ s.visible ∧ ∀ r, (s.r r).ph.hasS → h ≤ (s.r r).S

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

/-- The state after writer `w0` aborts: idle, and every version at its HLC
taken back. -/
def St.abort (s : St W R K Sh) (w0 : W) : St W R K Sh :=
  { s with w := set s.w w0 { s.w w0 with ph := .idle },
                 mem := fun g k h => s.mem g k h ∧ h ≠ (s.w w0).h,
                 gone := fun g k h => s.gone g k h ∧ h ≠ (s.w w0).h,
                 hist := fun k h => s.hist k h ∧ h ≠ (s.w w0).h }

/-! ## Steps -/

inductive Step : St W R K Sh → St W R K Sh → Prop
  /-- Drop version `h` of `k` from memtable `g`: allowed when a newer
  version `h'` of `k` there, still kept, is at or below the floor. No
  snapshot then needs `h`: every one is at or above `h'`. In the code the
  writer of an overwrite drops the slot's old versions (keyStable.setHV),
  and the floor comes from the grace periods (MVCC.md, section 3.2). -/
  | vDrop (s : St W R K Sh) (g : Nat) (k : K) (h h' : Nat) :
      s.mem g k h → s.mem g k h' → ¬ s.gone g k h' → h < h' → h' ≤ s.floor →
      Step s { s with gone := fun g0 k0 h0 => s.gone g0 k0 h0 ∨ (g0 = g ∧ k0 = k ∧ h0 = h) }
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
  /-- Clear the reservation, let the stripe go; start the commit wait. -/
  | wFinish (s : St W R K Sh) (w : W) :
      (s.w w).ph = .applying → (∀ k, ¬ (s.w w).rem k) →
      Step s { s with w := set s.w w { s.w w with
        ph := .scan, wo := none, scanned := fun _ => False } }
  /-- Read writer `x`'s reservation slot and find nothing to wait for: no
  reservation, or one at or above this writer's HLC (`h_x - 1 ≥ h`). -/
  | wSkip (s : St W R K Sh) (w x : W) :
      (s.w w).ph = .scan → (s.w w).wo = none →
      ¬ ((s.w x).ph = .applying ∧ (s.w x).h ≤ (s.w w).h) →
      Step s { s with w := set s.w w { s.w w with
        scanned := fun y => y = x ∨ (s.w w).scanned y } }
  /-- Read writer `x`'s reservation slot and find one below this writer's
  HLC: wait for the slot to change. -/
  | wFound (s : St W R K Sh) (w x : W) :
      (s.w w).ph = .scan → (s.w w).wo = none →
      (s.w x).ph = .applying → (s.w x).h ≤ (s.w w).h →
      Step s { s with w := set s.w w { s.w w with wo := some (x, (s.w x).h) } }
  /-- The slot waited on has changed: cleared, or holding the reservation of
  a later write. -/
  | wChanged (s : St W R K Sh) (w x : W) (hx : Nat) :
      (s.w w).ph = .scan → (s.w w).wo = some (x, hx) →
      ¬ ((s.w x).ph = .applying ∧ (s.w x).h = hx) →
      Step s { s with w := set s.w w { s.w w with
        wo := none, scanned := fun y => y = x ∨ (s.w w).scanned y } }
  /-- Another writer has already raised the watermark past this one. -/
  | wEarly (s : St W R K Sh) (w : W) :
      (s.w w).ph = .scan → (s.w w).h ≤ s.visible →
      Step s { s with w := set s.w w { s.w w with ph := .wait } }
  /-- Every slot done with: CAS-max the watermark up to this writer's HLC. -/
  | wPub (s : St W R K Sh) (w : W) :
      (s.w w).ph = .scan → (s.w w).wo = none → (∀ x, (s.w w).scanned x) →
      Step s { s with w := set s.w w { s.w w with ph := .wait },
                      visible := max s.visible (s.w w).h }
  /-- Commit wait over: return. -/
  | wRet (s : St W R K Sh) (w : W) :
      (s.w w).ph = .wait → (s.w w).h ≤ s.visible →
      Step s { s with w := set s.w w { s.w w with ph := .idle },
                      retMax := max s.retMax (s.w w).h }
  /-- Abort (a WriteTx's Rollback, MVCC.md section 4.3): a writer still
  applying, while no other writer is (the transaction holds every write
  stripe), takes back every version at its HLC and lets its stripe go. In
  the code it swaps the active memtable, which holds only its versions,
  for an empty one. -/
  | wAbort (s : St W R K Sh) (w : W) :
      (s.w w).ph = .applying → (∀ x, x ≠ w → (s.w x).ph ≠ .applying) →
      Step s (s.abort w)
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
      Step s { s with fl := .wait (fun _ => True), epoch := s.epoch + 1, fcand := s.visible }
  /-- Read one shard of the old parity's counter as zero: no reader counted
  there with an epoch of that parity. -/
  | fScan (s : St W R K Sh) (F : Sh → Prop) (sh : Sh) :
      s.fl = .wait F →
      (∀ r, (s.r r).ph.isCounted → par (s.r r).e = par (s.epoch - 1) → (s.r r).sh ≠ sh) →
      Step s { s with fl := .wait (fun x => x ≠ sh ∧ F x) }
  | fRestart (s : St W R K Sh) (F : Sh → Prop) :
      s.fl = .wait F → Step s { s with fl := .wait (fun _ => True) }
  | fWaitDone (s : St W R K Sh) (F : Sh → Prop) :
      s.fl = .wait F → (∀ x, ¬ F x) →
      Step s { s with fl := .inst (fun _ => False), floor := max s.floor s.fcand, doneE := s.epoch }
  | fInst (s : St W R K Sh) (D : K → Prop) (k : K) (lw : K → Option Nat) :
      s.fl = .inst D → ¬ D k → NewLower s k lw →
      Step s { s with fl := .inst (fun x => x = k ∨ D x), lower := lw }
  | fDone (s : St W R K Sh) (D : K → Prop) :
      s.fl = .inst D → (∀ k, D k) → Step s { s with fl := .drop }
  | fDrop (s : St W R K Sh) : s.fl = .drop →
      Step s { s with fl := .idle, lo := s.lo + 1, dropE := set s.dropE s.lo s.epoch }
  /- A reclaim grace period: the same flip and drain, with no install after
  it; at its end the floor moves up to the watermark as it was at the flip. -/
  | fRStart (s : St W R K Sh) : s.fl = .idle →
      Step s { s with fl := .rwait (fun _ => True), epoch := s.epoch + 1, fcand := s.visible }
  | fRScan (s : St W R K Sh) (F : Sh → Prop) (sh : Sh) :
      s.fl = .rwait F →
      (∀ r, (s.r r).ph.isCounted → par (s.r r).e = par (s.epoch - 1) → (s.r r).sh ≠ sh) →
      Step s { s with fl := .rwait (fun x => x ≠ sh ∧ F x) }
  | fRRestart (s : St W R K Sh) (F : Sh → Prop) :
      s.fl = .rwait F → Step s { s with fl := .rwait (fun _ => True) }
  | fRDone (s : St W R K Sh) (F : Sh → Prop) :
      s.fl = .rwait F → (∀ x, ¬ F x) →
      Step s { s with fl := .idle, floor := max s.floor s.fcand, doneE := s.epoch }

def Init (s : St W R K Sh) : Prop :=
  (∀ w, (s.w w).ph = .idle) ∧ (∀ r, (s.r r).ph = .idle) ∧ s.rot = .idle ∧ s.fl = .idle ∧
  s.clock = 0 ∧ s.visible = 0 ∧ s.retMax = 0 ∧ s.epoch = 0 ∧ s.act = 0 ∧ s.lo = 0 ∧
  s.floor = 0 ∧ s.fcand = 0 ∧
  (∀ g k h, ¬ s.mem g k h) ∧ (∀ g k h, ¬ s.gone g k h) ∧
  (∀ k, s.lower k = none) ∧ (∀ k h, ¬ s.hist k h) ∧ s.doneE = 0

inductive Reach : St W R K Sh → Prop
  | init (s : St W R K Sh) : Init s → Reach s
  | step (s s' : St W R K Sh) : Reach s → Step s s' → Reach s'

/-! ## The invariant -/

/-- A commit wait in progress. Its HLC has been taken; every writer applying
whose slot it is done with is newer; and the writer whose slot it is waiting
on, if applying, still has the HLC it found there or is newer. -/
def ScanOK (s : St W R K Sh) (w : W) : Prop :=
  (s.w w).h ≤ s.clock ∧
  (∀ x, (s.w x).ph = .applying → (s.w w).scanned x → (s.w w).h < (s.w x).h) ∧
  (∀ x hx, (s.w w).wo = some (x, hx) → (s.w x).ph = .applying →
    (s.w x).h = hx ∨ (s.w w).h < (s.w x).h)

/-- A commit wait is undisturbed by a step that leaves its writer alone,
moves the clock forward, and makes no writer newly applying. -/
theorem scan_tr {s s' : St W R K Sh} {w : W} (hsc : ScanOK s w) (hw : s'.w w = s.w w)
    (hc : s.clock ≤ s'.clock)
    (hap : ∀ x, (s'.w x).ph = .applying → (s.w x).ph = .applying ∧ (s'.w x).h = (s.w x).h) :
    ScanOK s' w := by
  obtain ⟨a, b, c⟩ := hsc
  refine ⟨by rw [hw]; omega, fun x hx hs => ?_, fun x hx ho hx' => ?_⟩
  · obtain ⟨p, q⟩ := hap x hx; rw [hw] at hs ⊢; rw [q]; exact b x p hs
  · obtain ⟨p, q⟩ := hap x hx'; rw [hw] at ho ⊢; rw [q]; exact c x hx ho p

structure Inv (s : St W R K Sh) : Prop where
  vis_clock : s.visible ≤ s.clock
  ret_vis : s.retMax ≤ s.visible
  /-- A writer applying has its HLC above the watermark (its reservation,
  `h - 1`, is at or above it). -/
  pend_h : ∀ w, (s.w w).ph = .applying → s.visible < (s.w w).h ∧ (s.w w).h ≤ s.clock
  pend_hist : ∀ w k, (s.w w).ph = .applying → (s.w w).rem k → s.hist k (s.w w).h
  scan_inv : ∀ w, (s.w w).ph = .scan → ScanOK s w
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
    (s.r r).e = s.epoch ∨ ((s.r r).e + 1 = s.epoch ∧ ∃ F, s.fl.waits F ∧ F (s.r r).sh)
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
  /-- A dropped version has a newer one in its memtable, kept, at or below
  the floor. -/
  gone_ok : ∀ g k h, s.gone g k h → ∃ h', s.mem g k h' ∧ ¬ s.gone g k h' ∧ h < h' ∧ s.Floor h'
  /-- The floor is at or below the watermark and every snapshot held. -/
  floor_ok : s.Floor s.floor
  /-- The candidate is at or below the watermark, and the snapshot of every
  reader registered in the current epoch: those registered after the flip. -/
  cand_vis : s.fcand ≤ s.visible
  cand_cur : ∀ r, (s.r r).ph.hasS → (s.r r).e = s.epoch → s.fcand ≤ (s.r r).S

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

/-- A version of `k` at or below a held snapshot is, or has a newer one,
kept and still at or below the snapshot, in the same memtable. -/
theorem kept_above {s : St W R K Sh} (hi : Inv s) {r : R} (hr : (s.r r).ph.hasS)
    {g : Nat} {k : K} {h : Nat} (hm : s.mem g k h) (hle : h ≤ (s.r r).S) :
    ∃ h', h ≤ h' ∧ s.Vis g k (s.r r).S h' := by
  by_cases hg : s.gone g k h
  · obtain ⟨h', hm', hng, hlt, _, hS⟩ := hi.gone_ok g k h hg
    exact ⟨h', Nat.le_of_lt hlt, hm', hng, hS r hr⟩
  · exact ⟨h, Nat.le_refl _, hm, hg, hle⟩

theorem lookup_newest {s : St W R K Sh} (hi : Inv s) {r : R} (hr : (s.r r).ph = .ready)
    {k : K} {res : Option Nat}
    (hl : s.Lookup (s.r r).vlo (s.r r).vact (s.r r).S k res) : s.Newest k (s.r r).S res := by
  have hS : (s.r r).ph.hasS := by rw [hr]; trivial
  obtain ⟨hvlo, _, habove⟩ := hi.ready_v r hr
  -- where a visible write is: in a generation of the loaded version, or
  -- below it, with a version at least as new still kept there
  have place : ∀ h', s.hist k h' → h' ≤ (s.r r).S →
      ∃ g' h'', s.mem g' k h' ∧ g' ≤ (s.r r).vact ∧ h' ≤ h'' ∧ s.Vis g' k (s.r r).S h'' := by
    intro h' hh hle
    obtain ⟨g', hm⟩ := hist_applied hi hS hh hle
    obtain ⟨h'', hge, hv⟩ := kept_above hi hS hm hle
    refine ⟨g', h'', hm, ?_, hge, hv⟩
    by_cases hg : (s.r r).vact < g'
    · have := habove g' k h' hg hm; omega
    · omega
  rcases hl with ⟨g, h, hg1, hg2, ⟨hm, _, hhS⟩, hmax, hnone, rfl⟩ | ⟨hnone, hres⟩
  · refine ⟨(hi.mem_hist g k h hm).1, hhS, ?_⟩
    intro h' hh hle
    obtain ⟨g', h'', hm', hg', hge, hv''⟩ := place h' hh hle
    rcases Nat.lt_trichotomy g' g with hlt | heq | hgt
    · exact Nat.le_of_lt (hi.gen_order g' k h' g k h hm' hm hlt)
    · subst heq; have := hmax h'' hv''; omega
    · exact absurd hv'' (hnone g' h'' hgt hg')
  · -- nothing in the loaded memtables: what is visible is below vlo
    have below : ∀ h', s.hist k h' → h' ≤ (s.r r).S → s.Inst k h' := by
      intro h' hh hle
      obtain ⟨g', h'', hm', hg', _, hv''⟩ := place h' hh hle
      by_cases hlo : (s.r r).vlo ≤ g'
      · exact absurd hv'' (hnone g' h'' hlo hg')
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
      obtain ⟨e, hw⟩ := sc w hw
      exact scan_tr (hi.scan_inv w hw) (set_ne _ _ e) (Nat.le_refl _) fun x hx => by
        obtain ⟨ex, hx⟩ := ap x hx; simp only [set_ne _ _ ex]; exact ⟨hx, trivial⟩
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
  · -- The new HLC, clock + 1, is above every commit wait's.
    have e : w ≠ w0 := by intro e; subst e; simp at hw
    simp only [set_ne _ _ e] at hw
    obtain ⟨a, b, c⟩ := hi.scan_inv w hw
    refine ⟨by simp only [set_ne _ _ e]; omega, fun x hx hsc => ?_, fun x hx ho hx' => ?_⟩
    · by_cases ex : x = w0
      · subst ex; simp only [set_ne _ _ e, set_same]; omega
      · simp only [set_ne _ _ ex, set_ne _ _ e] at hx hsc ⊢; exact b x hx hsc
    · by_cases ex : x = w0
      · subst ex; simp only [set_ne _ _ e, set_same]; right; omega
      · simp only [set_ne _ _ ex, set_ne _ _ e] at hx' ho ⊢; exact c x hx ho hx'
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
    ready_v := fun r hr => ?_
    gone_ok := fun g k h hg => by
      obtain ⟨h', a, b, c, d⟩ := hi.gone_ok g k h hg
      exact ⟨h', Or.inl a, b, c, d⟩ }
  · simp only [ph] at hw; simp only [hh]
    by_cases e : w = w0
    · subst e; simp at hr; exact hi.pend_hist w k hw hr.2
    · simp only [set_ne _ _ e] at hr; exact hi.pend_hist w k hw hr
  · simp only [ph] at hw
    have e : w ≠ w0 := by intro e; subst e; rw [h1] at hw; cases hw
    exact scan_tr (hi.scan_inv w hw) (set_ne _ _ e) (Nat.le_refl _) fun x hx => by
      simp only [ph] at hx; exact ⟨hx, hh x⟩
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

/-- The writer-record changes of a commit wait: they leave every other
writer, and make no writer applying. -/
theorem scan_other {s : St W R K Sh} {w0 : W} {v : Wr W K} (hv : v.ph ≠ .applying) :
    ∀ x, (set s.w w0 v x).ph = .applying → (s.w x).ph = .applying ∧ (set s.w w0 v x).h = (s.w x).h := by
  intro x hx; by_cases e : x = w0
  · subst e; simp at hx; exact absurd hx hv
  · simp only [set_ne _ _ e] at hx ⊢; exact ⟨hx, trivial⟩

/-- The fields of `Inv` about writers, for a step that changes writer `w0`
to `v`, which is not applying and holds no stripe, and whose own commit wait
`hsc` checks; `Inv` checks every other. -/
theorem inv_wself {s : St W R K Sh} (hi : Inv s) (w0 : W) (v : Wr W K)
    (h0 : (s.w w0).ph ≠ .applying) (hv : v.ph ≠ .applying) (hvh : ¬ v.holds)
    (hsc : v.ph = .scan → ScanOK { s with w := set s.w w0 v } w0) :
    Inv { s with w := set s.w w0 v } := by
  have ap := scan_other (s := s) (w0 := w0) hv
  refine { hi with
    pend_h := fun w hw => by
      obtain ⟨hw', hh⟩ := ap w hw; rw [hh]; exact hi.pend_h w hw'
    pend_hist := fun w k hw hr => by
      have e : w ≠ w0 := by intro e; subst e; simp at hw; exact hv hw
      simp only [set_ne _ _ e] at hw hr ⊢; exact hi.pend_hist w k hw hr
    scan_inv := fun w hw => ?_
    hist_done := fun k h hh => ?_
    pend_newer := fun w hw => by
      obtain ⟨hw', hh⟩ := ap w hw; rw [hh]; exact hi.pend_newer w hw'
    rot_quiet := fun h w hw => ?_ }
  · by_cases e : w = w0
    · subst e; simp at hw; exact hsc hw
    · simp only [set_ne _ _ e] at hw
      exact scan_tr (hi.scan_inv w hw) (set_ne _ _ e) (Nat.le_refl _) ap
  · rcases hi.hist_done k h hh with A | ⟨w, hw, hwh, hr⟩
    · exact Or.inl A
    · have e : w ≠ w0 := by intro e; subst e; exact h0 hw
      exact Or.inr ⟨w, by simp only [set_ne _ _ e]; exact ⟨hw, hwh, hr⟩⟩
  · by_cases e : w = w0
    · subst e; simp at hw; exact hvh hw
    · simp only [set_ne _ _ e] at hw; exact hi.rot_quiet h w hw

theorem inv_wFinish {s : St W R K Sh} (hi : Inv s) (w0 : W)
    (h1 : (s.w w0).ph = .applying) (h2 : ∀ k, ¬ (s.w w0).rem k) :
    Inv { s with w := set s.w w0 { s.w w0 with
        ph := .scan, wo := none, scanned := fun _ => False } } := by
  have ap : ∀ w, (set s.w w0 { s.w w0 with ph := .scan, wo := none, scanned := fun _ => False } w).ph = .applying →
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
    · subst e
      refine ⟨by simp; exact (hi.pend_h w h1).2, fun x _ hsc => by simp at hsc, fun x hx ho => by simp at ho⟩
    · simp only [set_ne _ _ e] at hw
      exact scan_tr (hi.scan_inv w hw) (set_ne _ _ e) (Nat.le_refl _) fun x hx => by
        obtain ⟨ex, hx⟩ := ap x hx; simp only [set_ne _ _ ex]; exact ⟨hx, trivial⟩
  · rcases hi.hist_done k h hh with A | ⟨w, hw, hwh, hr⟩
    · exact Or.inl A
    · have e : w ≠ w0 := by intro e; subst e; exact h2 k hr
      exact Or.inr ⟨w, by simp only [set_ne _ _ e]; exact ⟨hw, hwh, hr⟩⟩
  · by_cases e : w = w0
    · subst e; simp [Wr.holds] at hw
    · simp only [set_ne _ _ e] at hw; exact hi.rot_quiet h w hw

theorem inv_wSkip {s : St W R K Sh} (hi : Inv s) (w0 x0 : W)
    (h1 : (s.w w0).ph = .scan) (_h2 : (s.w w0).wo = none)
    (h3 : ¬ ((s.w x0).ph = .applying ∧ (s.w x0).h ≤ (s.w w0).h)) :
    Inv { s with w := set s.w w0 { s.w w0 with
        scanned := fun y => y = x0 ∨ (s.w w0).scanned y } } := by
  obtain ⟨a, b, c⟩ := hi.scan_inv w0 h1
  refine inv_wself hi w0 _ (by rw [h1]; simp) (by simp [h1]) (by simp [Wr.holds, h1]) fun _ => ?_
  refine ⟨by simp; exact a, fun x hx hsc => ?_, fun x hx ho hx' => ?_⟩
  · have ex : x ≠ w0 := by intro e; subst e; simp [h1] at hx
    simp only [set_ne _ _ ex, set_same] at hx hsc ⊢
    rcases hsc with rfl | hsc
    · have : ¬ (s.w x).h ≤ (s.w w0).h := fun h => h3 ⟨hx, h⟩
      omega
    · exact b x hx hsc
  · have ex : x ≠ w0 := by intro e; subst e; simp [h1] at hx'
    simp only [set_ne _ _ ex, set_same] at hx' ho ⊢; exact c x hx ho hx'

theorem inv_wFound {s : St W R K Sh} (hi : Inv s) (w0 x0 : W)
    (h1 : (s.w w0).ph = .scan) (_h2 : (s.w w0).wo = none)
    (_h3 : (s.w x0).ph = .applying) (_h4 : (s.w x0).h ≤ (s.w w0).h) :
    Inv { s with w := set s.w w0 { s.w w0 with wo := some (x0, (s.w x0).h) } } := by
  obtain ⟨a, b, _⟩ := hi.scan_inv w0 h1
  have ex0 : x0 ≠ w0 := by intro e; subst e; rw [h1] at _h3; cases _h3
  refine inv_wself hi w0 _ (by rw [h1]; simp) (by simp [h1]) (by simp [Wr.holds, h1]) fun _ => ?_
  refine ⟨by simp; exact a, fun x hx hsc => ?_, fun x hx ho hx' => ?_⟩
  · have ex : x ≠ w0 := by intro e; subst e; simp [h1] at hx
    simp only [set_ne _ _ ex, set_same] at hx hsc ⊢; exact b x hx hsc
  · simp only [set_same] at ho
    obtain ⟨rfl, rfl⟩ := ho
    simp only [set_ne _ _ ex0, set_same]; exact Or.inl trivial

theorem inv_wChanged {s : St W R K Sh} (hi : Inv s) (w0 x0 : W) (hx0 : Nat)
    (h1 : (s.w w0).ph = .scan) (h2 : (s.w w0).wo = some (x0, hx0))
    (h3 : ¬ ((s.w x0).ph = .applying ∧ (s.w x0).h = hx0)) :
    Inv { s with w := set s.w w0 { s.w w0 with
        wo := none, scanned := fun y => y = x0 ∨ (s.w w0).scanned y } } := by
  obtain ⟨a, b, c⟩ := hi.scan_inv w0 h1
  refine inv_wself hi w0 _ (by rw [h1]; simp) (by simp [h1]) (by simp [Wr.holds, h1]) fun _ => ?_
  refine ⟨by simp; exact a, fun x hx hsc => ?_, fun x hx ho _ => by simp at ho⟩
  have ex : x ≠ w0 := by intro e; subst e; simp [h1] at hx
  simp only [set_ne _ _ ex, set_same] at hx hsc ⊢
  rcases hsc with rfl | hsc
  · rcases c x hx0 h2 hx with h | h
    · exact absurd ⟨hx, h⟩ h3
    · exact h
  · exact b x hx hsc

theorem inv_wEarly {s : St W R K Sh} (hi : Inv s) (w0 : W)
    (h1 : (s.w w0).ph = .scan) (_h2 : (s.w w0).h ≤ s.visible) :
    Inv { s with w := set s.w w0 { s.w w0 with ph := .wait } } :=
  inv_wself hi w0 _ (by rw [h1]; simp) (by simp) (by simp [Wr.holds]) fun h => by simp at h

theorem inv_wPub {s : St W R K Sh} (hi : Inv s) (w0 : W)
    (h1 : (s.w w0).ph = .scan) (_h2 : (s.w w0).wo = none) (h3 : ∀ x, (s.w w0).scanned x) :
    Inv { s with w := set s.w w0 { s.w w0 with ph := .wait },
                 visible := max s.visible (s.w w0).h } := by
  have ap : ∀ w, (set s.w w0 { s.w w0 with ph := .wait } w).ph = .applying →
      w ≠ w0 ∧ (s.w w).ph = .applying := by
    intro w hw; by_cases e : w = w0
    · subst e; simp at hw
    · simp only [set_ne _ _ e] at hw; exact ⟨e, hw⟩
  obtain ⟨hc, b, _⟩ := hi.scan_inv w0 h1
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
    snap_le := fun r hr => by have := hi.snap_le r hr; (try dsimp only); omega
    gone_ok := fun g k h hg => by
      obtain ⟨h', a, b, c, d1, d2⟩ := hi.gone_ok g k h hg
      exact ⟨h', a, b, c, by (try dsimp only); omega, d2⟩
    floor_ok := ⟨by have := hi.floor_ok.1; (try dsimp only); omega, hi.floor_ok.2⟩
    cand_vis := by have := hi.cand_vis; (try dsimp only); omega }
  · -- Every writer still applying is newer than this one: the watermark
    -- passes none of them.
    obtain ⟨e, hw⟩ := ap w hw; simp only [set_ne _ _ e]
    have := hi.pend_h w hw
    have := b w hw (h3 w)
    (try dsimp only); omega
  · have e : w ≠ w0 := by intro e; subst e; simp at hw
    simp only [set_ne _ _ e] at hw
    exact scan_tr (hi.scan_inv w hw) (set_ne _ _ e) (Nat.le_refl _) fun x hx => by
      obtain ⟨ex, hx⟩ := ap x hx; simp only [set_ne _ _ ex]; exact ⟨hx, trivial⟩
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
    simp only [set_ne _ _ e] at hw
    exact scan_tr (hi.scan_inv w hw) (set_ne _ _ e) (Nat.le_refl _) fun x hx => by
      obtain ⟨ex, hx⟩ := ap x hx; simp only [set_ne _ _ ex]; exact ⟨hx, trivial⟩
  · rcases hi.hist_done k h hh with A | ⟨w, hw, hwh, hr⟩
    · exact Or.inl A
    · have e : w ≠ w0 := by intro e; subst e; rw [h1] at hw; cases hw
      exact Or.inr ⟨w, by simp only [set_ne _ _ e]; exact ⟨hw, hwh, hr⟩⟩
  · by_cases e : w = w0
    · subst e; simp [Wr.holds] at hw
    · simp only [set_ne _ _ e] at hw; exact hi.rot_quiet h w hw

/-- An abort takes back versions no reader, floor or install can have
seen: they are above the watermark (`pend_h`), and in the active memtable
(`pend_newer`), whose install has not begun. -/
theorem inv_wAbort {s : St W R K Sh} (hi : Inv s) (w0 : W)
    (h1 : (s.w w0).ph = .applying) (h2 : ∀ x, x ≠ w0 → (s.w x).ph ≠ .applying) :
    Inv (s.abort w0) := by
  unfold St.abort
  have hv := (hi.pend_h w0 h1).1
  -- No writer applies afterwards.
  have na : ∀ w, (set s.w w0 { s.w w0 with ph := .idle } w).ph ≠ .applying := by
    intro w hw; by_cases e : w = w0
    · subst e; simp at hw
    · simp only [set_ne _ _ e] at hw; exact h2 w e hw
  -- Versions below the active memtable are older than the abort's.
  have old : ∀ g k h, g < s.act → s.mem g k h → h ≠ (s.w w0).h := by
    intro g k h hg hm e; have := hi.pend_newer w0 h1 g k h hg hm; omega
  have notact : ∀ g, g ≤ s.lo → g < s.act ∨ ¬ s.fl.installing := by
    intro g hg; by_cases hb : s.fl.installing
    · exact Or.inl (by have := hi.lo_act.2 (FPh.installing_busy hb); omega)
    · exact Or.inr hb
  -- What the lower layer has taken in is the same.
  have inst : ∀ k h, s.Inst k h ↔ (s.abort w0).Inst k h := by
    intro k h; unfold St.abort St.Inst; constructor
    · rintro (⟨g, hg, hm⟩ | ⟨hd, hm⟩)
      · exact Or.inl ⟨g, hg, hm, old g k h (by have := hi.lo_act.1; omega) hm⟩
      · have hb := FPh.done_installing hd
        have : s.lo < s.act := hi.lo_act.2 (FPh.installing_busy hb)
        exact Or.inr ⟨hd, hm, old _ k h this hm⟩
    · rintro (⟨g, hg, hm, _⟩ | ⟨hd, hm, _⟩)
      · exact Or.inl ⟨g, hg, hm⟩
      · exact Or.inr ⟨hd, hm⟩
  refine { vis_clock := hi.vis_clock
           ret_vis := hi.ret_vis
           pend_h := fun w hw => absurd hw (na w)
           pend_hist := fun w _ hw _ => absurd hw (na w)
           scan_inv := fun w hw => ?_
           mem_hist := fun g k h hm => ?_
           hist_done := fun k h hh => ?_
           hist_clock := fun k h hh => hi.hist_clock k h hh.1
           pend_newer := fun w hw => absurd hw (na w)
           rot_quiet := fun h w _ => ?_
           swap_clock := hi.swap_clock
           gen_order := fun g k h g' k' h' hm hm' hg => hi.gen_order g k h g' k' h' hm.1 hm'.1 hg
           frozen_vis := fun g k h hg hm => hi.frozen_vis g k h hg hm.1
           lo_act := hi.lo_act
           lower_some := fun k h hl => ?_
           lower_none := fun k hl h' hn => hi.lower_none k hl h' ((inst k h').2 hn)
           epoch_le := hi.epoch_le
           passed_e := hi.passed_e
           grace_cur := fun r hr he hg k h hm => hi.grace_cur r hr he hg k h hm.1
           grace_all := fun r hr g k h hs hm => hi.grace_all r hr g k h hs hm.1
           snap_le := hi.snap_le
           ready_v := fun r hr => ?_
           lk_ok := fun r k res hr hl => ?_
           gone_ok := fun g k h hg => ?_
           floor_ok := hi.floor_ok
           cand_vis := hi.cand_vis
           cand_cur := hi.cand_cur }
  · have e : w ≠ w0 := by intro e; subst e; simp at hw
    simp only [set_ne _ _ e] at hw
    obtain ⟨a, _, _⟩ := hi.scan_inv w hw
    exact ⟨by simp only [set_ne _ _ e]; exact a,
      fun x hx _ => absurd hx (na x), fun x _ _ hx => absurd hx (na x)⟩
  · obtain ⟨a, b, c⟩ := hi.mem_hist g k h hm.1; exact ⟨⟨a, hm.2⟩, b, c⟩
  · rcases hi.hist_done k h hh.1 with ⟨g, hm⟩ | ⟨w, hw, hwh, _⟩
    · exact Or.inl ⟨g, hm, hh.2⟩
    · by_cases e : w = w0
      · subst e; exact absurd hwh.symm hh.2
      · exact absurd hw (h2 w e)
  · have := hi.rot_quiet h w0; exact absurd (Or.inr h1) this
  · obtain ⟨a, b⟩ := hi.lower_some k h hl
    exact ⟨(inst k h).1 a, fun h' hn => b h' ((inst k h').2 hn)⟩
  · obtain ⟨a, b, c⟩ := hi.ready_v r hr; exact ⟨a, b, fun g k h hg hm => c g k h hg hm.1⟩
  · have hS := (hi.snap_le r (by rw [hr]; trivial)).1
    have hn := hi.lk_ok r k res hr hl
    cases res with
    | none => exact fun h' hh hle => hn h' hh.1 hle
    | some h =>
      obtain ⟨a, b, c⟩ := hn
      exact ⟨⟨a, by omega⟩, b, fun h' hh hle => c h' hh.1 hle⟩
  · obtain ⟨h', hm, hng, hlt, hf⟩ := hi.gone_ok g k h hg.1
    have : h' ≠ (s.w w0).h := by have := hf.1; omega
    exact ⟨h', ⟨hm, this⟩, fun hc => hng hc.1, hlt, hf⟩

/-! ### Readers -/

/-- The fields of `Inv` about readers, for a step that changes only reader
`r0`: reader `r0` is checked by `h0`; every other reader by `hi`. -/
theorem inv_reader {s : St W R K Sh} (hi : Inv s) (r0 : R) (v : Rd K Sh)
    (he : (v.ph.isCounted ∨ v.ph = .loaded) → v.e ≤ s.epoch)
    (hp : v.ph.isPassed → v.e = s.epoch ∨ (v.e + 1 = s.epoch ∧ ∃ F, s.fl.waits F ∧ F v.sh))
    (hgc : v.ph.hasS → v.e = s.epoch → s.fl.grace → ∀ k h, s.mem s.lo k h → h ≤ v.S)
    (hga : v.ph.hasS → ∀ g k h, s.Started g → s.mem g k h → h ≤ v.S)
    (hs : v.ph.hasS → v.S ≤ s.visible ∧ v.rmin ≤ v.S)
    (hr : v.ph = .ready → v.vlo ≤ s.lo ∧ v.vlo ≤ v.vact ∧
      ∀ g k h, v.vact < g → s.mem g k h → v.S < h)
    (hl : ∀ k res, v.ph = .ready → v.lk = some (k, res) → s.Newest k v.S res)
    (hfl : v.ph.hasS → s.visible ≤ v.S ∨ ((s.r r0).ph.hasS ∧ v.S = (s.r r0).S ∧ v.e = (s.r r0).e)) :
    Inv { s with r := set s.r r0 v } := by
  have pick : ∀ r, set s.r r0 v r = (if r = r0 then v else s.r r) := fun _ => rfl
  have gok : ∀ g k h, s.gone g k h → ∃ h', s.mem g k h' ∧ ¬ s.gone g k h' ∧ h < h' ∧
      ({ s with r := set s.r r0 v } : St W R K Sh).Floor h' := by
    intro g k h hg
    obtain ⟨h', a, b, c, d1, d2⟩ := hi.gone_ok g k h hg
    refine ⟨h', a, b, c, d1, fun r hr => ?_⟩
    by_cases e : r = r0
    · subst e; simp only [set_same] at hr ⊢
      rcases hfl hr with x | ⟨y, z, _⟩
      · omega
      · rw [z]; exact d2 r y
    · simp only [set_ne _ _ e] at hr ⊢; exact d2 r hr
  have fok : ({ s with r := set s.r r0 v } : St W R K Sh).Floor s.floor := by
    refine ⟨hi.floor_ok.1, fun r hr => ?_⟩
    by_cases e : r = r0
    · subst e; simp only [set_same] at hr ⊢
      rcases hfl hr with x | ⟨y, z, _⟩
      · have := hi.floor_ok.1; omega
      · rw [z]; exact hi.floor_ok.2 r y
    · simp only [set_ne _ _ e] at hr ⊢; exact hi.floor_ok.2 r hr
  have cc : ∀ r, (set s.r r0 v r).ph.hasS → (set s.r r0 v r).e = s.epoch →
      s.fcand ≤ (set s.r r0 v r).S := by
    intro r hr he
    by_cases e : r = r0
    · subst e; simp only [set_same] at hr he ⊢
      rcases hfl hr with x | ⟨y, z, ze⟩
      · have := hi.cand_vis; omega
      · rw [z]; exact hi.cand_cur r y (by rw [← ze]; exact he)
    · simp only [set_ne _ _ e] at hr he ⊢; exact hi.cand_cur r hr he
  refine { hi with
    floor_ok := fok
    cand_cur := cc
    gone_ok := gok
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
    (by simp) (by simp) (by simp [RPh.hasS])

theorem inv_rInc {s : St W R K Sh} (hi : Inv s) (r0 : R) (sh : Sh) (h1 : (s.r r0).ph = .loaded) :
    Inv { s with r := set s.r r0 { s.r r0 with ph := .counted, sh := sh } } :=
  inv_reader hi r0 _ (fun _ => hi.epoch_le r0 (Or.inr h1))
    (by simp [RPh.isPassed]) (by simp [RPh.hasS]) (by simp [RPh.hasS]) (by simp [RPh.hasS])
    (by simp) (by simp) (by simp [RPh.hasS])

theorem inv_rOk {s : St W R K Sh} (hi : Inv s) (r0 : R) (h1 : (s.r r0).ph = .counted)
    (h2 : (s.r r0).e = s.epoch) :
    Inv { s with r := set s.r r0 { s.r r0 with ph := .passed } } :=
  inv_reader hi r0 _ (fun _ => hi.epoch_le r0 (Or.inl (by rw [h1]; trivial)))
    (fun _ => Or.inl h2) (by simp [RPh.hasS]) (by simp [RPh.hasS]) (by simp [RPh.hasS])
    (by simp) (by simp) (by simp [RPh.hasS])

theorem inv_rFail {s : St W R K Sh} (hi : Inv s) (r0 : R) :
    Inv { s with r := set s.r r0 { s.r r0 with ph := .idle } } :=
  inv_reader hi r0 _ (by simp [RPh.isCounted])
    (by simp [RPh.isPassed]) (by simp [RPh.hasS]) (by simp [RPh.hasS]) (by simp [RPh.hasS])
    (by simp) (by simp) (by simp [RPh.hasS])

theorem inv_rSnap {s : St W R K Sh} (hi : Inv s) (r0 : R) (h1 : (s.r r0).ph = .passed) :
    Inv { s with r := set s.r r0 { s.r r0 with ph := .snapped, S := s.visible, rmin := s.retMax } } := by
  have hp : (s.r r0).ph.isPassed := by rw [h1]; trivial
  exact inv_reader hi r0 _
    (fun _ => hi.epoch_le r0 (Or.inl (RPh.passed_counted hp)))
    (fun _ => hi.passed_e r0 hp)
    (fun _ _ hg k h hm => hi.frozen_vis s.lo k h (hi.lo_act.2 (FPh.grace_busy hg)) hm)
    (fun _ g k h hst hm => hi.frozen_vis g k h (hi.started_lt hst) hm)
    (fun _ => ⟨Nat.le_refl _, hi.ret_vis⟩) (by simp) (by simp) (fun _ => Or.inl (Nat.le_refl _))

theorem inv_rVer {s : St W R K Sh} (hi : Inv s) (r0 : R) (h1 : (s.r r0).ph = .snapped) :
    Inv { s with r := set s.r r0 { s.r r0 with ph := .ready, vact := s.act, vlo := s.lo, lk := none } } := by
  have hs : (s.r r0).ph.hasS := by rw [h1]; trivial
  exact inv_reader hi r0 _
    (fun _ => hi.epoch_le r0 (Or.inl (RPh.passed_counted (RPh.hasS_passed hs))))
    (fun _ => hi.passed_e r0 (RPh.hasS_passed hs))
    (fun _ => hi.grace_cur r0 hs) (fun _ => hi.grace_all r0 hs) (fun _ => hi.snap_le r0 hs)
    (fun _ => ⟨Nat.le_refl _, hi.lo_act.1, fun g k h hg hm => by
      have := (hi.mem_hist g k h hm).2.2; simp at hg; omega⟩)
    (by simp) (fun _ => Or.inr ⟨hs, rfl, rfl⟩)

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
    (fun _ => Or.inr ⟨hs, rfl, rfl⟩)

theorem inv_rUnreg {s : St W R K Sh} (hi : Inv s) (r0 : R) :
    Inv { s with r := set s.r r0 { s.r r0 with ph := .idle, lk := none } } :=
  inv_reader hi r0 _ (by simp [RPh.isCounted])
    (by simp [RPh.isPassed]) (by simp [RPh.hasS]) (by simp [RPh.hasS]) (by simp [RPh.hasS])
    (by simp) (by simp) (by simp [RPh.hasS])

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
    snap_le := fun r hr => by have := hi.snap_le r hr; dsimp only; omega
    gone_ok := fun g k h hg => by
      obtain ⟨h', a, b, c, d1, d2⟩ := hi.gone_ok g k h hg
      exact ⟨h', a, b, c, by dsimp only; omega, d2⟩
    floor_ok := ⟨by have := hi.floor_ok.1; dsimp only; omega, hi.floor_ok.2⟩
    cand_vis := by have := hi.cand_vis; dsimp only; omega }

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

theorem FPh.waits_wait {F G : Sh → Prop} : (FPh.wait F : FPh K Sh).waits G ↔ F = G := by
  simp [FPh.waits]
theorem FPh.waits_rwait {F G : Sh → Prop} : (FPh.rwait F : FPh K Sh).waits G ↔ F = G := by
  simp [FPh.waits]

/-- A flusher step that changes only `fl` and maybe the epoch, the floor
candidate and the floor, and keeps `done`. -/
theorem inv_fl {s : St W R K Sh} (hi : Inv s) (fl' : FPh K Sh) (ep fc fo : Nat)
    (hep : s.epoch ≤ ep)
    (hd : ∀ k, fl'.done k ↔ s.fl.done k)
    (hb : fl'.busy → s.lo < s.act)
    (hp : ∀ r, (s.r r).ph.isPassed →
      (s.r r).e = ep ∨ ((s.r r).e + 1 = ep ∧ ∃ F, fl'.waits F ∧ F (s.r r).sh))
    (hgc : ∀ r, (s.r r).ph.hasS → (s.r r).e = ep → fl'.grace → ∀ k h, s.mem s.lo k h → h ≤ (s.r r).S)
    (hga : ∀ r, (s.r r).ph.hasS → ∀ g k h,
      (g < s.lo ∨ (g = s.lo ∧ fl'.installing)) → s.mem g k h → h ≤ (s.r r).S)
    (hcv : fc ≤ s.visible)
    (hcc : ∀ r, (s.r r).ph.hasS → (s.r r).e = ep → fc ≤ (s.r r).S)
    (hfo : s.Floor fo) (dn : Nat := s.doneE) :
    Inv { s with fl := fl', epoch := ep, fcand := fc, floor := fo, doneE := dn } := by
  have ii := inst_congr (s := s) (s' := { s with fl := fl', epoch := ep, fcand := fc, floor := fo, doneE := dn })
    rfl rfl hd
  exact { hi with
    floor_ok := hfo
    cand_vis := hcv
    cand_cur := hcc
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
  have := inv_fl hi .flip s.epoch s.fcand s.floor (Nat.le_refl _) (by rw [h1]; simp [FPh.done])
    (fun _ => h2)
    (fun r hr => by
      rcases hi.passed_e r hr with h | ⟨_, F, hF, _⟩
      · exact Or.inl h
      · rw [h1] at hF; simp [FPh.waits] at hF)
    (by simp [FPh.grace])
    (fun r hr g k h hg hm => hi.grace_all r hr g k h (by simp [FPh.installing] at hg; exact Or.inl hg) hm)
    hi.cand_vis (fun r hr he => hi.cand_cur r hr he) hi.floor_ok
  exact this

/-- No reader holding a snapshot has registered in an epoch not yet begun. -/
theorem Inv.no_next {s : St W R K Sh} (hi : Inv s) {r : R} (hr : (s.r r).ph.hasS)
    (he : (s.r r).e = s.epoch + 1) : False := by
  have := hi.epoch_le r (Or.inl (RPh.passed_counted (RPh.hasS_passed hr))); omega

theorem inv_fFlip {s : St W R K Sh} (hi : Inv s) (h1 : s.fl = .flip) :
    Inv { s with fl := .wait (fun _ => True), epoch := s.epoch + 1, fcand := s.visible } := by
  have := inv_fl hi (.wait (fun _ => True)) (s.epoch + 1) s.visible s.floor (by omega)
    (by rw [h1]; simp [FPh.done])
    (fun _ => hi.lo_act.2 (by rw [h1]; trivial))
    (fun r hr => by
      rcases hi.passed_e r hr with h | ⟨_, F, hF, _⟩
      · exact Or.inr ⟨by omega, _, Or.inl rfl, trivial⟩
      · rw [h1] at hF; simp [FPh.waits] at hF)
    (fun r hr he _ => absurd (hi.no_next hr he) id)
    (fun r hr g k h hg hm => hi.grace_all r hr g k h (by simp [FPh.installing] at hg; exact Or.inl hg) hm)
    (Nat.le_refl _) (fun r hr he => absurd (hi.no_next hr he) id) hi.floor_ok
  exact this

theorem inv_fScan {s : St W R K Sh} (hi : Inv s) (F : Sh → Prop) (sh : Sh) (h1 : s.fl = .wait F)
    (h2 : ∀ r, (s.r r).ph.isCounted → par (s.r r).e = par (s.epoch - 1) → (s.r r).sh ≠ sh) :
    Inv { s with fl := .wait (fun x => x ≠ sh ∧ F x) } := by
  have := inv_fl hi (.wait (fun x => x ≠ sh ∧ F x)) s.epoch s.fcand s.floor (Nat.le_refl _)
    (by rw [h1]; simp [FPh.done])
    (fun _ => hi.lo_act.2 (by rw [h1]; trivial))
    (fun r hr => by
      rcases hi.passed_e r hr with h | ⟨he, F', hF, hs⟩
      · exact Or.inl h
      · rw [h1, FPh.waits_wait] at hF; subst hF
        refine Or.inr ⟨he, _, Or.inl rfl, h2 r (RPh.passed_counted hr) ?_, hs⟩
        unfold par; rw [← he]; simp)
    (fun r hr he _ => hi.grace_cur r hr he (by rw [h1]; trivial))
    (fun r hr g k h hg hm => hi.grace_all r hr g k h (by simp [FPh.installing] at hg; exact Or.inl hg) hm)
    hi.cand_vis (fun r hr he => hi.cand_cur r hr he) hi.floor_ok
  exact this

theorem inv_fRestart {s : St W R K Sh} (hi : Inv s) (F : Sh → Prop) (h1 : s.fl = .wait F) :
    Inv { s with fl := .wait (fun _ => True) } := by
  have := inv_fl hi (.wait (fun _ => True)) s.epoch s.fcand s.floor (Nat.le_refl _)
    (by rw [h1]; simp [FPh.done])
    (fun _ => hi.lo_act.2 (by rw [h1]; trivial))
    (fun r hr => by
      rcases hi.passed_e r hr with h | ⟨he, _, _, _⟩
      · exact Or.inl h
      · exact Or.inr ⟨he, _, Or.inl rfl, trivial⟩)
    (fun r hr he _ => hi.grace_cur r hr he (by rw [h1]; trivial))
    (fun r hr g k h hg hm => hi.grace_all r hr g k h (by simp [FPh.installing] at hg; exact Or.inl hg) hm)
    hi.cand_vis (fun r hr he => hi.cand_cur r hr he) hi.floor_ok
  exact this

/-- At the end of a grace period every reader holding a snapshot registered
after the flip, so the candidate is a floor. -/
theorem floor_up {s : St W R K Sh} (hi : Inv s)
    (cur : ∀ r, (s.r r).ph.hasS → (s.r r).e = s.epoch) : s.Floor (max s.floor s.fcand) := by
  refine ⟨by have := hi.floor_ok.1; have := hi.cand_vis; omega, fun r hr => ?_⟩
  have := hi.floor_ok.2 r hr; have := hi.cand_cur r hr (cur r hr); omega

/-- The grace period is over: every reader past its check registered after
the flip, so its snapshot covers the generation about to be installed. -/
theorem inv_fWaitDone {s : St W R K Sh} (hi : Inv s) (F : Sh → Prop) (h1 : s.fl = .wait F)
    (h2 : ∀ x, ¬ F x) :
    Inv { s with fl := .inst (fun _ => False), floor := max s.floor s.fcand, doneE := s.epoch } := by
  have cur : ∀ r, (s.r r).ph.isPassed → (s.r r).e = s.epoch := fun r hr => by
    rcases hi.passed_e r hr with h | ⟨_, F', hF, hs⟩
    · exact h
    · rw [h1, FPh.waits_wait] at hF; subst hF; exact absurd hs (h2 _)
  have := inv_fl hi (.inst (fun _ => False)) s.epoch s.fcand (max s.floor s.fcand) (dn := s.epoch) (Nat.le_refl _)
    (by rw [h1]; simp [FPh.done])
    (fun _ => hi.lo_act.2 (by rw [h1]; trivial))
    (fun r hr => Or.inl (cur r hr))
    (fun r hr he _ => hi.grace_cur r hr he (by rw [h1]; trivial))
    (fun r hr g k h hg hm => by
      rcases hg with hg | ⟨rfl, _⟩
      · exact hi.grace_all r hr g k h (Or.inl hg) hm
      · exact hi.grace_cur r hr (cur r (RPh.hasS_passed hr)) (by rw [h1]; trivial) k h hm)
    hi.cand_vis (fun r hr he => hi.cand_cur r hr he)
    (floor_up hi (fun r hr => cur r (RPh.hasS_passed hr)))
  exact this

theorem inv_fInst {s : St W R K Sh} (hi : Inv s) (D : K → Prop) (k0 : K) (lw : K → Option Nat)
    (h1 : s.fl = .inst D) (h2 : ¬ D k0) (h3 : NewLower s k0 lw) :
    Inv { s with fl := .inst (fun x => x = k0 ∨ D x), lower := lw } := by
  have notwait : ∀ r, (s.r r).ph.isPassed → (s.r r).e = s.epoch := fun r hr => by
    rcases hi.passed_e r hr with h | ⟨_, F', hF, _⟩
    · exact h
    · rw [h1] at hF; simp [FPh.waits] at hF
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
  have := inv_fl hi .drop s.epoch s.fcand s.floor (Nat.le_refl _)
    (by rw [h1]; simp [FPh.done, h2])
    (fun _ => hi.lo_act.2 (by rw [h1]; trivial))
    (fun r hr => by
      rcases hi.passed_e r hr with h | ⟨_, F, hF, _⟩
      · exact Or.inl h
      · rw [h1] at hF; simp [FPh.waits] at hF)
    (fun r hr he _ => hi.grace_cur r hr he (by rw [h1]; trivial))
    (fun r hr g k h hg hm => hi.grace_all r hr g k h (by
      rcases hg with hg | ⟨hg, _⟩
      · exact Or.inl hg
      · exact Or.inr ⟨hg, by rw [h1]; trivial⟩) hm)
    hi.cand_vis (fun r hr he => hi.cand_cur r hr he) hi.floor_ok
  exact this

theorem inv_fDrop {s : St W R K Sh} (hi : Inv s) (h1 : s.fl = .drop) :
    Inv { s with fl := .idle, lo := s.lo + 1, dropE := set s.dropE s.lo s.epoch } := by
  have busy := hi.lo_act.2 (by rw [h1]; trivial)
  have ii : ∀ k h, ({ s with fl := .idle, lo := s.lo + 1, dropE := set s.dropE s.lo s.epoch } : St W R K Sh).Inst k h ↔ s.Inst k h := by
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
      · rw [h1] at hF; simp [FPh.waits] at hF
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

/-! ### Reclaim grace periods -/

theorem inv_fRStart {s : St W R K Sh} (hi : Inv s) (h1 : s.fl = .idle) :
    Inv { s with fl := .rwait (fun _ => True), epoch := s.epoch + 1, fcand := s.visible } := by
  have := inv_fl hi (.rwait (fun _ => True)) (s.epoch + 1) s.visible s.floor (by omega)
    (by rw [h1]; simp [FPh.done]) (by simp [FPh.busy])
    (fun r hr => by
      rcases hi.passed_e r hr with h | ⟨_, F, hF, _⟩
      · exact Or.inr ⟨by omega, _, Or.inr rfl, trivial⟩
      · rw [h1] at hF; simp [FPh.waits] at hF)
    (by simp [FPh.grace])
    (fun r hr g k h hg hm => hi.grace_all r hr g k h (by simp [FPh.installing] at hg; exact Or.inl hg) hm)
    (Nat.le_refl _) (fun r hr he => absurd (hi.no_next hr he) id) hi.floor_ok
  exact this

theorem inv_fRScan {s : St W R K Sh} (hi : Inv s) (F : Sh → Prop) (sh : Sh) (h1 : s.fl = .rwait F)
    (h2 : ∀ r, (s.r r).ph.isCounted → par (s.r r).e = par (s.epoch - 1) → (s.r r).sh ≠ sh) :
    Inv { s with fl := .rwait (fun x => x ≠ sh ∧ F x) } := by
  have := inv_fl hi (.rwait (fun x => x ≠ sh ∧ F x)) s.epoch s.fcand s.floor (Nat.le_refl _)
    (by rw [h1]; simp [FPh.done]) (by simp [FPh.busy])
    (fun r hr => by
      rcases hi.passed_e r hr with h | ⟨he, F', hF, hs⟩
      · exact Or.inl h
      · rw [h1, FPh.waits_rwait] at hF; subst hF
        refine Or.inr ⟨he, _, Or.inr rfl, h2 r (RPh.passed_counted hr) ?_, hs⟩
        unfold par; rw [← he]; simp)
    (by simp [FPh.grace])
    (fun r hr g k h hg hm => hi.grace_all r hr g k h (by
      simp [FPh.installing] at hg; exact Or.inl hg) hm)
    hi.cand_vis (fun r hr he => hi.cand_cur r hr he) hi.floor_ok
  exact this

theorem inv_fRRestart {s : St W R K Sh} (hi : Inv s) (F : Sh → Prop) (h1 : s.fl = .rwait F) :
    Inv { s with fl := .rwait (fun _ => True) } := by
  have := inv_fl hi (.rwait (fun _ => True)) s.epoch s.fcand s.floor (Nat.le_refl _)
    (by rw [h1]; simp [FPh.done]) (by simp [FPh.busy])
    (fun r hr => by
      rcases hi.passed_e r hr with h | ⟨he, _, _, _⟩
      · exact Or.inl h
      · exact Or.inr ⟨he, _, Or.inr rfl, trivial⟩)
    (by simp [FPh.grace])
    (fun r hr g k h hg hm => hi.grace_all r hr g k h (by
      simp [FPh.installing] at hg; exact Or.inl hg) hm)
    hi.cand_vis (fun r hr he => hi.cand_cur r hr he) hi.floor_ok
  exact this

/-- A reclaim grace period is over: the floor moves up to the candidate. -/
theorem inv_fRDone {s : St W R K Sh} (hi : Inv s) (F : Sh → Prop) (h1 : s.fl = .rwait F)
    (h2 : ∀ x, ¬ F x) :
    Inv { s with fl := .idle, floor := max s.floor s.fcand, doneE := s.epoch } := by
  have cur : ∀ r, (s.r r).ph.isPassed → (s.r r).e = s.epoch := fun r hr => by
    rcases hi.passed_e r hr with h | ⟨_, F', hF, hs⟩
    · exact h
    · rw [h1, FPh.waits_rwait] at hF; subst hF; exact absurd hs (h2 _)
  have := inv_fl hi .idle s.epoch s.fcand (max s.floor s.fcand) (dn := s.epoch) (Nat.le_refl _)
    (by rw [h1]; simp [FPh.done]) (by simp [FPh.busy])
    (fun r hr => Or.inl (cur r hr))
    (by simp [FPh.grace])
    (fun r hr g k h hg hm => hi.grace_all r hr g k h (by
      simp [FPh.installing] at hg; exact Or.inl hg) hm)
    hi.cand_vis (fun r hr he => hi.cand_cur r hr he)
    (floor_up hi (fun r hr => cur r (RPh.hasS_passed hr)))
  exact this

/-! ### Dropping a version -/

theorem inv_vDrop {s : St W R K Sh} (hi : Inv s) (g : Nat) (k : K) (h h' : Nat)
    (_h1 : s.mem g k h) (h2 : s.mem g k h') (h3 : ¬ s.gone g k h') (h4 : h < h')
    (h5' : h' ≤ s.floor) :
    Inv { s with gone := fun g0 k0 h0 => s.gone g0 k0 h0 ∨ (g0 = g ∧ k0 = k ∧ h0 = h) } := by
  have h5 : s.Floor h' := ⟨by have := hi.floor_ok.1; omega,
    fun r hr => by have := hi.floor_ok.2 r hr; omega⟩
  -- `h'` is kept after the drop
  have keep : ¬ (s.gone g k h' ∨ (g = g ∧ k = k ∧ h' = h)) := by
    rintro (x | ⟨_, _, e⟩)
    · exact h3 x
    · omega
  refine { hi with gone_ok := fun g0 k0 h0 hg => ?_ }
  rcases hg with hg | ⟨rfl, rfl, rfl⟩
  · obtain ⟨w, a, b, c, d⟩ := hi.gone_ok g0 k0 h0 hg
    by_cases e : g0 = g ∧ k0 = k ∧ w = h
    · -- its witness is the version dropped now: `h'` is newer still
      obtain ⟨rfl, rfl, rfl⟩ := e
      exact ⟨h', h2, keep, by omega, h5⟩
    · refine ⟨w, a, ?_, c, d⟩
      rintro (x | x)
      · exact b x
      · exact e x
  · exact ⟨h', h2, keep, h4, h5⟩

theorem inv_step {s s' : St W R K Sh} (hi : Inv s) (hs : Step s s') : Inv s' := by
  cases hs with
  | vDrop g k h h' h1 h2 h3 h4 h5 => exact inv_vDrop hi g k h h' h1 h2 h3 h4 h5
  | wStart w ks h1 h2 => exact inv_wStart hi w ks h1 h2
  | wReserve w h1 => exact inv_wReserve hi w h1
  | wApply w k h1 h2 => exact inv_wApply hi w k h1 h2
  | wFinish w h1 h2 => exact inv_wFinish hi w h1 h2
  | wSkip w x h1 h2 h3 => exact inv_wSkip hi w x h1 h2 h3
  | wFound w x h1 h2 h3 h4 => exact inv_wFound hi w x h1 h2 h3 h4
  | wChanged w x hx h1 h2 h3 => exact inv_wChanged hi w x hx h1 h2 h3
  | wEarly w h1 h2 => exact inv_wEarly hi w h1 h2
  | wPub w h1 h2 h3 => exact inv_wPub hi w h1 h2 h3
  | wRet w h1 h2 => exact inv_wRet hi w h1 h2
  | wAbort w h1 h2 => exact inv_wAbort hi w h1 h2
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
  | fRStart h1 => exact inv_fRStart hi h1
  | fRScan F sh h1 h2 => exact inv_fRScan hi F sh h1 h2
  | fRRestart F h1 => exact inv_fRRestart hi F h1
  | fRDone F h1 h2 => exact inv_fRDone hi F h1 h2

theorem inv_init {s : St W R K Sh} (h : Init s) : Inv s := by
  obtain ⟨hw, hr, hrot, hfl, hc, hv, hret, _, hact, hlo, hfloor, hfc, hmem, hgone, hlow, hhist, _⟩ := h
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
    gone_ok := fun g k h hg => absurd hg (hgone g k h)
    floor_ok := ⟨by omega, fun r h => by rw [hr r] at h; cases h⟩
    cand_vis := by omega
    cand_cur := fun r h => by rw [hr r] at h; cases h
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

/-- The memtable part of a lookup may be read over many steps, as a walk
down a version chain does. While a reader holds its snapshot, no version at
or below it appears in any memtable... -/
theorem vis_stable {s s' : St W R K Sh} (hi : Inv s) (hs : Step s s') {r : R}
    (hr : (s.r r).ph.hasS) {g : Nat} {k : K} {h : Nat} (hv : s'.Vis g k (s.r r).S h) :
    s.Vis g k (s.r r).S h := by
  cases hs with
  | wApply w0 k0 h1 _ =>
    obtain ⟨hm | ⟨_, _, rfl⟩, hg, hle⟩ := hv
    · exact ⟨hm, hg, hle⟩
    · have := (hi.pend_h w0 h1).1; have := (hi.snap_le r hr).1; omega
  | wAbort w0 h1 _ =>
    obtain ⟨hm, hg, hle⟩ := hv
    have := (hi.pend_h w0 h1).1; have := (hi.snap_le r hr).1
    exact ⟨hm.1, fun x => hg ⟨x, by omega⟩, hle⟩
  | vDrop g0 k0 h0 h0' _ _ _ _ _ =>
    obtain ⟨hm, hg, hle⟩ := hv
    exact ⟨hm, fun x => hg (Or.inl x), hle⟩
  | _ => exact hv

/-- ...and the newest one at or below it in each memtable is never dropped.
So a chain walk that stops at the first version at or below its snapshot
always finds the same one. -/
theorem newest_kept {s s' : St W R K Sh} (hi : Inv s) (hs : Step s s') {r : R}
    (hr : (s.r r).ph.hasS) {g : Nat} {k : K} {h : Nat} (hv : s.Vis g k (s.r r).S h)
    (hmax : ∀ h', s.Vis g k (s.r r).S h' → h' ≤ h) :
    s'.Vis g k (s.r r).S h := by
  cases hs with
  | wApply w0 k0 _ _ =>
    obtain ⟨hm, hg, hle⟩ := hv; exact ⟨Or.inl hm, hg, hle⟩
  | wAbort w0 h1 _ =>
    obtain ⟨hm, hg, hle⟩ := hv
    have := (hi.pend_h w0 h1).1; have := (hi.snap_le r hr).1
    exact ⟨⟨hm, by omega⟩, fun x => hg x.1, hle⟩
  | vDrop g0 k0 h0 h0' _ h2 h3 h4 h5 =>
    obtain ⟨hm, hg, hle⟩ := hv
    refine ⟨hm, ?_, hle⟩
    rintro (x | ⟨rfl, rfl, rfl⟩)
    · exact hg x
    · -- the newer version kept, at or below the snapshot, would be newer
      have := hi.floor_ok.2 r hr
      have := hmax h0' ⟨h2, h3, by omega⟩; omega
  | _ => exact hv

/-! ## The fast path of a Get

A Get first reads the key's newest version, the way it did before MVCC:
the newest kept version in the newest memtable that has one, or, if no
memtable has the key, the lower layer's entry. If that version is at or
below a watermark the reader saw earlier, it returns it, with no
registration, no snapshot and no chain walk (MVCC.md, section 4.4).

The model takes the fast path's reads as one step. In the code they are
taken under a read stripe, which holds rotations and installs out, so
only the active memtable can change meanwhile, and it is read once, under
its sub-table's mutex. -/

/-- The fast path's read of `k`, for a reader with the cached watermark
`c`: the newest kept version in the newest memtable that has one, if it is
at or below `c`; or the lower layer's entry if no memtable has `k`. (When
the newest version is above `c`, the Get takes the slow path instead.) -/
def St.FastLook (s : St W R K Sh) (k : K) (c : Nat) (res : Option Nat) : Prop :=
  (∃ g h, s.lo ≤ g ∧ g ≤ s.act ∧ s.mem g k h ∧ ¬ s.gone g k h ∧ h ≤ c ∧
     (∀ h', s.mem g k h' → ¬ s.gone g k h' → h' ≤ h) ∧
     (∀ g' h', g < g' → g' ≤ s.act → s.mem g' k h' → s.gone g' k h') ∧ res = some h) ∨
  ((∀ g h, s.lo ≤ g → g ≤ s.act → s.mem g k h → s.gone g k h) ∧ res = s.lower k)

/-- Every write at or below the watermark is in a memtable. -/
theorem hist_applied_vis {s : St W R K Sh} (hi : Inv s) {k : K} {h : Nat}
    (hh : s.hist k h) (hle : h ≤ s.visible) : ∃ g, s.mem g k h := by
  rcases hi.hist_done k h hh with hm | ⟨w, hw, hwh, _⟩
  · exact hm
  · have := (hi.pend_h w hw).1; omega

/-- A version of `k` is kept, or has a newer one kept in its memtable. -/
theorem kept_newer {s : St W R K Sh} (hi : Inv s) {g : Nat} {k : K} {h : Nat}
    (hm : s.mem g k h) : ∃ h', h ≤ h' ∧ s.mem g k h' ∧ ¬ s.gone g k h' := by
  by_cases hg : s.gone g k h
  · obtain ⟨h', hm', hng, hlt, _⟩ := hi.gone_ok g k h hg
    exact ⟨h', Nat.le_of_lt hlt, hm', hng⟩
  · exact ⟨h, Nat.le_refl _, hm, hg⟩

/-- The fast path is right: with a cached watermark `c` at or below the
watermark now (any watermark read earlier is, by `visible_mono`), it
returns what `k` held at the watermark: what a Get that took its snapshot
at that moment would return. It reads no old version, so it needs no
floor, and no registration. -/
theorem fast_newest {s : St W R K Sh} (hi : Inv s) {k : K} {c : Nat} {res : Option Nat}
    (hc : c ≤ s.visible) (hl : s.FastLook k c res) :
    s.Newest k s.visible res := by
  rcases hl with ⟨g, h, hg1, hg2, hm, hng, hhc, hmax, hnone, rfl⟩ | ⟨hnone, hres⟩
  · have hv : h ≤ s.visible := by omega
    refine ⟨(hi.mem_hist g k h hm).1, hv, ?_⟩
    intro h' hh hle'
    obtain ⟨g', hm'⟩ := hist_applied_vis hi hh hle'
    obtain ⟨h'', hge, hm'', hng''⟩ := kept_newer hi hm'
    rcases Nat.lt_trichotomy g' g with hlt | heq | hgt
    · exact Nat.le_of_lt (hi.gen_order g' k h' g k h hm' hm hlt)
    · subst heq; have := hmax h'' hm'' hng''; omega
    · exact absurd (hnone g' h'' hgt (hi.mem_hist g' k h'' hm'').2.2 hm'') hng''
  · -- no memtable has `k`: what the watermark covers was installed
    have below : ∀ h', s.hist k h' → h' ≤ s.visible → s.Inst k h' := by
      intro h' hh hle'
      obtain ⟨g', hm'⟩ := hist_applied_vis hi hh hle'
      obtain ⟨h'', _, hm'', hng''⟩ := kept_newer hi hm'
      by_cases hlo : s.lo ≤ g'
      · exact absurd (hnone g' h'' hlo (hi.mem_hist g' k h'' hm'').2.2 hm'') hng''
      · exact Or.inl ⟨g', by omega, hm'⟩
    subst hres
    cases hlow : s.lower k with
    | none =>
      intro h' hh hle'
      exact hi.lower_none k hlow h' (below h' hh hle')
    | some h0 =>
      obtain ⟨hin, hmax⟩ := hi.lower_some k h0 hlow
      obtain ⟨gi, hst, hmi⟩ := Inst_started hin
      exact ⟨(hi.mem_hist gi k h0 hmi).1, hi.frozen_vis gi k h0 (hi.started_lt hst) hmi,
        fun h' hh hle' => hmax h' (below h' hh hle')⟩

/-- The watermark never goes down. So a watermark a reader read earlier is
at or below the watermark now, and the fast path may compare with it. -/
theorem visible_mono {s s' : St W R K Sh} (hs : Step s s') : s.visible ≤ s'.visible := by
  cases hs <;> simp only [St.abort] <;> omega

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
    obtain ⟨h, _, hv, hmax⟩ := exists_max (fun h => s.Vis g k S h) S ⟨h0, hv0.2.2, hv0⟩
    refine ⟨some h, Or.inl ⟨g, h, hlo, hg, hv, fun h' hv' => hmax h' hv'.2.2 hv', ?_, rfl⟩⟩
    intro g' h' hlt hle hv'
    have := gmax g' hle ⟨by omega, h', hv'⟩
    omega
  · refine ⟨s.lower k, Or.inr ⟨fun g h hlo hle hv => hany ⟨g, hle, hlo, h, hv⟩, rfl⟩⟩

/-! ## Ordered scans

An iterator does not look keys up by name: it finds them, merging the
keys of the memtables it loaded, at its snapshot, with the lower layer's.
A key is a candidate if a loaded memtable has a version of it at or below
the snapshot, or the lower layer has it. The scan is right if the
candidates are exactly the keys with a value at the snapshot, each read
as `Lookup` reads it (`lookup_newest`), and if a candidate stays one while
the scan goes on, so that the scan finds it whenever it gets there. -/

/-- `k` is a candidate for a scan of `(vlo, vact)` at snapshot `S`. -/
def St.Cand (s : St W R K Sh) (vlo vact S : Nat) (k : K) : Prop :=
  (∃ g h, vlo ≤ g ∧ g ≤ vact ∧ s.Vis g k S h) ∨ s.lower k ≠ none

/-- A key has one value at a snapshot. -/
theorem newest_unique {s : St W R K Sh} {k : K} {S : Nat} {a b : Option Nat}
    (ha : s.Newest k S a) (hb : s.Newest k S b) : a = b := by
  cases a with
  | none =>
    cases b with
    | none => rfl
    | some h => exact absurd hb.2.1 (ha h hb.1)
  | some h =>
    cases b with
    | none => exact absurd ha.2.1 (hb h ha.1)
    | some h' =>
      have h1 := ha.2.2 h' hb.1 hb.2.1
      have h2 := hb.2.2 h ha.1 ha.2.1
      rw [Nat.le_antisymm h2 h1]

/-- Every key with a value at the snapshot is a candidate. -/
theorem scan_complete {s : St W R K Sh} (hi : Inv s) {r : R} (hr : (s.r r).ph = .ready)
    {k : K} {h : Nat} (hn : s.Newest k (s.r r).S (some h)) :
    s.Cand (s.r r).vlo (s.r r).vact (s.r r).S k := by
  obtain ⟨res, hl⟩ := lookup_exists s (s.r r).vlo (s.r r).vact (s.r r).S k
  have e := newest_unique (lookup_newest hi hr hl) hn
  rcases hl with ⟨g, h', hg1, hg2, hv, _⟩ | ⟨_, hres⟩
  · exact Or.inl ⟨g, h', hg1, hg2, hv⟩
  · refine Or.inr ?_
    rw [← hres, e]; simp

/-- A key that is not a candidate has no value at the snapshot. -/
theorem scan_sound {s : St W R K Sh} (hi : Inv s) {r : R} (hr : (s.r r).ph = .ready)
    {k : K} (hc : ¬ s.Cand (s.r r).vlo (s.r r).vact (s.r r).S k) :
    s.Newest k (s.r r).S none := by
  have hl : s.Lookup (s.r r).vlo (s.r r).vact (s.r r).S k none := by
    refine Or.inr ⟨fun g h a b c => hc (Or.inl ⟨g, h, a, b, c⟩), ?_⟩
    cases e : s.lower k with
    | none => rfl
    | some _ => exact absurd (Or.inr (by rw [e]; simp)) hc
  exact lookup_newest hi hr hl

/-- An install never takes a key out of the lower layer. -/
theorem lower_stable {s s' : St W R K Sh} (hs : Step s s') {k : K}
    (hk : s.lower k ≠ none) : s'.lower k ≠ none := by
  cases hs with
  | fInst D k0 lw _ _ h3 =>
    rcases h3 with ⟨h, _, _, rfl⟩ | ⟨_, rfl⟩
    · show set s.lower k0 (some h) k ≠ none
      by_cases e : k = k0
      · subst e; simp [set]
      · simp [set, e]; exact hk
    · exact hk
  | _ => exact hk

/-- A candidate stays one while the reader holds its snapshot: through any
step but the reader's own. -/
theorem cand_stable {s s' : St W R K Sh} (hi : Inv s) (hs : Step s s') {r : R}
    (hr : (s.r r).ph.hasS) {vlo vact : Nat} {k : K}
    (hc : s.Cand vlo vact (s.r r).S k) : s'.Cand vlo vact (s.r r).S k := by
  rcases hc with ⟨g, h0, hg1, hg2, hv0⟩ | hl
  · obtain ⟨h, _, hv, hmax⟩ :=
      exists_max (fun h => s.Vis g k (s.r r).S h) (s.r r).S ⟨h0, hv0.2.2, hv0⟩
    exact Or.inl ⟨g, h, hg1, hg2,
      newest_kept hi hs hr hv (fun h' hv' => hmax h' hv'.2.2 hv')⟩
  · exact Or.inr (lower_stable hs hl)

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

/-! ## Reusing a dropped memtable

A View keeps the memtables of the version it loaded (`vlo .. vact`) for
its lifetime, and reads them after the flusher has dropped them. The code
reuses a dropped memtable's memory for a later active one, so it must not
do that while a reader may still have it in its version. The rule: reuse
generation `g` only once a grace period that began after `g`'s drop has
ended (`dropE g < doneE`). `reuse_safe`: then no ready reader has `g` in
its version. -/

/-- The bookkeeping behind the reuse rule, on top of `Inv`. -/
structure Inv2 (s : St W R K Sh) : Prop where
  done_le : s.doneE ≤ s.epoch
  /-- Every reader past its check registered at or after the end of the
  last grace period. -/
  passed_done : ∀ r, (s.r r).ph.isPassed → s.doneE ≤ (s.r r).e
  /-- A ready reader that has a dropped generation in its version
  registered no later than that drop. -/
  ready_drop : ∀ r, (s.r r).ph = .ready → ∀ g, (s.r r).vlo ≤ g → g < s.lo →
    (s.r r).e ≤ s.dropE g

/-- `Inv2` reads only the readers, `lo`, the epoch and the two ghosts. -/
theorem inv2_congr {s s' : St W R K Sh} (hr : s'.r = s.r) (hlo : s'.lo = s.lo)
    (he : s'.epoch = s.epoch) (hd : s'.doneE = s.doneE) (hdr : s'.dropE = s.dropE)
    (h2 : Inv2 s) : Inv2 s' := by
  refine ⟨?_, ?_, ?_⟩
  · rw [hd, he]; exact h2.done_le
  · intro r hp; rw [hr] at hp ⊢; rw [hd]; exact h2.passed_done r hp
  · intro r hp g h1 h3; rw [hr] at hp h1 ⊢; rw [hlo] at h3; rw [hdr]
    exact h2.ready_drop r hp g h1 h3

/-- A step that changes only reader `r0`, keeping its epoch and its loaded
version if it was past its check, or putting it before its check. -/
theorem inv2_reader {s : St W R K Sh} (_hi : Inv s) (h2 : Inv2 s) (r0 : R) (v : Rd K Sh)
    (hp : v.ph.isPassed → s.doneE ≤ v.e)
    (hrd : v.ph = .ready → ∀ g, v.vlo ≤ g → g < s.lo → v.e ≤ s.dropE g) :
    Inv2 { s with r := set s.r r0 v } := by
  refine ⟨h2.done_le, fun r hr => ?_, fun r hr g h1 h3 => ?_⟩
  · by_cases e : r = r0
    · subst e; simp only [set_same] at hr ⊢; exact hp hr
    · simp only [set_ne _ _ e] at hr ⊢; exact h2.passed_done r hr
  · by_cases e : r = r0
    · subst e; simp only [set_same] at hr h1 ⊢; exact hrd hr g h1 h3
    · simp only [set_ne _ _ e] at hr h1 ⊢; exact h2.ready_drop r hr g h1 h3

/-- At the end of a grace period every reader past its check registered in
the current epoch. -/
theorem passed_cur {s : St W R K Sh} (hi : Inv s) {F : Sh → Prop} (h1 : s.fl.waits F)
    (h2 : ∀ x, ¬ F x) : ∀ r, (s.r r).ph.isPassed → (s.r r).e = s.epoch := fun r hr => by
  rcases hi.passed_e r hr with h | ⟨_, F', hF, hs⟩
  · exact h
  · rcases h1 with h1 | h1 <;> rcases hF with hF | hF <;> rw [h1] at hF <;>
      simp at hF <;> subst hF <;> exact absurd hs (h2 _)

theorem inv2_step {s s' : St W R K Sh} (hi : Inv s) (h2 : Inv2 s) (hs : Step s s') : Inv2 s' := by
  cases hs with
  | rLoad r h1 => exact inv2_reader hi h2 r _ (by simp [RPh.isPassed]) (by simp)
  | rInc r sh h1 => exact inv2_reader hi h2 r _ (by simp [RPh.isPassed]) (by simp)
  | rOk r h1 he => exact inv2_reader hi h2 r _ (fun _ => by rw [he]; exact h2.done_le) (by simp)
  | rFail r _ _ => exact inv2_reader hi h2 r _ (by simp [RPh.isPassed]) (by simp)
  | rSnap r h1 =>
    have hp : (s.r r).ph.isPassed := by rw [h1]; trivial
    exact inv2_reader hi h2 r _ (fun _ => h2.passed_done r hp) (by simp)
  | rVer r h1 =>
    have hp : (s.r r).ph.isPassed := by rw [h1]; trivial
    exact inv2_reader hi h2 r _ (fun _ => h2.passed_done r hp)
      (fun _ g h3 h4 => by simp at h3; omega)
  | rLook r k res h1 _ =>
    have hp : (s.r r).ph.isPassed := by rw [h1]; trivial
    exact inv2_reader hi h2 r _ (fun _ => h2.passed_done r hp)
      (fun _ => h2.ready_drop r h1)
  | rUnreg r _ => exact inv2_reader hi h2 r _ (by simp [RPh.isPassed]) (by simp)
  | fFlip h1 =>
    exact ⟨by have := h2.done_le; dsimp only; omega, h2.passed_done, h2.ready_drop⟩
  | fRStart h1 =>
    exact ⟨by have := h2.done_le; dsimp only; omega, h2.passed_done, h2.ready_drop⟩
  | fWaitDone F h1 h3 =>
    have cur := passed_cur hi (Or.inl h1) h3
    exact ⟨Nat.le_refl _, fun r hr => by dsimp only at hr ⊢; have := cur r hr; omega, h2.ready_drop⟩
  | fRDone F h1 h3 =>
    have cur := passed_cur hi (Or.inr h1) h3
    exact ⟨Nat.le_refl _, fun r hr => by dsimp only at hr ⊢; have := cur r hr; omega, h2.ready_drop⟩
  | fDrop h1 =>
    refine ⟨h2.done_le, h2.passed_done, fun r hr g h3 h4 => ?_⟩
    dsimp only at hr h3 h4 ⊢
    by_cases e : g = s.lo
    · subst e; simp only [set_same]
      exact hi.epoch_le r (Or.inl (by rw [hr]; trivial))
    · rw [set_ne _ _ e]; exact h2.ready_drop r hr g h3 (by omega)
  | vDrop => exact inv2_congr (s := s) rfl rfl rfl rfl rfl h2
  | wStart => exact inv2_congr (s := s) rfl rfl rfl rfl rfl h2
  | wReserve => exact inv2_congr (s := s) rfl rfl rfl rfl rfl h2
  | wApply => exact inv2_congr (s := s) rfl rfl rfl rfl rfl h2
  | wFinish => exact inv2_congr (s := s) rfl rfl rfl rfl rfl h2
  | wSkip => exact inv2_congr (s := s) rfl rfl rfl rfl rfl h2
  | wFound => exact inv2_congr (s := s) rfl rfl rfl rfl rfl h2
  | wChanged => exact inv2_congr (s := s) rfl rfl rfl rfl rfl h2
  | wEarly => exact inv2_congr (s := s) rfl rfl rfl rfl rfl h2
  | wPub => exact inv2_congr (s := s) rfl rfl rfl rfl rfl h2
  | wRet => exact inv2_congr (s := s) rfl rfl rfl rfl rfl h2
  | wAbort => exact inv2_congr (s := s) rfl rfl rfl rfl rfl h2
  | rtStart => exact inv2_congr (s := s) rfl rfl rfl rfl rfl h2
  | rtWait => exact inv2_congr (s := s) rfl rfl rfl rfl rfl h2
  | rtVis => exact inv2_congr (s := s) rfl rfl rfl rfl rfl h2
  | rtSwap => exact inv2_congr (s := s) rfl rfl rfl rfl rfl h2
  | rtRel => exact inv2_congr (s := s) rfl rfl rfl rfl rfl h2
  | fStart => exact inv2_congr (s := s) rfl rfl rfl rfl rfl h2
  | fScan => exact inv2_congr (s := s) rfl rfl rfl rfl rfl h2
  | fRestart => exact inv2_congr (s := s) rfl rfl rfl rfl rfl h2
  | fInst => exact inv2_congr (s := s) rfl rfl rfl rfl rfl h2
  | fDone => exact inv2_congr (s := s) rfl rfl rfl rfl rfl h2
  | fRScan => exact inv2_congr (s := s) rfl rfl rfl rfl rfl h2
  | fRRestart => exact inv2_congr (s := s) rfl rfl rfl rfl rfl h2

theorem reach_inv2 {s : St W R K Sh} (h : Reach s) : Inv s ∧ Inv2 s := by
  induction h with
  | init _ h =>
    refine ⟨inv_init h, ?_⟩
    obtain ⟨_, hr, _, _, _, _, _, he, _, _, _, _, _, _, _, _, hd⟩ := h
    refine ⟨by omega, ?_, ?_⟩
    · intro r hp; rw [hr r] at hp; cases hp
    · intro r hp; rw [hr r] at hp; cases hp
  | step _ _ _ hs ih => exact ⟨inv_step ih.1 hs, inv2_step ih.1 ih.2 hs⟩

/-- A dropped generation whose drop came before the start of a grace period
that has ended is in no ready reader's version: its memory may be reused. -/
theorem reuse_safe {s : St W R K Sh} (h : Reach s) {g : Nat} (hg : g < s.lo)
    (hd : s.dropE g < s.doneE) {r : R} (hr : (s.r r).ph = .ready) : g < (s.r r).vlo := by
  obtain ⟨_, h2⟩ := reach_inv2 h
  have hp : (s.r r).ph.isPassed := by rw [hr]; trivial
  have := h2.passed_done r hp
  rcases Nat.lt_or_ge g (s.r r).vlo with hc | hc
  · exact hc
  · have := h2.ready_drop r hr g hc hg
    omega

#print axioms snapshot_reads
#print axioms readers_never_wait
#print axioms lookup_exists
#print axioms vis_stable
#print axioms newest_kept
#print axioms fast_newest
#print axioms visible_mono
#print axioms scan_complete
#print axioms scan_sound
#print axioms cand_stable
#print axioms reuse_safe

end NewLocking.MVCC
