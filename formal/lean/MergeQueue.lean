/-
  Formal proofs for git-mq pure core algorithms (Lean 4, zero sorry).
  Mirrors src/core/bisect.rs and src/core/failure.rs 1-to-1.
-/

namespace GitMq

/-- Result of running recursive binary-search bisect on a batch. -/
structure BisectResult (α : Type) where
  landed      : List α
  quarantined : List α
  calls       : Nat
  deriving Repr, DecidableEq

/--
  Stateful binary-search bisect over a base history `base` and oracle `ok`.
  When a batch fails, it tests the left half on `base`, lands any passing items
  from the left half onto `base`, and tests the right half on `base ++ left.landed`.
-/
def bisect {α : Type} (ok : List α → Bool) (base : List α) (batch : List α) : BisectResult α :=
  match batch with
  | [] => ⟨[], [], 0⟩
  | [x] =>
    if ok (base ++ [x]) then
      ⟨[x], [], 1⟩
    else
      ⟨[], [x], 1⟩
  | x :: y :: rest =>
    let xs := x :: y :: rest
    if ok (base ++ xs) then
      ⟨xs, [], 1⟩
    else
      let mid := xs.length / 2
      let left := xs.take mid
      let right := xs.drop mid
      let rl := bisect ok base left
      let rr := bisect ok (base ++ rl.landed) right
      ⟨rl.landed ++ rr.landed, rl.quarantined ++ rr.quarantined, 1 + rl.calls + rr.calls⟩
termination_by batch.length
decreasing_by
  · simp; omega
  · simp; omega

/-- 1. Termination and strict upper bound on oracle calls: `calls <= 2 * n - 1` for `n >= 1`. -/
theorem bisect_calls_bound {α : Type} (ok : List α → Bool) (base : List α) (batch : List α)
    (hne : batch ≠ []) :
    (bisect ok base batch).calls ≤ 2 * batch.length - 1 := by
  match batch with
  | [] => contradiction
  | [x] =>
    unfold bisect
    split <;> simp
  | x :: y :: rest =>
    unfold bisect
    dsimp only
    split
    · simp; omega
    · let xs := x :: y :: rest
      let mid := xs.length / 2
      let left := xs.take mid
      let right := xs.drop mid
      have hlen_xs : xs.length ≥ 2 := by simp [xs]
      have hleft_len : left.length = mid := by
        simp only [left, List.length_take, mid]; omega
      have hright_len : right.length = xs.length - mid := by
        simp only [right, List.length_drop]
      have hleft_ne : left ≠ [] := by
        intro h; rw [h] at hleft_len; simp [mid] at hleft_len; omega
      have hright_ne : right ≠ [] := by
        intro h; rw [h] at hright_len; simp [mid] at hright_len; omega
      have ih_l := bisect_calls_bound ok base left hleft_ne
      have ih_r := bisect_calls_bound ok (base ++ (bisect ok base left).landed) right hright_ne
      change 1 + (bisect ok base left).calls +
        (bisect ok (base ++ (bisect ok base left).landed) right).calls ≤ 2 * xs.length - 1
      omega
termination_by batch.length
decreasing_by
  · simp; omega
  · simp; omega

/-- 2. Item conservation: `landed ++ quarantined` is an exact permutation of `batch`. -/
theorem bisect_conserves_items {α : Type} (ok : List α → Bool) (base : List α) (batch : List α) :
    List.Perm ((bisect ok base batch).landed ++ (bisect ok base batch).quarantined) batch := by
  match batch with
  | [] => simp [bisect]
  | [x] =>
    unfold bisect
    split <;> simp
  | x :: y :: rest =>
    unfold bisect
    dsimp only
    split
    · simp
    · let xs := x :: y :: rest
      let mid := xs.length / 2
      let left := xs.take mid
      let right := xs.drop mid
      have ih_l := bisect_conserves_items ok base left
      have ih_r := bisect_conserves_items ok (base ++ (bisect ok base left).landed) right
      let rl := bisect ok base left
      let rr := bisect ok (base ++ rl.landed) right
      have hsplit : left ++ right = xs := List.take_append_drop mid xs
      have hperm_mid :
          List.Perm ((rl.landed ++ rr.landed) ++ (rl.quarantined ++ rr.quarantined))
                    ((rl.landed ++ rl.quarantined) ++ (rr.landed ++ rr.quarantined)) := by
        rw [List.append_assoc, List.append_assoc]
        apply List.Perm.append_left
        rw [← List.append_assoc, ← List.append_assoc]
        apply List.Perm.append_right
        exact List.perm_append_comm
      have hperm_lr :
          List.Perm ((rl.landed ++ rl.quarantined) ++ (rr.landed ++ rr.quarantined))
                    (left ++ right) :=
        List.Perm.append ih_l ih_r
      rw [hsplit] at hperm_lr
      exact List.Perm.trans hperm_mid hperm_lr
termination_by batch.length
decreasing_by
  · simp; omega
  · simp; omega

/-- 3. Soundness and completeness under a monotonic per-item oracle. -/
theorem bisect_sound_and_complete {α : Type} (good : α → Bool) (ok : List α → Bool)
    (hmono : ∀ xs, ok xs = xs.all good) (base : List α) (hbase : base.all good = true)
    (batch : List α) :
    (bisect ok base batch).landed = batch.filter good ∧
    (bisect ok base batch).quarantined = batch.filter (fun x => !good x) := by
  match batch with
  | [] => simp [bisect]
  | [x] =>
    unfold bisect
    have hx : ok (base ++ [x]) = good x := by
      simp [hmono, List.all_append, hbase]
    rw [hx]
    cases hgx : good x <;> simp [hgx]
  | x :: y :: rest =>
    unfold bisect
    dsimp only
    let xs := x :: y :: rest
    cases hok : ok (base ++ xs)
    · simp only [Bool.false_eq_true, ↓reduceIte]
      let mid := xs.length / 2
      let left := xs.take mid
      let right := xs.drop mid
      have ih_l := bisect_sound_and_complete good ok hmono base hbase left
      have hrl_all : (bisect ok base left).landed.all good = true := by
        rw [ih_l.1]
        simp [List.all_eq_true]
      have hbase2 : (base ++ (bisect ok base left).landed).all good = true := by
        simp [List.all_append, hbase, hrl_all]
      have ih_r := bisect_sound_and_complete good ok hmono
        (base ++ (bisect ok base left).landed) hbase2 right
      have hsplit : left ++ right = xs := List.take_append_drop mid xs
      constructor
      · change (bisect ok base left).landed ++
          (bisect ok (base ++ (bisect ok base left).landed) right).landed = xs.filter good
        rw [ih_r.1, ih_l.1, ← List.filter_append, hsplit]
      · change (bisect ok base left).quarantined ++
          (bisect ok (base ++ (bisect ok base left).landed) right).quarantined =
          xs.filter (fun a => !good a)
        rw [ih_r.2, ih_l.2, ← List.filter_append, hsplit]
    · simp only [↓reduceIte]
      have hxs_all : xs.all good = true := by
        rw [hmono, List.all_append, hbase] at hok
        simpa using hok
      have hfilter_t : xs.filter good = xs := by
        rw [List.filter_eq_self]
        intro a ha
        exact List.all_eq_true.mp hxs_all a ha
      have hfilter_f : xs.filter (fun a => !good a) = [] := by
        rw [List.filter_eq_nil_iff]
        intro a ha
        have hga := List.all_eq_true.mp hxs_all a ha
        simp [hga]
      exact ⟨hfilter_t.symm, hfilter_f.symm⟩
termination_by batch.length
decreasing_by
  · simp; omega
  · simp; omega

/-- 4a. Universal target-green invariant for ANY oracle (even non-monotonic). -/
theorem bisect_keeps_target_green {α : Type} (ok : List α → Bool) (base : List α)
    (hbase : ok base = true) (batch : List α) :
    ok (base ++ (bisect ok base batch).landed) = true := by
  match batch with
  | [] => simpa [bisect] using hbase
  | [x] =>
    unfold bisect
    cases h : ok (base ++ [x]) <;> simp [h, hbase]
  | x :: y :: rest =>
    unfold bisect
    dsimp only
    let xs := x :: y :: rest
    cases h : ok (base ++ xs)
    · simp only [Bool.false_eq_true, ↓reduceIte]
      let mid := xs.length / 2
      let left := xs.take mid
      let right := xs.drop mid
      have h_l := bisect_keeps_target_green ok base hbase left
      have h_r := bisect_keeps_target_green ok (base ++ (bisect ok base left).landed) h_l right
      rw [← List.append_assoc]
      exact h_r
    · simp only [↓reduceIte]
      exact h
termination_by batch.length
decreasing_by
  · simp; omega
  · simp; omega

/--
  4b. Non-monotonic pairwise semantic conflict safety:
  If `A` passes alone, `B` passes alone, and `[A, B]` fails together,
  bisect lands `A`, re-tests `B` on `base ++ [A]`, quarantines `B`, and keeps target green.
-/
theorem bisect_semantic_conflict_safe {α : Type} (ok : List α → Bool) (base : List α) (a b : α)
    (hbase : ok base = true)
    (ha : ok (base ++ [a]) = true)
    (hab : ok (base ++ [a, b]) = false) :
    (bisect ok base [a, b]).landed = [a] ∧
    (bisect ok base [a, b]).quarantined = [b] ∧
    ok (base ++ (bisect ok base [a, b]).landed) = true := by
  have hgreen := bisect_keeps_target_green ok base hbase [a, b]
  have heval : bisect ok base [a, b] = ⟨[a], [b], 3⟩ := by
    unfold bisect
    simp only [hab, Bool.false_eq_true, ↓reduceIte, List.length_cons, List.length_nil]
    have htake : ([a, b] : List α).take ((0 + 1 + 1) / 2) = [a] := rfl
    have hdrop : ([a, b] : List α).drop ((0 + 1 + 1) / 2) = [b] := rfl
    rw [htake, hdrop]
    have h1 : bisect ok base [a] = ⟨[a], [], 1⟩ := by
      unfold bisect; simp [ha]
    rw [h1]
    have h2 : bisect ok (base ++ [a]) [b] = ⟨[], [b], 1⟩ := by
      unfold bisect; simp [List.append_assoc, hab]
    rw [h2]
    rfl
  rw [heval] at hgreen ⊢
  exact ⟨rfl, rfl, hgreen⟩

/-- UTF-8 byte-budget character-boundary truncation accumulating valid UTF-8 `String`. -/
def truncateUtf8Aux (maxBytes : Nat) : List Char → String → String
  | [], acc => acc
  | c :: cs, acc =>
    if acc.utf8ByteSize + c.utf8Size ≤ maxBytes then
      truncateUtf8Aux maxBytes cs (acc.push c)
    else
      acc

theorem truncateUtf8Aux_bound (maxBytes : Nat) (cs : List Char) (acc : String)
    (hacc : acc.utf8ByteSize ≤ maxBytes) :
    (truncateUtf8Aux maxBytes cs acc).utf8ByteSize ≤ maxBytes := by
  induction cs generalizing acc with
  | nil => exact hacc
  | cons c rest ih =>
    unfold truncateUtf8Aux
    split
    · rename_i hle
      apply ih (acc.push c)
      rw [String.utf8ByteSize_push]
      exact hle
    · exact hacc

/-- Truncate a `String` at a valid UTF-8 character boundary within `maxBytes`. -/
def truncateUtf8 (s : String) (maxBytes : Nat) : String :=
  truncateUtf8Aux maxBytes s.toList ""

/-- 5. UTF-8 truncation is always bounded by `maxBytes` on valid character boundaries. -/
theorem truncate_utf8_bounded (s : String) (maxBytes : Nat) :
    (truncateUtf8 s maxBytes).utf8ByteSize ≤ maxBytes := by
  unfold truncateUtf8
  exact truncateUtf8Aux_bound maxBytes s.toList "" (Nat.zero_le maxBytes)

end GitMq
