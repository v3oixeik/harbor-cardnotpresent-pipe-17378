# Isolated model trial report

Trial model: a strong coding agent (Muse Spark) working as an
independent trial solver. Isolation boundary: a fresh copy at
/tmp/isolated_trial_17378 holding only environment, instruction.md,
and task.yaml. Tests, solution, audit, and checkpoints were not
copied in and were not read during the attempt. The instruction
digest recorded at setup is
81a8d86b44b6e3477121a5d69ef426b1e24ab223f6445a5481f32656e427f69b.

Timeline, all 2026-12-28 UTC. 19:07:32 isolated copy created.
19:07:33 instruction and four legacy modules read, seed fixture
confirmed at 12000 events, 900 late, 350 disputes, 45 corrupt.
19:07:36 legacy flaws probed directly: ingest returned duplicates
and corrupt rows with an empty DLQ, velocity counted a future row,
the AS OF join labeled from a future dispute, and replay ignored
the watermark while advance_watermark regressed. 19:07:45 all four
modules rewritten inside the isolated copy. 19:07:49 self check
probes passed: fixture ingest 12900 valid and 45 DLQ, window edge
count 1, corrupt row retry kept, shuffled digest invariant, replay
parity true, rollback held, future label 0. 19:07:50 tests mounted
from outside for scoring only. 19:07:51 scoring finished.

Result: 57 passed, 0 failed, suite elapsed 0.626 seconds. The
attempt modules are preserved in audit/model_trial_attempt, and
audit/run_model_trial.py rebuilds the same isolation boundary,
overlays those modules, mounts tests for scoring, and verifies the
recorded score without rewriting this trajectory.

Coupled difficulties found during the attempt. Validation must run
before a dedup key is claimed, or a corrupt row blocks a later valid
retry. Velocity and digest must reuse ingest dedup, or duplicates
leak across modules. The digest projection must cover every field,
or a field change stays invisible. Watermark advance and replay
must agree as one state machine, including rollback attempts.

Ambiguities noted and closed. During the trial, the DLQ row shape
was not spelled out in instruction.md; the attempt used event plus
error_code keys and the suite accepted that shape. That finding has
now been written back into instruction.md: each DLQ output row is a
mapping with exactly two keys, `event` holding the original rejected
input row unchanged and `error_code` holding exactly one code from
the closed set listed there, with no other keys, and replay returns
the same shape. The ambiguity the trial surfaced is therefore
clarified in the revised instruction, so a later solver needs no
guess on this point. The digest canonical form is free by design.
Velocity omits zero count keys. None of these changed the outcome.

Difficulty calibration. A strong model with the full instruction
solves all four coupled modules in one pass in about twenty seconds
of wall time. That does not make the task trivial: every single
module partial fix in the negative controls still fails, and the
coupled invariants are where a weaker attempt breaks. The honest
reading is expert level coupling with a clear specification, not
long edit volume.
