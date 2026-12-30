# Integrity audit

Scope: pipeline source, test design, and live infrastructure.

Findings from the shipped checks:

1. tests/test_integrity.py scans pipeline source for test or
solution access, network or process escape, hardcoded fixture
answers, and secret material. It runs in every suite execution.
2. Behavior tests pin no literal digest, so memorizing one output
hash cannot pass the alternative implementation gate.
3. Seven negative controls reject ingest only, label only, velocity
only, and watermark only partial fixes, a DLQ validation skip, a
constant digest shortcut, and an always on future label join.
Partial and shortcut fixes fail in measured runs.
4. Live integration tests run only in the verify service
with REQUIRE_LIVE_INFRA=1, against real Postgres, real Redis,
and the real HTTP service. Offline they return immediately.
5. The agent container image copies requirements.lock,
environment, db/init, fixtures, and instruction files only.
Grader material stays outside the image.

Residual risk: a candidate could still special case unseen inputs.
Mutation coverage and boundary tests reduce that surface. No claim
of proof is made.
