# harbor-cardnotpresent-pipe-17378

Harbor task environment for a remote payment risk ETL refactor.
Architecture first: ingest owns validation, dedup, and DLQ routing.
Velocity owns trailing window counts. Label join owns AS OF safety.
Watermark owns replay filtering and canonical digest parity. Each
invariant has a behavior test and at least one killing mutant.

## Layout

environment holds the legacy pipeline, seed generator, and schema.
solution holds solve.sh plus reference and alternative patches.
tests holds behavior and integrity suites. milestones and
checkpoints hold the M1 to M4 plan and replay state. audit holds the architecture
comparison, runners and measured logs from the last full verification.

## Verify locally

Run python3 audit/verify_all.py from the repository root. It checks
nop failure, reference pass, alternative pass, seven negative
controls, mutation detection rate, milestone replay, isolated trial,
fixture reproducibility, SPDX inventory, and compliance scan. Then
run sha256sum -c audit/SHA256SUMS.

Local verification uses the Python standard library only. Docker
definitions ship for a containerized run with pinned dependencies.
No Docker timing is claimed in the audit logs.

## Verify in containers

Run docker compose build, then run the test suite inside the app
service with tests mounted by the grader. The agent image itself
contains environment and instruction files only.
