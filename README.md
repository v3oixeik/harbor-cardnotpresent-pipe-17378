# harbor-cardnotpresent-pipe-17378

Version 3.0.0. Card-not-present risk ETL refactor, category B4.

Architecture first: ingest owns validation, dedup, and DLQ
routing. Velocity owns trailing window counts. Label join
owns AS OF safety. Watermark owns replay filtering and
canonical digest parity. Database store owns real pg8000
persistence. Cache store owns real redis velocity caching.
HTTP service owns real TCP endpoints. Persistence bridges
a run to both live stores. Each invariant has a behavior
test and at least one detected mutant.

Layout: environment holds the pipeline, seed generator, and
starting source. db/init holds the single Postgres schema.
fixtures holds a small sample event file. solution holds
solve.sh plus reference and alternative patches. tests holds
behavior, layer, integrity, live integration, and
anti-cheat suites. milestones and checkpoints hold the M1
to M4 plan and replay state. audit holds the architecture
comparison, runners, and measured logs from the last full
verification.

Verify locally: run python3 audit/verify_all.py from the
repository root. It checks nop failure, reference pass,
alternative pass, seven negative controls, mutation
detection rate, milestone replay, fixture reproducibility,
SPDX inventory, and compliance scan. Then run
sha256sum -c audit/SHA256SUMS.

Verify in containers: run docker compose build, then
docker compose run --rm verify. The verify service waits
for db, cache, and api health, then runs the full suite
including tests/test_live_integration.py against real
Postgres, real Redis, and the real HTTP service. The agent
image itself contains requirements.lock, environment,
db/init, fixtures, and instruction files only.
