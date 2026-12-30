# CNP risk ETL refactor

## Failure mode first

The legacy cron pipeline double counts device velocity, leaks future
dispute labels into feature snapshots, lets corrupt rows commit with
valid rows, and produces a different snapshot digest on every replay.
Fix the four modules under environment/pipeline. Keep every public
function signature. Do not read tests or solution material.

## Data contract

One event is a mapping with event_id, partition_id, ts, amount_cents,
currency, device_hash, and account_id. Valid currencies are USD, EUR,
and GBP. Amounts are positive integer cents up to 100000000. A device
hash is 64 lowercase hex characters. Partition ids are non negative
integers. Timestamps are positive integers. Boolean values are not
integers for this contract.

## Required behavior

Ingest returns valid rows and DLQ rows. Dedup key is the pair
(event_id, partition_id). First occurrence wins. Valid rows sort by
ts, then event_id, then partition_id.

Each DLQ output row is a mapping with exactly two keys: `event` and
`error_code`, and no other keys. The `event` value is the original
rejected input row, unchanged. The `error_code` value is a string
holding exactly one code from this closed set: `not_a_mapping`,
`bad_event_id`, `bad_partition`, `bad_timestamp`, `bad_amount`,
`amount_too_large`, `bad_currency`, `bad_device_hash`, `bad_account`.
Validation order follows that listing, with amount size checked after
amount shape. Dropped exact key duplicates produce no DLQ row. The
`dlq` list returned by replay uses this same row shape.

Velocity counts a trailing half open window. The lower bound instant
is excluded. The asof instant is included. Future rows never count.
Duplicates and corrupt rows never count. Default window is 86400
seconds. Device and account variants share the same semantics.

The label join is an AS OF join. A dispute labels a snapshot only
when dispute_recorded_at is at or before feature_asof_ts. The
earliest qualifying dispute supplies dispute_reason. Inputs stay
unmutated. Output sorts by snapshot_id. leakage_count reports joined
rows labeled 1 without a qualifying dispute.

Replay filters valid rows to ts at or before the watermark and
returns rows, dlq, digest, and watermark_ts. The digest is SHA 256
over a canonical projection. Input order and duplicate rows must not
change the digest. Any field change in a kept row must change it.
advance_watermark never moves backwards.

## Coupled invariants

Shard merge is commutative for identical duplicates: merging partition
shards in any order, including shards produced concurrently, yields the
same valid rows, the same DLQ error codes, and the same digest. Row
conservation holds on every ingest: valid rows plus DLQ rows plus
dropped exact key duplicates equals the input count. A corrupt row
never claims a dedup key, so a later valid row with that key is kept,
and a corrupt duplicate never evicts an earlier valid row.

Late arrivals interact with the watermark as one state machine. A row
past the watermark is absent from replay. Advancing the watermark to
include it makes replay equal a full backfill filtered to the new
watermark. Attempting to move the watermark backwards is a rollback
request and must leave the watermark, the row set, and the digest
unchanged. Velocity and label joins read the same deduped stream: a
late duplicate changes neither the window count nor the AS OF label,
and a dispute recorded after feature_asof_ts labels nothing even when
its event arrived late inside the velocity window.

## Scale fixture

environment/seed_cnp_events.py generates 12000 base events, 900 late
arrivals, 350 disputes, and 45 corrupt rows from seed 417378. Corrupt
rows split evenly across bad currency, negative amount, and bad
device hash. A correct ingest of the combined fixture yields 12900
valid rows and 45 DLQ rows, stable across a doubled rerun.

## Out of scope

No live payment network. No real customer data. No cloud service.
The database schema in environment/db/schema.sql mirrors the same
keys and checks for the containerized variant.


## Live infrastructure contract

The pipeline runs against real infrastructure. The database
module uses pg8000.dbapi when PGHOST is set, and the cache
module uses redis.Redis when REDIS_HOST is set. The HTTP
module serves real TCP traffic through ThreadingHTTPServer.
GET /health runs SELECT 1 against Postgres and PING against
Redis. POST /events runs the pipeline entry and returns its
summary. No stage uses a hand built protocol byte stream
and no stage pretends a local mapping is a database.

Compose defines five services on one internal bridge network.
db is postgres:16.4-alpine with a pg_isready health check.
cache is redis:7.2-alpine with a redis-cli ping health check.
api is the real HTTP service on port 8080 with a /health
health check. solve mounts only the starting source and runs
the agent path. verify depends on db, cache, and api being
healthy, sets PGHOST=db, REDIS_HOST=cache,
API_BASE_URL=http://api:8080, and REQUIRE_LIVE_INFRA=1, and
runs the full suite including live integration tests.

The Dockerfile installs pg8000==1.31.2 and redis==5.2.1 from
requirements.lock. The image packs requirements.lock, the
starting business source, db/init, fixtures, and
instruction.md only. Tests, solution, checkpoints, audit,
and verification material stay outside the image.
