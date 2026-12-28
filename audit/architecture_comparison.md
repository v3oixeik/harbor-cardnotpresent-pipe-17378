# Reference and alternative architecture comparison

Both patches satisfy the same behavior suite. No test pins a literal
digest, a module layout, or a data structure, so the two designs are
free to differ and the suite proves the contract rather than one
implementation of it.

Ingest differs in accumulation. The reference validates with explicit
branch checks and a compiled hash pattern, tracks seen keys in a set,
and appends first occurrences to a list. The alternative validates
with a table of boolean checks, tests hash membership against a
character set, and accumulates into a keyed dict with setdefault.

Velocity differs in counting. The reference scans deduped rows once
and increments a counter when the timestamp falls inside the half
open window. The alternative buckets timestamps per device or account,
sorts each bucket, and counts with two bisect calls.

Label join differs in indexing. The reference groups disputes per
event, sorts each group, and filters qualifying rows per snapshot.
The alternative builds a sorted time index per event and locates the
qualifying prefix with bisect_right. Leakage counting also differs:
the reference rechecks every labeled row against all disputes, the
alternative compares against the earliest dispute time per event.

Digest differs in canonical form. The reference projects fields into
dicts, sorts by key, and hashes newline joined compact JSON lines.
The alternative builds sorted field tuples and hashes their repr
incrementally. Watermark advance is a branch in one and a max call
in the other. Because digests differ across designs while every
behavioral invariant matches, digest equality is only ever asserted
within one implementation across order, duplication, shard merge,
and replay variations.
