"""Command line entry for a local pipeline run.

Running the package as a module prints a JSON summary of one
run over the seed fixture: input, valid, DLQ, replay rows,
watermark, leakage, digest, and the conservation checks.
Options select the watermark and the trailing window, so a
reviewer can reproduce a run without writing code. The entry
point uses only the service layer, which is the same path the
library callers use, so the printed numbers always match a
library run with the same config. With --serve the entry
starts the real HTTP service instead of a one off run.
"""

import argparse
import json
import sys

from .config import PipelineConfig
from .service import run_pipeline


def build_parser():
    parser = argparse.ArgumentParser(
        prog="cnp-pipeline",
        description="Run the card-not-present risk pipeline over the seed fixture.",
    )
    parser.add_argument("--watermark", type=int, default=0,
                        help="watermark timestamp for replay")
    parser.add_argument("--window", type=int, default=86400,
                        help="trailing window in seconds")
    parser.add_argument("--limit", type=int, default=0,
                        help="limit events processed, 0 means all")
    parser.add_argument("--serve", action="store_true",
                        help="start the real HTTP service")
    parser.add_argument("--port", type=int, default=8080,
                        help="HTTP port when serving")
    return parser


def run_from_args(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.serve:
        from .cache_store import cache_health
        from .db_store import health_check_db
        from .http_service import create_server, health_payload, make_handler
        from .service import run_summary

        def health_check():
            return health_payload(health_check_db(), cache_health())

        def process_events(rows):
            return run_summary(rows, [], PipelineConfig())

        handler = make_handler(process_events, health_check)
        server = create_server("0.0.0.0", args.port, handler)
        print("cnp-pipeline listening on 0.0.0.0:%d" % args.port, flush=True)
        server.serve_forever()
        return {"served": True, "port": args.port}
    from ..seed_cnp_events import generate
    data = generate()
    events = data["events"] + data["late"] + data["corrupt"]
    if args.limit and args.limit > 0:
        events = events[:args.limit]
    config = PipelineConfig(
        window_seconds=args.window,
        watermark_ts=args.watermark,
    )
    result = run_pipeline(events, data["disputes"], config)
    summary = {
        "input_count": result["input_count"],
        "valid_count": result["valid_count"],
        "dlq_count": result["dlq_count"],
        "replay_rows": result["replay_rows"],
        "replay_digest": result["replay_digest"],
        "watermark_ts": result["watermark_ts"],
        "leakage": result["leakage"],
        "snapshot_count": result["snapshot_summary"]["count"],
        "snapshot_labeled": result["snapshot_summary"]["labeled"],
        "all_checks_passed": result["all_checks_passed"],
    }
    return summary


def main(argv=None):
    summary = run_from_args(argv)
    print(json.dumps(summary, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
