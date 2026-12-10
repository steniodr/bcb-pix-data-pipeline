"""Command line entry point: `bcb-ingest sgs --target local --root ./landing`."""

from __future__ import annotations

import argparse
import logging
import sys

from bcb_ingest.config import SGS_SERIES
from bcb_ingest.landing import LocalWriter, VolumeWriter
from bcb_ingest.pipeline import run_sgs
from bcb_ingest.sgs import build_session


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="bcb-ingest")
    sub = parser.add_subparsers(dest="source", required=True)
    sgs = sub.add_parser("sgs", help="ingest SGS time series")
    sgs.add_argument("--series", type=int, nargs="*", choices=sorted(SGS_SERIES))
    sgs.add_argument("--target", choices=("local", "volume"), default="local")
    sgs.add_argument(
        "--root",
        default="./landing",
        help="local folder, or /Volumes/<catalog>/<schema>/<volume> when --target volume",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = build_parser().parse_args(argv)
    writer = VolumeWriter(args.root) if args.target == "volume" else LocalWriter(args.root)
    results = run_sgs(writer, build_session(), codes=args.series)
    total = sum(r.records for r in results)
    logging.getLogger("bcb_ingest").info("done: %d series, %d records", len(results), total)
    return 0


if __name__ == "__main__":
    sys.exit(main())
