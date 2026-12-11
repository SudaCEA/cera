"""CLI entry point for `python -m cera <profile_path>`."""

from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path

from .engine import Engine


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m cera",
        description="Start a Cera engine instance with the specified profile directory.",
    )
    parser.add_argument(
        "profile",
        type=Path,
        help="Path to the profile directory (must contain cera.yaml and module/).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    engine = Engine(args.profile)
    try:
        asyncio.run(engine.run())
    except KeyboardInterrupt:
        print("Interrupted; shut down cleanly.", file=sys.stderr)
        return 130
    except Exception as exc:
        if not getattr(engine, "_profile_loaded", False):
            print(f"error: invalid profile {str(args.profile)!r}: {exc}", file=sys.stderr)
            return 2
        print(f"error: engine runtime failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
