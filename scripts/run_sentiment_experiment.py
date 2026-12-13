"""Run the R4 offline study: python -m scripts.run_sentiment_experiment --input FILE.

Input is one UTF-8 event-shadow-experiment-v1 JSON document (or - for stdin).
Writes the report to stdout only. See tests/test_research_experiment.py for a
synthetic input. No worker submission, live account, model, feed or database.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from app.backtest.research_experiment import run_experiment


def _unique(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate JSON key")
    return obj


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True, help="UTF-8 JSON file or -")
    args = parser.parse_args(argv)
    try:
        text = sys.stdin.read() if args.input == "-" else Path(args.input).read_text(encoding="utf-8-sig")
        result = run_experiment(json.loads(text, object_pairs_hook=_unique))
    except (ValueError, KeyError, TypeError, OSError, AttributeError, ArithmeticError) as exc:
        parser.error(f"Rejected experiment: {exc}")
    print(json.dumps(result, allow_nan=False, sort_keys=True))


if __name__ == "__main__":
    main()
