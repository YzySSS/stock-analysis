"""Register, sample or audit a diagnostic-only cohort. No selectable historic clock."""
from __future__ import annotations

import argparse
import json
import sys
import uuid
from datetime import date

from app.research.forward_cohort import audit, load_protocol, observe_slot, register
from app.research.visibility import enabled
from app.shared.task_log import TaskRunLogger

TASK = "intraday_research_observation"


def _sample(slot, apply):
    if not apply or not enabled():
        return observe_slot(slot, apply=apply)
    run_id = "intraday_" + uuid.uuid4().hex
    log = TaskRunLogger()
    log.start(TASK, run_id, metadata={"slot": slot})
    try:
        result = observe_slot(slot, apply=True)
    except Exception as exc:
        log.finish(TASK, run_id, "failed", message=type(exc).__name__)
        raise
    states = set(result.get("counts", {}))
    if result["state"] == "not_due" or states and states <= {"holiday", "weekend", "before_start"}:
        state = "skipped"
    else:
        state = "success" if result["state"] == "observed" else "partial_success"
    log.finish(TASK, run_id, state, message="研究采样，不代表效果验收", metadata=result)
    return result


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--register", type=date.fromisoformat, metavar="YYYY-MM-DD",
                      help="first Shanghai day, strictly after registration day")
    mode.add_argument("--slot", choices=load_protocol()["fixed_slots"],
                      help="today only; missed slots become gaps")
    mode.add_argument("--audit", type=date.fromisoformat, metavar="YYYY-MM-DD",
                      help="read-only independent census of all expected slots")
    parser.add_argument("--apply", action="store_true", help="persist registration or sampling")
    args = parser.parse_args(argv)
    if args.audit and args.apply:
        parser.error("--audit is read-only")
    try:
        if args.audit:
            result = audit(args.audit)
        elif args.register:
            result = register(args.register, apply=args.apply)
        else:
            result = _sample(args.slot, args.apply)
    except Exception as exc:
        print(json.dumps({"state": "blocked", "error": type(exc).__name__}), file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=False, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
