"""Default: reconcile target union and sealed checksums. --enqueue schedules a durable job."""
from __future__ import annotations

import argparse
import json
from datetime import date, datetime

from app.research.observation_tape import audit_day, enqueue_day
from app.shared.market_clock import SHANGHAI_TZ


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trade-date", type=date.fromisoformat, default=datetime.now(SHANGHAI_TZ).date())
    parser.add_argument("--enqueue", action="store_true", help="queue a daily capture after 15:08 Shanghai")
    args = parser.parse_args(argv)
    result = (enqueue_day if args.enqueue else audit_day)(args.trade_date)
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return 2 if result["status"] in {"incomplete", "unsealed"} else 0


if __name__ == "__main__":
    raise SystemExit(main())
