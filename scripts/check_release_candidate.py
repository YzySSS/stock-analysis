"""Read-only release identity preflight. No fetch, deploy, registration or migration.

Use python -m scripts.check_release_candidate --expected-sha FULL_SHA.
The optional --check-campaign reads only the planned 09:25 campaign records.
"""
from __future__ import annotations

import argparse
from datetime import date, datetime, time
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from zoneinfo import ZoneInfo


ROOT = Path(__file__).resolve().parents[1]
SHANGHAI = ZoneInfo("Asia/Shanghai")
CLOCK_CONTRACT = "opening_window_v2"


def _git(*args):
    return subprocess.run(["git", "--no-optional-locks", *args], cwd=ROOT, check=True,
                          capture_output=True, encoding="utf-8", errors="replace").stdout


def _dirty():
    for entry in _git("status", "--porcelain=v1", "-z", "--untracked-files=all").split("\0"):
        if not entry:
            continue
        if not entry.startswith("?? "):
            return "tracked_changes"
        path = Path(entry[3:])
        if path.name == "AGENTS.md":
            continue
        if (path.parts[0] in {"app", "scripts", "config", "deploy"}
                or path.suffix.lower() not in {".md", ".txt", ".rst"}
                or os.access(ROOT / path, os.X_OK)):
            return "untracked_release_files"
    return None


def _verify_tags(day):
    from app.shared.strategy_loader import StrategyLoader
    from app.stock_selection.automatic_observation import AutomaticObservationCampaignService
    from scripts.run_automatic_strategy_observation import verify_deployed_strategy_tags

    return verify_deployed_strategy_tags(AutomaticObservationCampaignService(loader=StrategyLoader()), today=day)


def _check_registration(cursor, campaign, day, now, identity):
    cursor.execute("SELECT metadata_json FROM strategy_observation_campaign WHERE campaign_id=%s",
                   (campaign["campaign_id"],))
    row = cursor.fetchone()
    if row is None:
        candidate = bool(campaign["epoch"] and campaign["start_on"] == day.isoformat()
                         and day.weekday() < 5 and now < datetime.combine(day, time(9, 25), SHANGHAI))
        campaign.update(registration="registration_required", first_registration_candidate=candidate)
        return
    metadata = row.get("metadata_json")
    if isinstance(metadata, (str, bytes, bytearray)):
        metadata = json.loads(metadata)
    if not isinstance(metadata, dict):
        raise ValueError("invalid campaign")
    mismatch = [key for key, value in (("implementation_identity", identity), ("clock_contract", CLOCK_CONTRACT))
                if metadata.get(key) != value]
    campaign.update(registration="conflict" if mismatch else "matched", mismatched_fields=mismatch)


def check(expected_sha, *, observation_date=None, check_campaign=False):
    report = {"status": "blocked", "campaign_check_requested": check_campaign,
              "scope": "release identity only; not deployment or migration readiness"}

    def block(reason):
        return {**report, "reason": reason}

    if not re.fullmatch(r"[0-9a-fA-F]{40}", expected_sha):
        return block("full_sha_required")
    stage = "git"
    try:
        head = _git("rev-parse", "--verify", "HEAD").strip()
        report.update(head=head, expected_sha=expected_sha.lower())
        if head != expected_sha.lower():
            return block("head_mismatch")
        issue = _dirty()
        if issue:
            return block(issue)
        stage = "observation_date"
        now = datetime.now(SHANGHAI)
        day = date.fromisoformat(observation_date) if observation_date is not None else now.date()
        if observation_date is not None and observation_date != day.isoformat():
            return block("invalid_observation_date")
        report["observation_date"] = day.isoformat()
        stage = "strategy_tags"
        if str(ROOT) not in sys.path:
            sys.path.insert(0, str(ROOT))
        deployment = _verify_tags(day)
        if deployment["head"] != head:
            return block("head_changed")
        if not deployment["policies"] or not deployment["tags"]:
            return block("no_observation_policy")
        report["tags"] = deployment["tags"]
        campaigns = report["campaigns"] = [
            {"campaign_id": policy.campaign_id, "epoch": policy.campaign_epoch,
             "start_on": policy.start_on.isoformat(), "registration": "not_checked"}
            for policy in deployment["policies"]
        ]
        stage = "implementation_identity"
        from app.shared.research_identity import implementation_identity

        identity = report["implementation_identity"] = implementation_identity()
        report["clock_contract"] = CLOCK_CONTRACT
        status = "local_verified"
        if check_campaign:
            stage = "campaign_read"
            from app.shared.db import mysql_read_conn

            with mysql_read_conn() as connection, connection.cursor() as cursor:
                for campaign in campaigns:
                    _check_registration(cursor, campaign, day, now, identity)
            states = {campaign["registration"] for campaign in campaigns}
            if "conflict" in states:
                return block("campaign_identity_conflict")
            status = "registration_required" if "registration_required" in states else "matched"
        stage = "git_recheck"
        if _git("rev-parse", "--verify", "HEAD").strip() != head or _dirty():
            return block("checkout_changed")
        return {**report, "status": status}
    except Exception:
        # Avoid exposing deployment paths, database connection errors, or metadata.
        return block(stage + "_failed")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expected-sha", required=True)
    parser.add_argument("--observation-date", help="YYYY-MM-DD in Asia/Shanghai; defaults to today")
    parser.add_argument("--check-campaign", action="store_true", help="read MySQL campaign identity")
    report = check(**vars(parser.parse_args(argv)))
    print(json.dumps(report, ensure_ascii=False))
    return {"local_verified": 0, "matched": 0, "registration_required": 3}.get(report["status"], 2)


if __name__ == "__main__":
    raise SystemExit(main())
