"""Offline projection of new sealed inputs, never a writer or an eligibility override."""
from __future__ import annotations

import re
from collections import Counter, defaultdict
from datetime import timedelta

from app.backtest.sentiment_replay import digest
from app.data_ingestion.news_history import SCHEMA, clock as provider_clock, normalize_news
from app.data_ingestion.providers.adapters.local import SPOT
from app.research.validation import clock, evaluate_event_gate, number
from app.stock_selection.input_quality import moneyflow_grade
from app.stock_selection.sentiment_v06_intraday import summarize_intraday_path


def _reference(row, code):
    return (code, row.get("raw_id"), row.get("source_id"), row.get("title"), clock(row.get("published_at")))


def _vendor_matches(row, payload, vendor):
    # NewsNow may synthesize item_id from a title or truncate IDs/URLs.
    original = vendor.get("id") or vendor.get("key")
    url = vendor.get("url") or None
    if ((not original and not url) or not str(original or url).strip()
            or str(original or url) != payload.get("item_id")
            or url != payload.get("url") or str(vendor.get("title") or "").strip() != row.get("title")
            or row.get("code") is not None):
        return False
    try:
        verified = normalize_news(payload, provider=row["provider"], mode="live_observation",
                                  observed_at=row["observed_at"])
    except (TypeError, ValueError):
        return False
    return row == verified


def _published_at_matches(payload, vendor, source):
    # The adapter's substitute crawl time is never publication proof.
    claimed = vendor.get("pubDate") or vendor.get("date") or vendor.get("createdAt")
    return (source and any((source.hour, source.minute, source.second, source.microsecond))
            and re.fullmatch(r"[0-9]{10}(?:[0-9]{3})?|[0-9]{4}[-/][0-9]{2}[-/][0-9]{2}[ T]"
                             r"[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?(?:Z|[+-][0-9]{2}:[0-9]{2})?",
                             str(claimed))
            and clock(provider_clock(claimed)) == source
            and (not payload.get("published_at") or clock(payload["published_at"]) == source))


def _verified_receipts(pit, tasks, decision):
    """Bind complete independent task metadata, not a caller-selected subset of versions."""
    pinned = pit.get("news_runs") or {}
    if pinned.get("status") != "complete" or pinned.get("scope") != "same_day_visible_summaries":
        raise ValueError("missing complete PIT news receipt set")
    refs, seen = {}, {}
    for task in tasks:
        run_id = task.get("run_id")
        as_of = clock(task.get("as_of"))
        manifest = task.get("news_history_archive") or {}
        rows = manifest.get("receipts") or []
        if (not run_id or run_id in seen or not as_of or as_of.date() != decision.date()
                or as_of > decision or task.get("summary_published") is not True
                or task.get("status") not in {"success", "partial_success"}
                or "_task_log_metadata" in task or manifest.get("status") != "sealed"
                or manifest.get("warnings") != 0 or not rows or len(rows) != manifest.get("batches")
                or sum(row["rows"] for row in rows) != manifest.get("rows")):
            raise ValueError("incomplete or ambiguous collector receipt")
        seen[run_id] = digest(task)
        for row in rows:
            key = row.get("sha256")
            if (not re.fullmatch("[0-9a-f]{64}", str(key)) or key in refs
                    or not clock(row.get("sealed_at")) or clock(row["sealed_at"]) > decision
                    or not str(row.get("provider")).startswith("newsnow.")
                    or row["provider"].removeprefix("newsnow.") not in (task.get("sources") or [])):
                raise ValueError("invalid independent news archive reference")
            refs[key] = row
    if seen != pinned.get("receipts"):
        raise ValueError("collector receipt set differs from frozen run identities")
    return refs


def _news_index(archive, keys, decision, receipts=None):
    index = defaultdict(dict)
    revisions = defaultdict(set)
    for key in sorted(set(keys)):
        bundle = archive.load("news", key)
        if receipts is not None:
            reference = receipts[key]
            if (bundle.get("schema") != SCHEMA or bundle.get("mode") != "live_observation"
                    or reference["rows"] != len(bundle["rows"])
                    or any(bundle.get(k) != reference[k] for k in ("provider", "sealed_at"))):
                raise ValueError("collector receipt does not match live news archive")
        sealed = clock(bundle.get("sealed_at"))
        if (bundle.get("schema") != SCHEMA or bundle.get("mode") != "live_observation"
                or not sealed or sealed > decision):
            continue
        for row in bundle["rows"]:
            source = clock(row.get("provider_published_at"))
            observed = clock(row.get("observed_at"))
            payload = row.get("raw_payload") or {}
            vendor = payload.get("raw")
            provider = payload.get("source_id")
            if (not isinstance(vendor, dict) or not provider or row.get("provider") != "newsnow." + provider
                    or row["provider"] != bundle["provider"]
                    or not observed or observed > sealed or not _vendor_matches(row, payload, vendor)):
                continue
            # A date-only timestamp is normalized to 23:59:59. A correction
            # already observed that day can veto an earlier version, never
            # establish its own intraday publication clock.
            precision = row.get("publication_precision")
            if source and (source.date() > observed.date() if precision == "date" else source > observed):
                continue
            # A correction may change the title, publication time or URL. Do
            # not hide it by filtering on the snapshot's original fields first.
            # Adapter rank and crawl_time may differ on every observation;
            # compare article content and original vendor payload, not those.
            version = (digest(vendor), row["body"], source)
            revisions[provider, "item", payload["item_id"]].add(version)
            revisions[provider, "article", row["article_id"]].add(version)
            if precision != "timestamp" or not _published_at_matches(payload, vendor, source):
                continue
            identity = (provider, row["title"], source.replace(microsecond=0),
                        payload["item_id"], payload.get("url"))
            proof = (sealed, observed, key, row["version_sha256"])
            versions = index[identity]
            versions[version] = min(proof, versions.get(version, proof))
    ambiguous = defaultdict(set)
    for (provider, _, _), versions in revisions.items():
        if len(versions) > 1:
            ambiguous[provider].update(versions)
    return {identity: versions for identity, versions in index.items()
            if ambiguous[identity[0]].isdisjoint(versions)}


def _bind(news, item, rank, refs, index, as_of, decision):
    if (not item.get("opinion_sector_name") or not item.get("opinion_sector_type")
            or any(key in news for key in ("source_time", "received_at", "available_at", "first_seen_at"))):
        return news
    key = _reference(news, item["code"])
    bindings = refs.get((*key, item["opinion_sector_type"], item["opinion_sector_name"], as_of, rank), [])
    if len(bindings) != 1:
        return news
    ref = bindings[0]
    updated, created = clock(ref.get("raw_updated_at")), clock(ref.get("ref_created_at"))
    if (any(news.get(k) and news[k] != ref.get("url") for k in ("url", "source_url"))
            or any(news.get(k) and news[k] != ref.get("item_id") for k in ("item_id", "original_news_id"))
            or not updated or not created or updated > created or updated >= as_of.replace(microsecond=0)
            or created >= decision.replace(microsecond=0)):
        return news
    versions = index.get((*key[2:], ref.get("item_id"), ref.get("url")), {})
    if len(versions) != 1:
        return news
    (vendor_hash, _, source), (sealed, observed, sha, version) = next(iter(versions.items()))
    if (vendor_hash != ref.get("vendor_sha256") or sealed > as_of
            or sealed.replace(microsecond=0) > updated):
        return news
    return dict(news, source_time=str(source), received_at=str(observed), available_at=str(sealed),
                received_at_source="live_archive_observed_at", news_archive_sha256=sha,
                news_version_sha256=version)


def _verified_path(rows, item, decision):
    # Never repair a path by dropping conflicting/late points. Require the
    # same summary as the scorer's sealed read view. The frozen
    # R4 price_path still owns session, event, quote and cumulative checks.
    summary = item.get("intraday_path") or {}
    if (not rows or len(rows) != summary.get("sample_count")
            or item.get("realtime_source", SPOT) != SPOT):
        return False
    previous = receipt = None
    for row in rows:
        at, minute = clock(row.get("quote_time")), clock(row.get("quote_minute"))
        received, created = clock(row.get("received_at")), clock(row.get("created_at"))
        fresh = number(row.get("freshness_seconds"))
        if (not at or not minute or not received or not created
                or not decision - timedelta(minutes=45) < at <= received < decision.replace(microsecond=0)
                or created < minute
                or created >= decision.replace(microsecond=0)
                or minute != at.replace(second=0, microsecond=0)
                or (previous and (previous >= minute or receipt >= received))
                or at.date() != decision.date() or row.get("trade_date") != str(decision.date())
                or row.get("source") != SPOT or not row.get("batch_id") or row.get("is_stale") != 0
                or fresh not in ((received - at).total_seconds(), (received - at).total_seconds() + 1)
                or fresh > 180 or (number(row.get("latest_price")) or 0) <= 0):
            return False
        previous, receipt = minute, received
    # A matching aggregate does not prove that the path terminates on
    # the particular quote and batch that this candidate saw.
    last = rows[-1]
    if (last["batch_id"] != item.get("realtime_batch_id")
            or clock(last["quote_time"]) != clock(item.get("realtime_quote_time"))
            or clock(last["received_at"]) != clock(item.get("realtime_received_at"))
            or number(last["latest_price"]) != number(item.get("realtime_price"))):
        return False
    return summary == summarize_intraday_path(
        rows, decision_as_of=decision, event_available_at=summary.get("event_available_at"),
    )


def _industry_snapshots(envelope, pit, decision):
    """Reproject only complete audited stock_basic industries, never theme proxies."""
    scope = pit.get("industry_scope")
    if not scope:
        return {}
    rows = envelope["rows"]
    codes = [item["code"] for item in rows]
    prefixes = tuple(scope.get("eligible_code_prefixes") or ())
    at = clock(scope.get("available_at"))
    if (not at or at > decision or scope.get("source") != "stock_basic"
            or not scope.get("manifest_id") or scope["manifest_id"] not in envelope["source_manifest_ids"]
            or len(rows) != scope.get("expected_count") or len(set(codes)) != len(rows)
            or digest(sorted(codes)) != scope.get("universe_hash")
            or (prefixes and not all(code.startswith(prefixes) for code in codes))):
        return {}
    names = {row.get("opinion_sector_name") for row in rows if row.get("opinion_sector_type") == "industry"}
    groups = defaultdict(list)
    for row in rows:
        name = row.get("industry")
        if name and name in names:
            groups[name].append(row)
    snapshots = {}
    for name, members in groups.items():
        # Retain the full denominator, including missing and stale quotes.
        # full_theme_breadth() withholds incomplete or cross-batch evidence.
        codes = sorted(member["code"] for member in members)
        snapshots[name] = dict(
            name=name, member_codes=codes, member_count=len(codes), truncated=False,
            universe_hash=digest(codes), available_at=str(at), membership_scope=scope,
            quotes=[{"code": row["code"], **{
                k: row.get("realtime_" + k) for k in
                ("quote_time", "received_at", "batch_id", "pct_chg", "is_stale")
            }} for row in members],
        )
    return snapshots


def _ledger_diagnostics(item, links, decision):
    """Verify independent revision, evidence and stock-link join clocks.

    Do not replace a missing snapshot link by an unrelated ledger event or
    upgrade the frozen R4 eligibility result based on these diagnostics.
    """
    visible = set()
    cutoff = decision.replace(microsecond=0)
    for link in links:
        if (not link.get("relation_id") or not link.get("revision_hash")
                or not link.get("raw_payload_hash") or not link.get("evidence_id")
                or not link.get("raw_id") or not link.get("canonical_event_id")
                or not link.get("event_revision") or link.get("code") != item["code"]):
            continue
        clocks = [clock(link.get(k)) for k in ("relation_recorded_at", "relation_updated_at",
                                              "revision_recorded_at", "evidence_recorded_at")]
        start, end = clock(link.get("valid_from")), clock(link.get("valid_until"))
        if (not all(t and t < cutoff for t in clocks) or clocks[0] > clocks[1]
                or not start or start > decision or (link.get("valid_until") and (not end or end < decision))):
            continue
        visible.add((
            link["relation_id"], link["canonical_event_id"], link["event_revision"], link["revision_hash"],
            link["relation_evidence_id"], start, end, link["evidence_id"], link["raw_payload_hash"],
            link["raw_id"], link.get("source_id"), link.get("original_news_id"),
        ))
    relations = item.get("sentiment_v06_relations") or []
    evidence = [row for event in item.get("sentiment_v06_events") or [] for row in event.get("evidence") or []]
    bound_relations, bound_evidence = set(), set()
    for i, relation in enumerate(relations):
        if relation.get("code") != item["code"]:
            continue
        for j, row in enumerate(evidence):
            event = relation.get("canonical_event_id")
            revision = relation.get("event_revision")
            if event != row.get("canonical_event_id") or revision != row.get("event_revision"):
                continue
            match = (
                relation.get("relation_id"), event, revision, row.get("revision_hash"), relation.get("evidence_id"),
                clock(relation.get("valid_from")), clock(relation.get("valid_until")),
                row.get("evidence_id"), row.get("raw_payload_hash"), row.get("raw_id"),
                row.get("source_id"), row.get("original_news_id"),
            )
            if match in visible:
                if relation.get("evidence_id") == row.get("evidence_id"):
                    bound_relations.add(i)
                bound_evidence.add(j)
    return {
        "relations": len(relations), "bound_relations": len(bound_relations),
        "evidence": len(evidence), "bound_evidence": len(bound_evidence),
        "complete": (len(relations) == len(bound_relations) > 0 and len(evidence) == len(bound_evidence) > 0),
    }


def project_inputs(archive, key, *, news_archive, news_keys=(), news_receipts=None, expected_pit_sha256=None):
    """Require the independently recorded task receipt, not a checksum copied
    from the envelope. No DB, no rescan, no implicit historical upgrades.
    """
    envelope = archive.load("inputs", key)
    pit = envelope.get("pit_v1")
    decision = clock(envelope.get("decision_as_of"))
    if not isinstance(pit, dict) or not decision:
        raise ValueError("missing frozen PIT attachment or decision")
    if digest({"inputs": key, "pit_v1": pit}) != expected_pit_sha256:
        raise ValueError("unverified PIT attachment")
    refs, minutes = defaultdict(list), defaultdict(list)
    for row in pit.get("news_refs", ()):
        if row.get("snapshot_id") and row.get("raw_id"):
            refs[(*_reference(row, row["stock_code"]), row.get("sector_type"), row.get("sector_name"),
                  clock(row.get("as_of_datetime")), row.get("rank_no"))].append(row)
    for row in pit.get("minute_rows", ()):
        minutes[row["code"]].append(row)
    receipts = None
    if "news_runs" in pit or news_receipts is not None:
        if news_keys or news_receipts is None:
            raise ValueError("independent collector metadata required for pinned news runs")
        receipts = _verified_receipts(pit, news_receipts, decision)
        news_keys = receipts.keys()
    index = _news_index(news_archive, news_keys, decision, receipts)
    industries = _industry_snapshots(envelope, pit, decision)
    ledger = defaultdict(list)
    for link in pit.get("ledger_refs", ()):
        ledger[link["code"]].append(link)
    result, seen = [], set()
    for item in envelope["rows"]:
        if clock(item.get("decision_as_of")) != decision or "minute_rows" in item:
            raise ValueError("mismatched decision or ambiguous minute evidence")
        code = item.get("code")
        if not code or code in seen:
            raise ValueError("missing or duplicate candidate code")
        seen.add(code)
        projected = dict(item)
        if "news_runs" in pit:
            projected["ledger_diagnostics"] = _ledger_diagnostics(item, ledger[code], decision)
        if "industry_scope" in pit:
            if "theme_snapshot" in item:
                raise ValueError("ambiguous pre-filled theme membership")
            if item.get("opinion_sector_type") == "industry":
                group = industries.get(item.get("opinion_sector_name"))
                if group and code in group["member_codes"]:
                    projected["theme_snapshot"] = group
        if code in minutes and _verified_path(minutes[code], item, decision):
            projected["minute_rows"] = minutes[code]
        as_of = clock(item.get("opinion_as_of_datetime"))
        # Never let unverified pre-filled clocks bypass the reference check.
        if any(set(news).intersection(("received_at", "source_time", "available_at", "first_seen_at"))
               for news in item.get("opinion_stock_news") or []):
            raise ValueError("ambiguous pre-filled news clocks")
        if item.get("opinion_stock_news") and as_of and as_of <= decision:
            projected["opinion_stock_news"] = [
                _bind(news, item, rank, refs, index, as_of, decision)
                for rank, news in enumerate(item["opinion_stock_news"], 1)
            ]
        result.append(projected)
    return result


def projection_diagnostics(rows):
    """Counts for one frozen decision, not a new trading rule or a replay of fills."""
    from app.strategies.active.sentiment_shadow import full_theme_breadth, input_blocks

    counters = Counter()
    grades = Counter()
    blocks = Counter()
    seen = set()
    decision = None
    for item in rows:
        stamp = clock(item.get("decision_as_of"))
        code = item.get("code")
        if not stamp or (decision and stamp != decision) or not code or code in seen:
            raise ValueError("diagnostics require unique rows from a single decision")
        decision = stamp
        seen.add(code)
        grades[moneyflow_grade(item, decision)] += 1
        reasons = input_blocks(item, decision)
        blocks.update(set(reasons))
        gate = evaluate_event_gate(item, decision_as_of=decision)
        event = gate["passed"] is True
        if not event:
            blocks["adverse_veto" if gate["adverse_event_ids"] else "event_" + gate["status"]] += 1
        counters["event_pass"] += event
        counters["inputs_pass"] += not reasons
        counters["common_pass"] += event and not reasons
        path = item.get("intraday_path") or {}
        mapped = bool(item.get("candidate_lanes"))
        truncated = path.get("data_status") == "not_loaded_candidate_cap"
        counters["mapped"] += mapped
        counters["planned_minute_load"] += mapped and not truncated
        counters["truncated"] += truncated
        counters["complete_minutes"] += "incomplete_minute_path" not in reasons
        counters["event_pass_truncated"] += event and truncated
        counters["event_pass_complete_minutes"] += event and "incomplete_minute_path" not in reasons
        links = item.get("ledger_diagnostics") or {}
        counters["ledger_complete"] += links.get("complete") is True
        counters["ledger_relations"] += links.get("relations", 0)
        counters["ledger_relations_bound"] += links.get("bound_relations", 0)
        counters["ledger_evidence"] += links.get("evidence", 0)
        counters["ledger_evidence_bound"] += links.get("bound_evidence", 0)
        articles = item.get("opinion_stock_news") or []
        counters["stock_news_references"] += len(articles)
        counters["stock_news_bound"] += sum(
            bool(news.get("news_archive_sha256") and news.get("news_version_sha256")) for news in articles
        )
        counters["complete_breadth"] += full_theme_breadth(item, decision) is not None
    return {
        "decision_as_of": decision.isoformat() if decision else None,
        "rows": len(seen), **dict(counters), "moneyflow_rows": {g: grades[g] for g in "ABCD"},
        "overlapping_rejections": dict(sorted(blocks.items())),
    }
