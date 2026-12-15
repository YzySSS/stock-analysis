"""Offline projection of new sealed inputs, never a writer or an eligibility override."""
from __future__ import annotations

import re
from collections import defaultdict
from datetime import timedelta

from app.backtest.sentiment_replay import digest
from app.data_ingestion.news_history import SCHEMA, clock as provider_clock, normalize_news
from app.data_ingestion.providers.adapters.local import SPOT
from app.research.validation import clock, number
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


def _news_index(archive, keys, decision):
    index = defaultdict(dict)
    revisions = defaultdict(set)
    for key in sorted(set(keys)):
        bundle = archive.load("news", key)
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
    if not rows or len(rows) != summary.get("sample_count"):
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


def project_inputs(archive, key, *, news_archive, news_keys, expected_pit_sha256=None):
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
    index = _news_index(news_archive, news_keys, decision)
    result, seen = [], set()
    for item in envelope["rows"]:
        if clock(item.get("decision_as_of")) != decision or "minute_rows" in item:
            raise ValueError("mismatched decision or ambiguous minute evidence")
        code = item.get("code")
        if not code or code in seen:
            raise ValueError("missing or duplicate candidate code")
        seen.add(code)
        projected = dict(item)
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
