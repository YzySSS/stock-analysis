from copy import deepcopy
from datetime import datetime
import unittest
from unittest.mock import Mock, patch
import json

from app.research.artifact import input_hash
from app.research.review_clock import review_view
from app.stock_selection.selector import StockSelector
from app.stock_selection.sentiment_snapshot import (
    SentimentCandidateSnapshotRepository as Repo, SnapshotIntegrityError, PublishedSentimentSnapshot,
)
from tests.test_sentiment_snapshot import RecordingCursor, RecordingFactory, RecordingCache, building_manifest, stored_candidate


class PrecisionTests(unittest.TestCase):
    def test_funding_is_not_a_provider_timestamp_and_carries_its_own_batch(self):
        at = datetime(2026, 7, 21, 9, 30, 3, 610027)
        row = dict(code="sh.600000", name="sample", realtime_batch_id="quote",
                   realtime_mf_batch_id="flow", realtime_mf_received_at=at,
                   realtime_mf_collection_time="2026-07-21 09:30:01")
        for strategy in ("a_share_sentiment", "a_share_sentiment_v05", "a_share_sentiment_v06"):
            repository = Mock()
            repository.load_candidate_rows.return_value = [row]
            repository.load_market_opinion_rows.return_value = [], []
            repository.load_sentiment_v06_event_rows.return_value = []
            repository.load_sentiment_v06_direct_candidate_codes.return_value = []
            repository.load_sentiment_v06_intraday_rows.return_value = []
            selector = StockSelector(strategy_id=strategy, repository=repository)
            bundle = selector.load_candidates_from_mysql(decision_as_of=at)
            item = bundle["candidates"][0]
            for value in (item, selector._build_raw_metrics(item)):
                self.assertEqual(value["decision_as_of"], str(at))
                self.assertEqual(value["realtime_mf_batch_id"], "flow")
                self.assertEqual(value["realtime_mf_received_at"], str(at))
                self.assertEqual(value["realtime_mf_collection_time"], row["realtime_mf_collection_time"])
                self.assertIsNone(value["realtime_mf_quote_time"])

    def test_publication_pin_and_read_use_exact_clocks(self):
        manifest = building_manifest()
        decision = datetime(2026, 7, 21, 9, 30, 0, 610027)
        published = datetime(2026, 7, 21, 9, 30, 1, 123456)
        metadata = json.loads(manifest["metadata_json"])
        recorded = datetime(2026, 7, 21, 9, 30, 1)
        metadata["clock_v1"] = dict(decision_as_of=str(decision), generated_at=str(decision))
        manifest.update(decision_as_of=recorded, generated_at=recorded, metadata_json=metadata)
        cursor = RecordingCursor(fetchone_results=[manifest, {}], fetchall_results=[[stored_candidate()]])
        repo = Repo(RecordingFactory(cursor), RecordingCache(), publication_owner=("run", "worker"))
        with patch("app.stock_selection.sentiment_snapshot._local_now_naive", return_value=published):
            staged = repo.publish_snapshot(manifest["snapshot_id"])
        self.assertEqual(staged.published_at, published)
        pin = next(args for sql, args in cursor.execute_calls if "UPDATE selection_run" in sql)
        self.assertEqual(json.loads(pin[1])["decision_as_of"], str(decision))
        self.assertEqual(json.loads(pin[1])["published_at"], str(published))
        update = next(args for sql, args in cursor.execute_calls if "SET status='ready'" in sql)
        self.assertEqual(update[2], str(published))
        metadata["clock_v1"]["published_at"] = str(published)
        manifest.update(status="ready", published_at=recorded)
        decoded = repo._decode_manifest(manifest)
        self.assertEqual(decoded["decision_as_of"], decision)
        self.assertEqual(decoded["published_at"], published)
        metadata["input_audit"] = {"decision_as_of": "2026-07-21 09:30:00.610028"}
        with self.assertRaises(SnapshotIntegrityError):
            repo._decode_manifest(manifest)

    def test_context_cannot_override_microseconds(self):
        at = "2026-07-21 09:30:00.610027"
        signal = {"decision_as_of": at, "explain": {"raw_metrics": {
            "financial_data_context": {"decision_as_of": at[:-1] + "8"}}}}
        with self.assertRaises(ValueError):
            review_view({}, {"data_freshness": {"decision_as_of": at}}, signal)

    def test_normalized_news_does_not_checkout_another_connection(self):
        from tests.test_selection_repository import FakeCursor, connection_factory
        from app.stock_selection.repository import SelectionRepository

        cursor = FakeCursor(fetchall_values=[[{"id": 17, "payload_version": 2}], [], [], [], []])
        repository = SelectionRepository(connection_factory(cursor))
        with patch("app.data_ingestion.market_opinion_repository.mysql_conn", side_effect=AssertionError):
            repository.load_market_opinion_rows(
                requested_as_of="2026-07-21 09:30:03", latest_candidate_trade_date="2026-07-20",
                allowed_sector_types=[], excluded_sector_names=[])
        self.assertEqual(len(cursor.executed), 5)
        self.assertIn("sector_opinion_news_ref", cursor.executed[3][0])

    def test_reconstruction_requires_exact_original_copies_and_digest(self):
        at, whole = "2026-07-21 09:35:03.610027", "2026-07-21 09:35:03"
        recorded, pub = datetime(2026, 7, 21, 9, 35, 4), datetime(2026, 7, 21, 9, 35, 9)
        day = "2026-07-20"
        strategy = {"strategy_id": "a_share_sentiment", "strategy_version": "0.4.4"}
        audit = dict(strategy, decision_as_of=at, passed=True, reference_trade_date=day)
        meta = dict(input_audit=audit, input_read_view_batch_id="batch",
                    materializer_version="sentiment-snapshot-mat-v1", output_hash="output")
        digest = input_hash(dict(strategy, decision_as_of=at, read_view_batch_id="batch",
                                 strategy_config_hash="config", implementation_hash="impl", output_hash="output"))
        sid = f"sentiment-a_share_sentiment-20260721T093503610027-{digest[:12]}"
        manifest = dict(strategy, snapshot_id=sid, status="ready", quality_status="passed",
                        trade_date=day, decision_as_of=recorded, generated_at=recorded,
                        published_at=pub, metadata_json=meta, strategy_config_hash="config",
                        implementation_hash="impl")
        request = dict(strategy, input_snapshot_id=sid, data_freshness=dict(trade_date=day, decision_as_of=at))
        result = dict(input_snapshot_id=sid, data_freshness=dict(decision_as_of=str(recorded), published_at=str(pub)))
        explain = dict(raw_metrics=dict(decision_as_of=whole, financial_data_context=dict(decision_as_of=at),
                                        fundamental_context=dict(decision_as_of=at)))
        signal = dict(code="sh.600001", is_selected=True, snapshot_id=sid, decision_as_of=whole,
                      validation_status="unvalidated", explain_json=explain, explain=deepcopy(explain),
                      factor_json={}, factors={}, trade_plan_json={}, trade_plan={}, row_hash="hash",
                      ai_status="not_requested", gate_results={}, score_breakdown={}, signal_grade="watch",
                      evidence_ids=[])
        plan = {"research_shadow": {"decision_time": whole, "data_cutoff": whole}}
        signal.update(trade_plan=plan, trade_plan_json=deepcopy(plan))
        row = deepcopy(signal)
        snapshot = PublishedSentimentSnapshot(manifest, (row,))
        original = input_hash(signal)
        with patch.object(Repo, "latest_complete_snapshot", return_value=snapshot):
            restored, view = review_view(request, result, signal)
            self.assertEqual(restored, at)
            self.assertEqual(view["clock_proof"]["original_input_hash"], original)
            self.assertEqual(input_hash(signal), original)
            self.assertEqual(view["explain"]["raw_metrics"]["decision_as_of"], at)
            for key in ("trade_plan", "trade_plan_json"):
                self.assertEqual(view[key]["research_shadow"], {"decision_time": at, "data_cutoff": at})
            for target, key, changed in (
                (plan["research_shadow"], "data_cutoff", "2026-07-21 09:35:04"),
                (signal, "decision_time", at),
                (meta, "clock_v1", {}),
                (result["data_freshness"], "decision_time", whole),
                (audit, "decision_as_of", at[:-1] + "8"),
                (meta, "output_hash", "different"),
                (request["data_freshness"], "decision_as_of", None),
                (signal, "decision_as_of", whole + ".000001"),
                (result["data_freshness"], "decision_as_of", whole),
                (manifest, "published_at", recorded),
            ):
                with patch.dict(target, {key: changed}), self.assertRaises(ValueError):
                    review_view(request, result, signal)

    def test_consensus_cannot_override_embedded_snapshot_time(self):
        sid = "sentiment-a_share_sentiment-20261214T093503610027-0123456789ab"
        fresh = dict(decision_as_of="2026-12-14 09:35:03.610028")
        req = dict(input_snapshot_id=sid, strategy_id="a_share_sentiment", data_freshness=fresh)
        with self.assertRaises(ValueError):
            review_view(req, req, dict(snapshot_id=sid, **fresh))
        fresh.update(decision_as_of="2026-12-14 09:35:03.610027")
        with self.assertRaises(ValueError):
            review_view(req, req, dict(snapshot_id=sid, trade_plan=dict(
                research_shadow=dict(decision_time="2026-12-14 09:35:03")), **fresh))
        self.assertEqual(review_view(req, req, dict(snapshot_id=sid, **fresh))[0], fresh["decision_as_of"])

    def test_v06_primary_lane_assessment_and_expiry_preserve_decision(self):
        from tests.test_a_share_sentiment_v06 import direct_candidate
        from app.stock_selection.sentiment_snapshot import _verify_signal_clocks
        item = direct_candidate()
        item["decision_as_of"] += ".610027"
        result, = StockSelector("a_share_sentiment_v06").run({"candidates": [item]})
        for copy in (result, result["research_entry_assessment"], result["lane_scores"][result["primary_lane"]]):
            self.assertEqual(copy["decision_as_of"], item["decision_as_of"])
            self.assertEqual(copy["valid_until"], "2026-09-11 11:05:00.610027")
        at = datetime.fromisoformat(item["decision_as_of"])
        _verify_signal_clocks(result, at)
        result["research_entry_assessment"]["decision_as_of"] = "2026-09-11 11:00:00.610028"
        with self.assertRaises(SnapshotIntegrityError):
            _verify_signal_clocks(result, at)

    def test_missing_daily_funding_clears_new_fields(self):
        from app.data_quality.daily_selection_inputs import DailySelectionRepository
        from tests.test_selection_repository import FakeCursor, connection_factory
        base = Mock()
        base._read_connect = connection_factory(FakeCursor(fetchall_values=[[]]))
        base.load_candidate_rows.return_value = [dict(code="sh.600000", realtime_mf_net=1,
            realtime_mf_batch_id="old", realtime_mf_collection_time="2026-07-21 09:30:00")]
        row, = DailySelectionRepository(base).load_candidate_rows(decision_as_of=datetime(2026, 7, 21, 9, 35))
        for name in ("net", "batch_id", "collection_time", "quote_time", "received_at"):
            self.assertIsNone(row["realtime_mf_" + name])

    def test_dated_revision_has_disjoint_protocols_without_moving_old_observations(self):
        from datetime import date
        from app.shared.strategy_loader import StrategyLoader
        from app.stock_selection.automatic_observation import discover_automatic_observation_policies
        seen = set()
        for day, epoch in ((11, "20261113"), (14, "20261214"), (15, "20261215"),
                           (21, "20261221"), (28, "20261228")):
            policy, = discover_automatic_observation_policies(StrategyLoader(), today=date(2026, 12, day))
            self.assertEqual(policy.campaign_epoch, "opening_window_v2_" + epoch)
            self.assertEqual(policy.execution_time, "09:25:00")
            self.assertEqual(policy.minimum_realtime_coverage, .90)
            keys = {policy.campaign_id}
            for role in ("candidate", "baseline"):
                strategy = getattr(policy, role + "_strategy_id")
                keys.add(policy.protocol_id(role, strategy, getattr(policy, role + "_strategy_version")))
                keys.add(policy.observation_id(role, strategy, date(2026, 12, 15)))
            self.assertEqual(len(keys), 5)
            self.assertFalse(keys & seen)
            seen.update(keys)

    def test_source_time_requires_both_json_witnesses_and_matching_compatibility_column(self):
        from app.backtest.sentiment_replay import _source_clocks
        at = datetime(2026, 7, 21, 9, 35, 3, 610027)
        whole = datetime(2026, 7, 21, 9, 35, 4)
        identity = dict(batch_id="b", dataset_name="quotes", payload_hash="h")
        audit = dict(identity, manifest_id=1, source_time=str(at), received_at=str(at), required=True)
        meta = dict(lineage_source_time=str(at), lineage_received_at=str(at))
        source = dict(identity, id=1, metadata_json=meta, source_event_time_max=whole, received_at=whole)
        manifest = dict(decision_as_of=at, metadata_json=dict(input_audit=dict(datasets=[audit])))
        view, = _source_clocks(manifest, [source])
        self.assertEqual(view["received_at"], at)
        self.assertEqual(source["received_at"], whole)
        with patch.dict(meta, lineage_received_at=str(at.replace(microsecond=610026))), self.assertRaises(ValueError):
            _source_clocks(manifest, [source])
        with patch.dict(source, received_at=at.replace(microsecond=0)), self.assertRaises(SnapshotIntegrityError):
            _source_clocks(manifest, [source])
