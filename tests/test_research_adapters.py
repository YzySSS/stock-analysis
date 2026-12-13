"""Synthetic, redacted protocol examples. No calls to any external service."""
from __future__ import annotations

import hashlib
import json
import unittest

from app.research.adapters import import_dsa_artifact, import_tradingagents_jsonl
from app.research.artifact import build_research_artifact
from tests.test_research_artifact import CODE, fixture


def _hash(raw):
    return hashlib.sha256(raw).hexdigest()


class ResearchAdapterTests(unittest.TestCase):
    def setUp(self):
        self.local = build_research_artifact(*fixture())
        self.ref = {"id": "n1", "as_of": "2026-12-14T02:55:00Z"}
        self.article = dict(self.ref, source_type="news", title="合成公告", freshness="fresh")
        self.invalidation = {"id": "term", "category": "evidence", "description": "合同取消"}
        self.sample = {
            "schema_version": "research-artifact-v1", "artifact_id": "fixture",
            "subject": {"stock_code": "600001", "market": "cn"},
            "thesis": {"direction": "bullish", "summary": "待核 [1]", "confidence": .8, "action": "buy"},
            "evidence": [self.article], "invalidation_conditions": [self.invalidation],
            "created_at": "2026-12-14 11:02:00",
        }
        self.terminal = {"type": "turn.completed", "sources": [self.ref], "answer": "风险待核 [1]"}

    def load(self, **overrides):
        raw = json.dumps({**self.sample, **overrides}).encode()
        return import_dsa_artifact(raw, expected_sha256=_hash(raw), local=self.local)

    def turn(self, *events, **overrides):
        raw = "\n".join(json.dumps(event) for event in events).encode()
        args = dict(local=self.local, expected_sha256=_hash(raw), cli_version="1.0.2",
                    exit_code=0, stock_code=CODE)
        return import_tradingagents_jsonl(raw, **{**args, **overrides})

    def test_external_claims_are_always_untrusted_and_cannot_modify_score(self):
        before = json.dumps(self.local)
        self.article["url"] = "https://example.invalid/private"
        self.sample["metadata"] = {"input_hash": self.local["input_hash"], "execute_tool": "not an instruction"}
        report = self.load()
        self.assertEqual(report["scope"], "post_decision_supplement")
        self.assertEqual(report["evidence_ids"], ["n1"])
        self.assertFalse(report["trusted_for_selection"])
        self.assertNotIn("confidence", json.dumps(report))
        self.assertNotIn("action", json.dumps(report))
        self.assertNotIn("execute_tool", json.dumps(report))
        self.assertNotIn("example.invalid", json.dumps(report))
        self.assertEqual(report["artifact_id"], self.load()["artifact_id"])
        self.assertEqual(report["untrusted_text"]["invalidations"], ["合同取消"])
        self.assertEqual(before, json.dumps(self.local))

    def test_dsa_schema_time_reference_and_identity_fail_closed(self):
        for patch in (
            {"schema_version": "v0"}, {"subject": {"stock_code": "600002"}},
            {"subject": {"stock_code": "600001", "market": "us"}}, {"unknown": "bad"},
            {"evidence": []}, {"evidence": [self.article, self.article]},
            {"evidence": [dict(self.article, as_of="2026-12-14 11:01:00")]},
            {"evidence": [dict(self.article, id="fabricated")]},
            {"created_at": "2026-12-14"}, {"created_at": "2026-12-14 10:45:00"},
            {"invalidation_conditions": []}, {"invalidation_conditions": [self.invalidation] * 2},
        ):
            with self.subTest(patch=patch), self.assertRaises(ValueError):
                self.load(**patch)
        self.assertEqual(self.load(created_at=None)["scope"], "post_decision_supplement")

    def test_dsa_cannot_change_measurement_or_unit(self):
        metric = next(row for row in self.local["evidence"] if row.get("field") == "realtime_mf_net")
        ref = dict(self.article, id=metric["id"], as_of=metric["as_of"])
        self.load(evidence=[dict(ref, metadata={"unit": "CNY", "value": 0})])
        for metadata in ({"unit": "CNY", "value": False}, {"unit": "万元", "value": 0}, {}):
            with self.assertRaises(ValueError):
                self.load(evidence=[dict(ref, metadata=metadata)])

    def test_no_partial_unknown_or_duplicate_json(self):
        for raw in (b'{"unknown":"secret"}', b'{"schema_version":', b'{"x":1,"x":2}', b"\xff", b"{}" * 550000):
            with self.assertRaises(ValueError) as raised:
                import_dsa_artifact(raw, expected_sha256=_hash(raw), local=self.local)
            self.assertNotIn("secret", str(raised.exception))
        with self.assertRaises(ValueError):
            import_dsa_artifact(json.dumps(self.sample).encode(), expected_sha256="other", local=self.local)

    def test_redacted_jsonl_requires_completed_turn_and_source_ids(self):
        started = {"type": "turn.started"}
        report = self.turn(started, self.terminal)
        self.assertEqual(report["cited_evidence_ids"], ["n1"])
        self.assertEqual(report["scope"], "post_decision_supplement")
        for events in ((started,), (self.terminal, self.terminal), ({"type": "turn.failed"},),
                       (dict(self.terminal, sources=[]),), (dict(self.terminal, answer="无引用"),),
                       (dict(self.terminal, sources=[{"id": "fabricated"}]),),
                       (dict(self.terminal, answer="错误引用 [2]"),), (dict(self.terminal, unknown=True),)):
            with self.subTest(events=events), self.assertRaises(ValueError):
                self.turn(*events)
        for kwargs in ({"exit_code": 3}, {"exit_code": 130}, {"cli_version": "0.7.1"},
                       {"expected_sha256": "wrong"}, {"stock_code": "sz.000002"}):
            with self.assertRaises(ValueError):
                self.turn(self.terminal, **kwargs)
