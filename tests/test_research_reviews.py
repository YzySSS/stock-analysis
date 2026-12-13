import json
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

from fastapi import HTTPException
from pydantic import ValidationError

from app.api.routes.research import create_review, get_review
from app.jobs.durable_tasks import DurableTaskService, RESEARCH_REVIEW_JOB
from app.research.reviews import ReviewRequest, execute_review, submit_review
from app.research.artifact import input_hash
from tests.test_selection_repository import FakeCursor, connection_factory


class ResearchReviewTests(unittest.TestCase):
    def setUp(self):
        self.request = ReviewRequest(run_id="run", code="sh.600001", snapshot_id="snap")
        self.http = SimpleNamespace(state=SimpleNamespace(auth_session=SimpleNamespace(username="analyst")))
        self.item = {"code": "sh.600001", "score": 79, "signal_grade": "watch"}
        self.result = {"run_id": "run", "strategy_id": "a_share_sentiment_v06",
                       "strategy": {"version": "0.6.0"}, "input_snapshot_id": "snap",
                       "data_freshness": {"decision_as_of": "2026-01-08 11:00:00"}, "results": [self.item]}
        self.row = {"status": "success", "instrument_type": "stock", "run_id": "run",
                    "strategy_id": "a_share_sentiment_v06", "result_json": self.result,
                    "request_json": json.dumps({"input_snapshot_id": "snap",
                        "strategy_id": "a_share_sentiment_v06", "strategy_version": "0.6.0"})}
        self.enterContext(patch.dict("os.environ", {"RESEARCH_ARTIFACT_MODE": "rules"}))
        self.enterContext(patch("app.research.reviews.SelectionRepository.get_run", return_value=self.row))
        self.enqueue = self.enterContext(patch("app.research.reviews.DurableTaskRepository.enqueue_spec",
            return_value={"status": "queued", "task_id": "id", "deduplicated": False}))

    def test_review_bound_to_same_input_only(self):
        original = json.dumps(self.row)
        response = create_review(self.request, self.http)
        self.assertEqual(response["review_job_id"], "id")
        spec = self.enqueue.call_args.args[0]
        self.assertEqual(spec.job_type, RESEARCH_REVIEW_JOB)
        create_review(self.request, self.http)
        self.assertEqual(spec.idempotency_key, self.enqueue.call_args.args[0].idempotency_key)
        submit_review(self.request, "other")
        self.assertNotEqual(spec.idempotency_key, self.enqueue.call_args.args[0].idempotency_key)
        artifact = DurableTaskService()._dispatch(spec.job_type, spec.payload, task_id="id", worker_id="worker")
        self.assertEqual(artifact["input_hash"], response["input_hash"])
        self.assertEqual(artifact["data_quality"]["status"], "missing")
        self.assertTrue(artifact["observation_only"])
        self.assertNotIn("principal", artifact)
        self.assertEqual(json.dumps(self.row), original)
        self.item["score"] = 98
        with self.assertRaisesRegex(ValueError, "fingerprint"):
            execute_review(spec.payload)

    def test_reject_wrong_snapshot_nonmember_and_untrusted_params(self):
        with self.assertRaises(ValidationError):
            ReviewRequest(run_id="run", code="sh.600001", model="other")
        for request in [ReviewRequest(run_id="run", code="sh.600002"),
                        ReviewRequest(run_id="run", code="sh.600001", snapshot_id="wrong")]:
            with self.assertRaises(HTTPException) as exc:
                create_review(request, self.http)
            self.assertEqual(exc.exception.status_code, 422)
        self.enqueue.assert_not_called()

    def test_read_scope_and_disable(self):
        cursor = FakeCursor(fetchone_values=[None, {"status": "running", "result_json": "{}",
                             "error_code": None, "created_at": None, "finished_at": None}])
        with patch.dict("os.environ", {"RESEARCH_ARTIFACT_MODE": "off"}), patch(
            "app.research.reviews.mysql_read_conn", connection_factory(cursor)
        ):
            with self.assertRaises(HTTPException) as exc:
                create_review(self.request, self.http)
            self.assertEqual(exc.exception.status_code, 409)
            with self.assertRaises(HTTPException) as exc:
                get_review("hidden", self.http)
            self.assertEqual(exc.exception.status_code, 404)
            self.assertIsNone(get_review("id", self.http)["artifact"])
        self.assertEqual(cursor.executed[-1][1], ("id", RESEARCH_REVIEW_JOB, input_hash({"user": "analyst"})))
        self.enqueue.assert_not_called()
