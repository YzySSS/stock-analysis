import io
import json
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

from scripts import check_release_candidate as release


HEAD = "a" * 40
IDENTITY = {"source_sha256": "c" * 64, "dependencies_sha256": "b" * 64}
DATE = "2026-12-16"


class ReleaseCandidateTests(unittest.TestCase):
    def setUp(self):
        self.status = "?? AGENTS.md\0"
        self.git = self.enterContext(patch.object(release, "_git", side_effect=self.git_output))
        self.tags = self.enterContext(patch.object(release, "_tag_output", side_effect=self.tag_output))
        self.identity = self.enterContext(patch("app.shared.research_identity.implementation_identity",
                                               return_value=IDENTITY))
        db = self.db = self.enterContext(patch("app.shared.db.mysql_read_conn"))
        self.cursor = db.return_value.__enter__.return_value.cursor.return_value.__enter__.return_value
        self.cursor.fetchone.return_value = None

    def git_output(self, *args):
        return HEAD if args[0] == "rev-parse" else self.status

    @staticmethod
    def tag_output(*args):
        return {"status": "", "rev-parse": HEAD, "rev-list": "b" * 40, "merge-base": ""}[args[0]]

    def test_local_only_with_or_without_rules_and_dated_policy(self):
        for self.status in ("", "?? AGENTS.md\0"):
            report = release.check(HEAD, observation_date=DATE)
            self.assertEqual(report["status"], "local_verified")
            self.assertEqual(report["implementation_identity"], IDENTITY)
            self.assertEqual(report["campaigns"][0]["epoch"], "opening_window_v2_20261216")
            self.assertEqual(report["campaigns"][0]["registration"], "not_checked")
            self.assertIn("a-share-sentiment-v0.5.1", report["tags"])
        previous = release.check(HEAD, observation_date="2026-12-15")
        self.assertNotEqual(previous["campaigns"][0]["campaign_id"], report["campaigns"][0]["campaign_id"])
        self.db.assert_not_called()

    def test_local_preflight_never_imports_settings_or_database_runtime(self):
        with patch.dict('sys.modules', {
            "app.shared.db": None, "app.shared.settings": None,
            "app.stock_selection.automatic_observation": None,
            "scripts.run_automatic_strategy_observation": None,
        }):
            self.assertEqual(release.check(HEAD, observation_date=DATE)["status"], "local_verified")

    def test_sha_and_worktree_fail_before_registries_or_mysql(self):
        for sha, self.status, why in (
            (HEAD[:7], "", "full_sha_required"), ("b" * 40, "", "head_mismatch"),
            (HEAD, " M README.md\0", "tracked_changes"),
            (HEAD, "?? AGENTS.md\0?? app/临时.py\0", "untracked_release_files"),
            (HEAD, "?? util.py\0", "untracked_release_files"),
        ):
            report = release.check(sha, check_campaign=True)
            self.assertEqual(report["reason"], why)
            self.assertNotIn("util.py", json.dumps(report))
        self.tags.assert_not_called()
        self.identity.assert_not_called()
        self.db.assert_not_called()

    def test_missing_tags_and_mid_check_version_change_are_blocked(self):
        self.tags.side_effect = RuntimeError("secret")
        self.assertEqual(release.check(HEAD, check_campaign=True)["reason"], "strategy_tags_failed")
        self.db.assert_not_called()
        self.tags.side_effect = self.tag_output
        self.git.side_effect = [HEAD, "", "d" * 40]
        self.assertEqual(release.check(HEAD)["reason"], "checkout_changed")

    def test_campaign_read_is_select_only_and_bound_to_the_plan(self):
        metadata = {"implementation_identity": IDENTITY, "clock_contract": "opening_window_v2",
                    "not_public": "sensitive"}
        self.cursor.fetchone.return_value = {"metadata_json": json.dumps(metadata)}
        report = release.check(HEAD, observation_date=DATE, check_campaign=True)
        self.assertEqual(report["status"], "matched")
        self.cursor.execute.assert_called_once()
        sql, values = self.cursor.execute.call_args.args
        self.assertEqual(sql, "SELECT metadata_json FROM strategy_observation_campaign WHERE campaign_id=%s")
        self.assertEqual(values, (report["campaigns"][0]["campaign_id"],))
        self.assertNotIn("sensitive", json.dumps(report))
        for mutation in ({"implementation_identity": {"source_sha256": "old"}}, {"clock_contract": "old"}):
            self.cursor.fetchone.return_value = {"metadata_json": {**metadata, **mutation}}
            conflict = release.check(HEAD, observation_date=DATE, check_campaign=True)
            self.assertEqual(conflict["status"], "blocked")
            self.assertEqual(conflict["campaigns"][0]["mismatched_fields"], list(mutation))

    def test_missing_registration_is_not_auto_approval_and_does_not_backfill(self):
        args = ["--expected-sha", HEAD, "--check-campaign", "--observation-date", DATE]
        real = release.datetime
        for hour, expected in ((8, True), (10, False)):
            with patch.object(release, "datetime", wraps=real) as clock, redirect_stdout(io.StringIO()) as out:
                clock.now.return_value = real(2026, 12, 16, hour, tzinfo=release.SHANGHAI)
                self.assertEqual(release.main(args), 3)
            report = json.loads(out.getvalue())
            self.assertEqual(report["status"], "registration_required")
            self.assertIs(report["campaigns"][0]["first_registration_candidate"], expected)

    def test_connection_and_data_errors_are_redacted(self):
        self.cursor.fetchone.side_effect = RuntimeError("private connection info")
        with redirect_stdout(io.StringIO()) as out:
            self.assertEqual(release.main(["--expected-sha", HEAD, "--check-campaign"]), 2)
        self.assertNotIn("private", out.getvalue())
        self.assertEqual(json.loads(out.getvalue())["reason"], "campaign_read_failed")
