from __future__ import annotations

import io
import re
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

from app.orchestration import migrate
from app.orchestration.migration_smoke import validate_smoke_database_name
from app.orchestration.sentiment_v06_schema import SENTIMENT_V06_DDL


PROJECT_ROOT = Path(__file__).resolve().parents[1]


class SchemaMigrationRegistryTests(unittest.TestCase):
    @patch("app.orchestration.research_batch_schema.mysql_maintenance_conn")
    def test_research_batch_additive_ddl_matches_smoke_inventory(self, factory):
        from app.orchestration.migration_smoke import REQUIRED_TABLES
        from app.orchestration.research_batch_schema import ensure_research_batch_schema

        ensure_research_batch_schema()
        cursor = factory.return_value.__enter__.return_value.cursor.return_value.__enter__.return_value
        statements = [call.args[0].strip() for call in cursor.execute.call_args_list]
        self.assertEqual(statements.pop(0), "SET SESSION lock_wait_timeout = 5")
        tables = [re.match(r"CREATE TABLE IF NOT EXISTS (\w+)", sql).group(1) for sql in statements]
        self.assertEqual(len(tables), 12)
        self.assertEqual(len(set(tables)), 12)
        self.assertTrue(set(tables) <= REQUIRED_TABLES)
        self.assertTrue(all("ENGINE=InnoDB" in sql for sql in statements))

    def test_empty_database_smoke_rejects_production_or_wrong_database(self):
        with self.assertRaises(ValueError):
            validate_smoke_database_name("stock", "stock")
        with self.assertRaises(ValueError):
            validate_smoke_database_name(
                "stock_migration_smokeevil",
                "stock_migration_smokeevil",
            )
        with self.assertRaises(ValueError):
            validate_smoke_database_name(
                "stock_migration_smoke_",
                "stock_migration_smoke_",
            )
        with self.assertRaises(RuntimeError):
            validate_smoke_database_name("stock", "stock_migration_smoke_test")
        validate_smoke_database_name(
            "stock_migration_smoke",
            "stock_migration_smoke",
        )
        validate_smoke_database_name(
            "stock_migration_smoke_test",
            "stock_migration_smoke_test",
        )

    def test_registry_is_ordered_unique_and_covers_current_schema_modules(self):
        versions = [item.version for item in migrate.MIGRATIONS]
        names = [item.name for item in migrate.MIGRATIONS]
        self.assertEqual(versions, sorted(versions))
        self.assertEqual(len(versions), len(set(versions)))
        self.assertEqual(versions[0], "0001")
        self.assertEqual(versions[-2:], ["0041", "0042"])
        self.assertIn("realtime moneyflow batch and receipt clocks", names)
        self.assertTrue(any("market opinion" in name for name in names))
        self.assertTrue(any("realtime" in name for name in names))
        self.assertTrue(any("job state" in name for name in names))
        self.assertTrue(any("point-in-time stock" in name for name in names))
        self.assertTrue(any("point-in-time fundamental" in name for name in names))
        self.assertTrue(any("point-in-time index constituent" in name for name in names))
        self.assertTrue(any("out-of-sample validation" in name for name in names))
        self.assertTrue(any("prospective strategy observation" in name for name in names))
        self.assertTrue(any("adjustment factor history manifest" in name for name in names))
        self.assertTrue(any("sentiment data consistency" in name for name in names))
        self.assertTrue(any("technical feature read model" in name for name in names))
        self.assertTrue(any("durable API asynchronous task queue" in name for name in names))
        self.assertTrue(any("realtime lifecycle source fingerprint" in name for name in names))
        self.assertTrue(any("cross-version 14-day statistics" in name for name in names))
        self.assertTrue(any("automatic paired strategy observation" in name for name in names))
        self.assertTrue(any("market timing V1.9" in name for name in names))
        self.assertTrue(any("trade-plan V4" in name for name in names))
        self.assertTrue(any("industry ETF rotation" in name for name in names))
        self.assertTrue(any("duplicate secondary indexes" in name for name in names))
        self.assertTrue(any("price-cycle evidence" in name for name in names))
        self.assertTrue(any("manifest-scope performance index" in name for name in names))
        self.assertTrue(any("canonical event evidence" in name for name in names))

    def test_core_checksum_is_stable_when_module_is_imported(self):
        core = migrate.MIGRATIONS[0]
        expected_payload = f"{core.version}\n{core.name}\n__main__._run_core"
        self.assertEqual(
            core.checksum,
            __import__("hashlib").sha256(expected_payload.encode("utf-8")).hexdigest(),
        )

    def test_plan_detects_applied_pending_and_checksum_mismatch(self):
        first, second = migrate.MIGRATIONS[:2]
        applied = {
            first.version: {"status": "success", "checksum": first.checksum, "error_message": None},
            second.version: {"status": "success", "checksum": "wrong", "error_message": None},
        }
        with patch.object(migrate, "_applied_rows", return_value=applied), patch.object(
            migrate, "ping_mysql", return_value={"db": "test_db"}
        ):
            plan = migrate.migration_plan(target=second.version)

        self.assertEqual(plan["database"], "test_db")
        self.assertEqual(plan["applied"], 1)
        self.assertEqual(plan["pending"], 1)
        self.assertEqual(plan["items"][1]["status"], "checksum_mismatch")

    def test_apply_runs_only_pending_migrations_under_one_lock(self):
        calls: list[str] = []

        def first_runner():
            calls.append("first")
            return {"ok": 1}

        def second_runner():
            calls.append("second")
            return {"ok": 2}

        items = (
            migrate.Migration("0001", "first", first_runner),
            migrate.Migration("0002", "second", second_runner),
        )
        existing = {"0001": {"status": "success", "checksum": items[0].checksum}}
        finished = []

        with patch.object(migrate, "MIGRATIONS", items), patch.object(
            migrate, "acquire_mysql_advisory_lock", return_value=object()
        ), patch.object(migrate, "release_mysql_advisory_lock") as release, patch.object(
            migrate, "_ensure_migration_table"
        ), patch.object(migrate, "_applied_rows", return_value=existing), patch.object(
            migrate, "_mark_started"
        ) as mark_started, patch.object(
            migrate,
            "_mark_finished",
            side_effect=lambda item, **kwargs: finished.append((item.version, kwargs["status"])),
        ), patch.object(
            migrate,
            "migration_plan",
            return_value={"ready": True, "pending": 0, "items": []},
        ):
            result = migrate.apply_migrations()

        self.assertEqual(calls, ["second"])
        mark_started.assert_called_once_with(items[1])
        self.assertEqual(finished, [("0002", "success")])
        release.assert_called_once()
        self.assertEqual(result["applied_now"][0]["version"], "0002")

    def test_check_mode_is_nonzero_when_schema_is_pending(self):
        output = io.StringIO()
        with patch.object(migrate, "migration_plan", return_value={"ready": False, "pending": 1}), redirect_stdout(output):
            exit_code = migrate.main(["--check"])
        self.assertEqual(exit_code, 1)
        self.assertIn('"pending": 1', output.getvalue())


class SchemaBoundaryTests(unittest.TestCase):
    def test_v06_event_schema_is_append_only_indexed_and_has_no_foreign_keys(self):
        ddl = "\n".join(SENTIMENT_V06_DDL)

        for table in (
            "market_opinion_event",
            "market_opinion_event_revision",
            "market_opinion_event_evidence",
            "market_opinion_stock_relation",
        ):
            self.assertIn(f"CREATE TABLE IF NOT EXISTS {table}", ddl)
        for field in (
            "canonical_event_id",
            "event_revision",
            "evidence_id",
            "original_news_id",
            "content_role",
            "confirmation_status",
            "source_time",
            "received_at",
            "available_at",
            "effective_until",
            "driver_horizon",
            "next_milestone",
            "relation_status",
            "relation_score",
        ):
            self.assertIn(field, ddl)
        self.assertNotIn("FOREIGN KEY", ddl.upper())

    def test_request_and_sync_paths_do_not_execute_schema_ddl(self):
        roots = [
            PROJECT_ROOT / "app" / "api",
            PROJECT_ROOT / "app" / "backtest",
            PROJECT_ROOT / "app" / "portfolio",
            PROJECT_ROOT / "app" / "stock_selection",
            PROJECT_ROOT / "app" / "strategies",
            PROJECT_ROOT / "scripts",
        ]
        offenders: list[str] = []
        ensure_pattern = re.compile(r"ensure_[A-Za-z0-9_]*schema\s*\(")
        for root in roots:
            for path in root.rglob("*.py"):
                text = path.read_text(encoding="utf-8")
                if "CREATE TABLE" in text or "ALTER TABLE" in text or ensure_pattern.search(text):
                    offenders.append(str(path.relative_to(PROJECT_ROOT)))
        self.assertEqual(offenders, [])

    def test_ingestion_ddl_is_limited_to_partition_lifecycle(self):
        offenders: list[str] = []
        for path in (PROJECT_ROOT / "app" / "data_ingestion").glob("*.py"):
            text = path.read_text(encoding="utf-8")
            if path.name == "realtime_lifecycle.py":
                continue
            if "CREATE TABLE" in text or "ALTER TABLE" in text:
                offenders.append(path.name)
        self.assertEqual(offenders, [])


if __name__ == "__main__":
    unittest.main()
