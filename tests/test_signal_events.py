import unittest
from datetime import datetime, timedelta

from app.stock_selection.signal_events import publish_events, scope_key, terminal_events
from tests.test_sentiment_snapshot import RecordingCursor


AT = datetime(2026, 12, 29, 11)
SCOPE = dict(method=["v", "cfg"], trigger="manual", epoch="first")


def head(code=None, signal_id=None):
    return dict(scope_key=scope_key(**SCOPE, owner="site", code=code),
                signal_id=signal_id, decision_at=AT)


def signal(code):
    return dict(code=code, pool="pending", signal_id="new-" + code)


def publish(heads, rows, delta=1):
    cur = RecordingCursor(fetchall_results=[heads])
    publish_events(cur, rows, **SCOPE, decision=AT + timedelta(seconds=delta),
                   published=AT + timedelta(seconds=30))
    return cur


class SignalLifecycleTests(unittest.TestCase):
    def test_empty_publication_locks_and_advances_whole_group(self):
        group = head()["scope_key"]
        for rows in ([], [dict(signal("A"), pool=None)]):
            cur = publish([head(), head("A", "prior")], rows)
            lock, events, heads = cur.executemany_calls
            self.assertEqual(lock[1], [(group, group)])
            self.assertIn("ON DUPLICATE KEY UPDATE", lock[0])
            self.assertIn("WHERE group_key=%s ORDER BY scope_key FOR UPDATE", cur.execute_calls[0][0])
            self.assertEqual(cur.execute_calls[0][1], (group,))
            self.assertEqual(events[1][0][:3], ("prior", "invalidated", None))
            self.assertEqual(heads[1], [(group, group, None, AT + timedelta(seconds=1))])
            self.assertIn("DELETE FROM research_signal_head", cur.execute_calls[-1][0])
            self.assertEqual(cur.execute_calls[-1][1], (group, AT + timedelta(seconds=1)))

    def test_only_matching_code_can_supersede(self):
        rows = [signal("A"), signal("C")]
        cur = publish([head(), head("A", "old-a"), head("B", "old-b")], rows)
        self.assertEqual(rows[0]["previous_signal_id"], "old-a")
        self.assertIsNone(rows[1]["previous_signal_id"])
        events = {e[:3] for e in cur.executemany_calls[1][1]}
        self.assertEqual(events, {("new-A", "recorded", "old-a"), ("old-a", "superseded", "new-A"),
                                  ("old-b", "invalidated", None), ("new-C", "recorded", None)})

    def test_older_or_tied_disjoint_publication_never_resurrects(self):
        for delta in (-1, 0):
            for heads in ([head()], [head(), head("B", "old-b")]):
                cur = publish(heads, [signal("A")], delta)
                self.assertEqual(len(cur.executemany_calls), 2)
                self.assertEqual(len(cur.execute_calls), 1)
                self.assertEqual([e[:3] for e in cur.executemany_calls[1][1]],
                                 [("new-A", "recorded", None), ("new-A", "invalidated", None)])
                cur = publish(heads, [], delta)
                self.assertEqual(len(cur.executemany_calls), 1)

    def test_unrecorded_or_orphaned_events_fail_closed(self):
        cur = RecordingCursor(fetchall_results=[[
            {"signal_id": "a", "event_type": "recorded"},
            {"signal_id": "b", "event_type": "invalidated"},
            {"signal_id": "b", "event_type": "recorded"},
            {"signal_id": "c", "event_type": "superseded"},
        ]])
        self.assertEqual(terminal_events(cur, ["a", "b", "c", "d"]),
                         {"b": "invalidated", "c": "unknown", "d": "unknown"})
        self.assertEqual(terminal_events(cur, []), {})
