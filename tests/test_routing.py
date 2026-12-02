import sqlite3
import threading
import time
import tempfile
from pathlib import Path

import gridmark.flow as flow
from gridmark.crew_load.contracts import Cohort, RoutingPolicy
from gridmark.crew_load.load_estimator import DispatchLoad, pick_route
from gridmark.handoff_register.contracts import RunKey
from gridmark.model import Conflict, Request
from gridmark.shift_queue.contracts import demote_implicated
from tests.fixture import Base, QUERY, REGISTRY, SAMPLE


LIMITS = DispatchLoad(.75, 2, 200, 7200, RoutingPolicy(900, 10, .10, .05))


def reading(**updates):
    row = {'samples': 0, 'failed': 0, 'error_rate': None, 'excluded': 0,
           'implicated': (), 'previous_lane': 'standard'}
    return row | updates


class TestRoutePolicy(Base):
    def test_needs_sample_floor_before_escalating(self):
        # High rate but too few samples keeps the standard lane.
        lane = pick_route(Request('', 12000), reading(samples=9, failed=5, error_rate=.55), LIMITS)
        self.assertEqual(lane.lane, 'standard')
        self.assertEqual(lane.reason, 'DEFAULT_ROUTE')

    def test_threshold_crossing_escalates(self):
        lane = pick_route(Request('', 12000), reading(samples=10, failed=2, error_rate=.20), LIMITS)
        self.assertEqual((lane.lane, lane.reason), ('conservative', 'FAILURE_RATE_EXCEEDED'))
        self.assertEqual((lane.samples, lane.failed), (10, 2))
        self.assertEqual(lane.error_rate, .20)

    def test_equal_threshold_does_not_escalate(self):
        lane = pick_route(Request('', 12000), reading(samples=10, failed=1, error_rate=.10), LIMITS)
        self.assertEqual(lane.lane, 'standard')

    def test_degraded_lane_stays_until_recovered(self):
        held = pick_route(Request('', 12000),
                          reading(samples=20, failed=3, error_rate=.15, previous_lane='conservative'), LIMITS)
        self.assertEqual((held.lane, held.reason), ('conservative', 'CONSERVATIVE_HOLD'))
        recovered = pick_route(Request('', 12000),
                               reading(samples=20, failed=1, error_rate=.05, previous_lane='conservative'), LIMITS)
        self.assertEqual((recovered.lane, recovered.reason), ('standard', 'ERROR_RATE_RECOVERED'))

    def test_degraded_lane_survives_empty_window(self):
        lane = pick_route(Request('', 12000), reading(previous_lane='conservative'), LIMITS)
        self.assertEqual((lane.lane, lane.reason), ('conservative', 'CONSERVATIVE_HOLD'))

    def test_threshold_order_is_validated(self):
        with self.assertRaisesRegex(Exception, 'ROUTING_THRESHOLD_ORDER'):
            RoutingPolicy.parse({'routing': {'error_threshold': .1, 'recovery_threshold': .2}})


class TestConservativeOrdering(Base):
    def test_implicated_items_sink_but_others_keep_order(self):
        from gridmark.model import Candidate
        pool = [Candidate(key, {}, 1.0) for key in ('a', 'b', 'c')]
        lane = Cohort('conservative', implicated=('a',))
        self.assertEqual([hit.key for hit in demote_implicated(pool, lane)], ['b', 'c', 'a'])

    def test_standard_lane_never_reorders(self):
        from gridmark.model import Candidate
        pool = [Candidate(key, {}, 1.0) for key in ('a', 'b')]
        self.assertEqual([hit.key for hit in demote_implicated(pool, Cohort('standard', implicated=('a',)))],
                         ['a', 'b'])

    def test_no_implicated_keys_is_identity(self):
        from gridmark.model import Candidate
        pool = [Candidate(key, {}, 1.0) for key in ('a', 'b')]
        self.assertEqual([hit.key for hit in demote_implicated(pool, Cohort('conservative'))], ['a', 'b'])

    def test_selection_changes_dispatch_order_under_duress(self):
        from gridmark.model import Candidate
        from gridmark.shift_queue.service import choose_with_metrics
        self.publish()
        view = self.desk.catalog.read()
        request = Request.parse(QUERY)
        pool = [Candidate(key, view.rows[key], 1.0) for key in ('backup', 'first')]
        normal = choose_with_metrics(view, request, Cohort(), pool)
        cautious = choose_with_metrics(view, request, Cohort('conservative', implicated=('backup',)), pool)
        self.assertEqual([item['key'] for item in normal['items']], ['backup', 'first'])
        self.assertEqual([item['key'] for item in cautious['items']], ['first', 'backup'])
        # Both rows are still dispatched; only their order moved.
        self.assertEqual(sorted(item['key'] for item in cautious['items']), ['backup', 'first'])


class TestFailureRouting(Base):
    def setUp(self):
        super().setUp()
        self.publish()
        self.epoch = self.desk.catalog.read().epoch

    def decide(self, i, *, at):
        return self.desk.find(QUERY | {'at': at, 'request_id': f'run-{i}', 'limit': 4})

    def record(self, result, event, *, at, failed):
        return self.desk.receipts.record_outcome(
            {'event': event, 'run': result['run'], 'epoch': self.epoch, 'at': at, 'failed': failed})

    def test_successes_keep_standard_lane(self):
        for i in range(12):
            result = self.decide(i, at=12000 + i)
            self.record(result, f'ok-{i}', at=12030, failed=False)
        final = self.desk.find(QUERY | {'at': 12040, 'request_id': 'final', 'limit': 4})
        self.assertEqual((final['route'], final['route_reason']), ('standard', 'DEFAULT_ROUTE'))
        self.assertEqual(final['routing']['samples'], 12)

    def test_failures_switch_to_conservative_route(self):
        results = [self.decide(i, at=12000 + i) for i in range(10)]
        for i, result in enumerate(results):
            self.record(result, f'bad-{i}', at=12030, failed=True)
        final = self.desk.find(QUERY | {'at': 12040, 'request_id': 'final', 'limit': 4})
        self.assertEqual((final['route'], final['route_reason']), ('conservative', 'FAILURE_RATE_EXCEEDED'))
        self.assertEqual(final['routing']['error_rate'], 1.0)
        self.assertEqual(final['routing']['samples'], 10)
        self.assertEqual(set(final['routing']['implicated']), {'backup', 'first'})

    def test_failures_outside_window_do_not_route(self):
        results = [self.decide(i, at=12000 + i) for i in range(10)]
        for i, result in enumerate(results):
            self.record(result, f'bad-{i}', at=12030, failed=True)
        # Request far past the 900s window sees no attributable samples.
        final = self.desk.find(QUERY | {'at': 14000, 'request_id': 'late', 'limit': 4})
        self.assertEqual(final['route'], 'standard')
        self.assertIsNone(final['routing']['error_rate'])

    def test_new_publish_starts_clean_but_reports_exclusions(self):
        results = [self.decide(i, at=12000 + i) for i in range(10)]
        for i, result in enumerate(results):
            self.record(result, f'bad-{i}', at=12030, failed=True)
        self.desk.catalog.promote({'expected_epoch': 1,
                                   'records': [SAMPLE | {'key': 'first', 'revision': 2}]})
        final = self.desk.find(QUERY | {'at': 12040, 'request_id': 'v2', 'limit': 4})
        self.assertEqual((final['route'], final['route_reason']), ('standard', 'DEFAULT_ROUTE'))
        self.assertEqual(final['routing']['excluded'], 10)
        self.assertEqual(final['routing']['samples'], 0)

    def test_rollback_readmits_target_generation_failures(self):
        results = [self.decide(i, at=12000 + i) for i in range(10)]
        for i, result in enumerate(results):
            self.record(result, f'bad-{i}', at=12030, failed=True)
        self.desk.catalog.promote({'expected_epoch': 1,
                                   'records': [SAMPLE | {'key': 'first', 'revision': 2}]})
        self.desk.catalog.restore({'expected_epoch': 2, 'version': 1})
        final = self.desk.find(QUERY | {'at': 12040, 'request_id': 'back', 'limit': 4})
        self.assertEqual(final['route'], 'conservative')
        self.assertEqual(final['routing']['samples'], 10)

    def test_same_request_id_replays_original_lane(self):
        first = self.decide(0, at=12000)
        self.assertEqual(first['route'], 'standard')
        results = [self.decide(i, at=12001 + i) for i in range(1, 11)]
        for i, result in enumerate(results, 1):
            self.record(result, f'bad-{i}', at=12030, failed=True)
        replay = self.desk.find(QUERY | {'at': 12000, 'request_id': 'run-0', 'limit': 4})
        self.assertEqual(replay, first)
        self.assertEqual(replay['route'], 'standard')
        fresh = self.desk.find(QUERY | {'at': 12040, 'request_id': 'fresh', 'limit': 4})
        self.assertEqual(fresh['route'], 'conservative')


class TestConcurrentRelease(Base):
    def setUp(self):
        super().setUp()
        self.publish()

    def test_receipt_is_not_landed_against_retired_generation(self):
        original = flow.Inquiry.decide
        started = threading.Event()

        def slow(self, stats):
            started.set()
            time.sleep(.25)
            return original(self, stats)

        flow.Inquiry.decide = slow
        self.addCleanup(setattr, flow.Inquiry, 'decide', original)
        box = {}

        def run():
            box['result'] = self.desk.find(QUERY | {'at': 12100, 'request_id': 'race'})

        worker = threading.Thread(target=run)
        worker.start()
        self.assertTrue(started.wait(2))
        self.desk.catalog.promote({'expected_epoch': 1,
                                   'records': [SAMPLE | {'key': 'first', 'revision': 2}]})
        worker.join(timeout=5)
        self.assertNotIn('error', box)
        # The landed receipt must name the generation that is actually active.
        receipt = box['result']
        self.assertEqual(receipt['version'], self.desk.catalog.read().version)
        with sqlite3.connect(Path(self.home) / 'service.db') as conn:
            rows = conn.execute('SELECT epoch, version FROM decisions').fetchall()
        self.assertEqual(rows, [(self.desk.catalog.read().epoch, receipt['version'])])


class TestLaneState(Base):
    def test_recovery_clears_conservative_flag(self):
        self.publish()
        self.desk.receipts.save(RunKey('r', 'sig', 1, 1, 12000), 'conservative', {'items': []})
        self.assertEqual(self.desk.receipts.lane_state(1), 'conservative')
        self.desk.receipts.save(RunKey('r2', 'sig2', 1, 1, 12001), 'standard', {'items': []})
        self.assertEqual(self.desk.receipts.lane_state(1), 'standard')

    def test_old_journal_gains_version_and_lane_tables(self):
        from gridmark.handoff_register.service import Receipts
        snap = Path(self.home) / 'legacy.db'
        with sqlite3.connect(snap) as conn:
            conn.executescript('''
                CREATE TABLE decisions (epoch INTEGER NOT NULL, run TEXT NOT NULL, signature TEXT NOT NULL,
                    at INTEGER NOT NULL, route TEXT NOT NULL, response TEXT NOT NULL, PRIMARY KEY (epoch, run));
                CREATE TABLE outcomes (event TEXT PRIMARY KEY, epoch INTEGER NOT NULL, run TEXT NOT NULL,
                    at INTEGER NOT NULL, failed INTEGER NOT NULL CHECK (failed IN (0,1)), route TEXT NOT NULL,
                    UNIQUE (epoch, run),
                    FOREIGN KEY (epoch, run) REFERENCES decisions (epoch, run));
                INSERT INTO decisions VALUES (1, 'r', 'sig', 12000, 'standard', '{"items": []}');
            ''')
        reopened = Receipts(snap)
        self.assertEqual(reopened.lane_state(1), 'standard')
        # Legacy rows carry version 0 and are not attributable to a live version.
        self.assertEqual(reopened.routed_window(1, 0, 99999)['excluded'], 0)
