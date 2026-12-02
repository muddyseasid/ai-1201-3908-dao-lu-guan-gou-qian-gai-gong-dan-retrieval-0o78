from collections import Counter
import json

from ..model import Conflict, ContractError, Missing, encoded
from .contracts import Exposure
from .events import Journal, decision


CONSERVATIVE = 'conservative'
STANDARD = 'standard'


class Receipts:
    def __init__(self, path):
        self.journal = Journal(path)

    @staticmethod
    def _match(row, key):
        if row and row['signature'] != key.request_hash:
            raise Conflict('REUSED_REQUEST_ID')
        return json.loads(row['response']) if row else None

    def replay(self, key):
        with self.journal.open() as conn:
            return self._match(decision(conn, key.epoch, key.request_id), key)

    def save(self, key, route, response, *, current=None):
        """Persist a decision receipt once.

        ``current`` is a callable that reports the active ``(epoch, version)``
        under the same exclusive journal lock.  When supplied, the receipt is
        only landed if ``key`` still names the active generation; a concurrent
        release therefore cannot leave a stale receipt behind.
        """
        envelope = {'run': key.request_id, 'epoch': key.epoch, 'version': key.version, **response}
        with self.journal.open(writer=True) as conn:
            if current is not None and tuple(current()) != (key.epoch, key.version):
                raise Conflict('CATALOG_MOVED_DURING_REQUEST')
            existing = self._match(decision(conn, key.epoch, key.request_id), key)
            if existing is not None:
                return existing
            conn.execute('INSERT INTO decisions VALUES (?, ?, ?, ?, ?, ?, ?)',
                         (key.epoch, key.request_id, key.request_hash, key.at, route, encoded(envelope),
                          key.version))
            self._promote_lane(conn, key.version, key.at, route)
        return envelope

    @staticmethod
    def _promote_lane(conn, version, at, route):
        """Remember the lane a version is currently serving.

        Scoped by version so a fresh publish starts on the standard lane (it
        has no samples yet) while a rollback to a version that had degraded
        resumes its conservative lane.  Recovery writes the standard lane back,
        so a later sample drought does not resurrect a stale conservative flag.
        """
        conn.execute('INSERT INTO lane_state VALUES (?, ?, ?) ON CONFLICT(version) DO UPDATE SET lane=excluded.lane, at=excluded.at',
                     (version, route, at))

    def lane_state(self, version):
        with self.journal.open() as conn:
            row = conn.execute('SELECT lane FROM lane_state WHERE version=?', (version,)).fetchone()
        return row['lane'] if row else STANDARD

    def record_outcome(self, body):
        exp = Exposure.parse(body)
        with self.journal.open(writer=True) as conn:
            origin = decision(conn, exp.epoch, exp.run)
            if origin is None:
                raise Missing('EXPOSURE_NOT_FOUND')
            if origin['at'] > exp.at:
                raise ContractError('OUTCOME_PRECEDES_REQUEST')
            known = conn.execute('SELECT * FROM outcomes WHERE event=? OR (epoch=? AND run=?)', (exp.event, exp.epoch, exp.run)).fetchall()
            expected = (exp.event, exp.epoch, exp.run, exp.at, int(exp.failed), origin['route'])
            if known and (len(known) != 1 or tuple(known[0]) != expected):
                raise Conflict('OUTCOME_ALREADY_RECORDED')
            if not known:
                conn.execute('INSERT INTO outcomes VALUES (?, ?, ?, ?, ?, ?)', expected)
        return {'event': exp.event, 'route': origin['route'], 'duplicate': bool(known)}

    def observations(self, epoch, first, last):
        with self.journal.open() as conn:
            stats = conn.execute('''SELECT route, count(*) AS total, sum(failed) AS failed
                                    FROM outcomes WHERE epoch=? AND at>=? AND at<? GROUP BY route''',
                                 (epoch, first, last))
            return {row['route']: {'total': row['total'], 'failed': row['failed']} for row in stats}

    def routed_window(self, version, first, last):
        """Failure evidence attributable to one content version.

        A version is an immutable content snapshot, so a decision's version
        names the content that could have caused its outcome.  Only rows whose
        decision ran on ``version`` are attributable to it.  Consequences:

        * After a forward publish v1->v2, v1's failures do not start the new
          generation in the conservative lane; v2 earns escalation from its own
          samples.
        * After a rollback to v1, v1 is active again and its own historical
          failures inside the rolling window are attributable, so a still-bad
          rollback target is not mistaken for a clean one.
        * Rows from the retired (rolled-back-from) generation cannot be
          attributed to the restored one and are reported as ``excluded``
          instead of silently moving the error rate.
        """
        with self.journal.open() as conn:
            rows = conn.execute('''SELECT d.version AS version, count(*) AS total, sum(o.failed) AS failed
                                   FROM outcomes o JOIN decisions d ON d.epoch=o.epoch AND d.run=o.run
                                   WHERE o.at>=? AND o.at<? GROUP BY d.version''',
                                (first, last)).fetchall()
        totals = {'samples': 0, 'failed': 0, 'excluded': 0}
        for row in rows:
            if row['version'] != version:
                totals['excluded'] += row['total']
                continue
            totals['samples'] += row['total']
            totals['failed'] += row['failed']
        rate = round(totals['failed']/totals['samples'], 6) if totals['samples'] else None
        return {**totals, 'error_rate': rate, 'attributable': True}

    def implicated(self, version, first, last):
        """Candidate keys whose outcomes on ``version`` failed in the window.

        Keys are read from the stored decision response so a failure is blamed
        only on the items that were actually returned.  Ordering is stable to
        keep the conservative drain deterministic.
        """
        with self.journal.open() as conn:
            rows = conn.execute('''SELECT d.version AS version, d.response AS response
                                   FROM outcomes o JOIN decisions d ON d.epoch=o.epoch AND d.run=o.run
                                   WHERE o.at>=? AND o.at<? AND o.failed=1''',
                                (first, last)).fetchall()
        blamed = set()
        for row in rows:
            if row['version'] != version:
                continue
            data = json.loads(row['response'])
            for item in data.get('items', ()):
                key = item.get('key')
                if isinstance(key, str):
                    blamed.add(key)
        return tuple(sorted(blamed))

    def summary(self, epoch):
        with self.journal.open() as conn:
            rows = conn.execute('SELECT route, response FROM decisions WHERE epoch=?', (epoch,)).fetchall()
        reasons = Counter()
        routes = Counter()
        for row in rows:
            data = json.loads(row['response'])
            routes[row['route']] += 1
            reasons.update(data.get('filtered', {}))
        return {'requests': len(rows), 'routes': dict(routes), 'filtered': dict(reasons)}

    def recall_decision(self, epoch, run):
        with self.journal.open() as conn:
            row = decision(conn, epoch, run)
            if row is None:
                raise Missing('RUN_NOT_FOUND')
            return {'run': run, 'epoch': epoch, 'at': row['at'], 'route': row['route'],
                    'version': row['version'], 'response': json.loads(row['response'])}

    def timeline(self, epoch, after, limit):
        with self.journal.open() as conn:
            rows = conn.execute('''SELECT run, at, route FROM decisions WHERE epoch=? AND at>=?
                                   ORDER BY at, run LIMIT ?''', (epoch, after, limit)).fetchall()
        return [dict(row) for row in rows]
