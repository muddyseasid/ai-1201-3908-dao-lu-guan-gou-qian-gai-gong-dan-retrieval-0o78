from dataclasses import dataclass, field
from math import fsum
from statistics import median

from ..model import integer, number
from .contracts import Cohort, RoutingPolicy


@dataclass(frozen=True)
class DispatchLoad:
    sensitivity: float
    minimum_reports: int
    max_report: int
    deadline: int
    routing: RoutingPolicy = field(default_factory=RoutingPolicy)


def configure(policy):
    route = policy.source
    return DispatchLoad(number(route.get('sensitivity', .75), 'sensitivity', .05, 3),
                        integer(route.get('minimum_reports', 2), 'minimum_reports', 1, 15),
                        integer(route.get('max_report', 200), 'max_report', 1, 10000),
                        integer(route.get('deadline', 7200), 'deadline', 1, 86400),
                        RoutingPolicy.parse(policy.routing))


def pick_route(request, observations, limits):
    """Choose the dispatch lane from observed outcomes in the rolling window.

    Escalation needs both a sample floor and an error rate above the threshold;
    recovery needs the sample floor and a rate at or below the lower threshold.
    Anything ambiguous keeps the previous lane so the route cannot flap between
    adjacent requests.
    """
    reading = observations if isinstance(observations, dict) else {}
    routing = limits.routing
    samples = reading.get('samples', 0)
    failed = reading.get('failed', 0)
    rate = reading.get('error_rate')
    excluded = reading.get('excluded', 0)
    attributable = bool(reading.get('attributable', True))
    implicated = tuple(reading.get('implicated', ()))
    previous = reading.get('previous_lane', 'standard')
    if previous not in ('standard', 'conservative'):
        previous = 'standard'
    common = dict(samples=samples, failed=failed, error_rate=rate,
                  window_seconds=routing.window_seconds, excluded=excluded, attributable=attributable,
                  implicated=implicated)
    enough = rate is not None and samples >= routing.min_samples
    if not enough:
        lane = 'conservative' if previous == 'conservative' else 'standard'
        return Cohort(lane, reason='CONSERVATIVE_HOLD' if lane == 'conservative' else 'DEFAULT_ROUTE', **common)
    if previous == 'conservative':
        if rate <= routing.recovery_threshold:
            return Cohort('standard', reason='ERROR_RATE_RECOVERED', **common)
        return Cohort('conservative', reason='CONSERVATIVE_HOLD', **common)
    if rate > routing.error_threshold:
        return Cohort('conservative', reason='FAILURE_RATE_EXCEEDED', **common)
    return Cohort('standard', reason='DEFAULT_ROUTE', **common)


def admissible_reports(rows, request, policy, limits):
    newest = {}
    for report in rows:
        if not isinstance(report, dict):
            continue
        source, at = report.get('source'), report.get('at')
        wait = report.get('seconds')
        if not isinstance(source, str) or type(at) is not int or type(wait) is not int:
            continue
        if not request.at - policy.history <= at <= request.at or not 0 <= wait <= limits.max_report:
            continue
        old = newest.get(source)
        if old is None or (at, wait) > old:
            newest[source] = (at, wait)
    return [value for _, value in newest.values()]


def robust_wait(estimates, reserve):
    baseline = median(estimates)
    errors = sorted(abs(value-baseline) for value in estimates)
    spread = median(errors)
    cutoff = max(reserve,3*spread)
    stable = []
    for value in estimates:
        if abs(value-baseline)>cutoff:
            continue
        stable.append(value)
    estimate = fsum(stable)/len(stable) if stable else baseline
    return estimate, spread


def weight(row, request, cohort, policy, limits):
    reports = row['attributes'].get('load', [])
    if not isinstance(reports, list):
        return policy.baseline, 'BAD_DISPATCH_REPORTS'
    estimates = admissible_reports(reports, request, policy, limits)
    if len(estimates) < limits.minimum_reports:
        return policy.baseline, 'TOO_FEW_DISPATCH_REPORTS'
    reserve = row['attributes'].get('measurement_tolerance',1)
    if type(reserve) is not int or not 0<=reserve<=65:
        return policy.baseline,'BAD_MEASUREMENT_TOLERANCE'
    expected, spread = robust_wait(estimates,reserve)
    priority = 1 + .25 * (1 - min(1, expected/limits.deadline))
    factor = priority / (1 + limits.sensitivity*(expected+spread)/limits.max_report)
    return factor, 'LOAD_MEDIAN'
