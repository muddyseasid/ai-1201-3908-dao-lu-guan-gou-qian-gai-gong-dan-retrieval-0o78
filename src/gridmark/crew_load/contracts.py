from dataclasses import dataclass, field
from typing import Mapping

from ..model import ContractError, integer, mapping, number


@dataclass(frozen=True)
class SignalPolicy:
    baseline: float
    history: int
    source: Mapping = field(default_factory=dict)
    routing: Mapping = field(default_factory=dict)

    @classmethod
    def parse(cls, policy):
        settings = mapping(policy.get('signal', {}), 'signal')
        return cls(number(settings.get('baseline', .72), 'baseline', .01, 2),
                   integer(settings.get('history', 43200), 'history', 1, 604800), settings,
                   mapping(policy.get('routing', {}), 'routing'))


@dataclass(frozen=True)
class Cohort:
    lane: str = 'standard'
    experiment: str = ''
    reason: str = 'DEFAULT_ROUTE'
    bucket: int | None = None
    samples: int = 0
    failed: int = 0
    error_rate: float | None = None
    window_seconds: int = 0
    excluded: int = 0
    attributable: bool = True
    implicated: tuple = ()


@dataclass(frozen=True)
class RoutingPolicy:
    window_seconds: int = 900
    min_samples: int = 10
    error_threshold: float = .10
    recovery_threshold: float = .05

    @classmethod
    def parse(cls, policy):
        settings = mapping(policy.get('routing', {}), 'routing')
        burst = cls(
            integer(settings.get('window_seconds', 900), 'routing window_seconds', 1, 604800),
            integer(settings.get('min_samples', 10), 'routing min_samples', 1, 10000),
            number(settings.get('error_threshold', .10), 'routing error_threshold', 0, 1),
            number(settings.get('recovery_threshold', .05), 'routing recovery_threshold', 0, 1),
        )
        if burst.recovery_threshold > burst.error_threshold:
            raise ContractError('ROUTING_THRESHOLD_ORDER')
        return burst


def observation_value(entry, *, at, history, key='value', maximum=1.0):
    if not isinstance(entry, dict):
        return None, 'MALFORMED_SIGNAL'
    seen = entry.get('observed_at')
    if type(seen) is not int or seen < 0:
        return None, 'BAD_OBSERVATION_TIME'
    if seen > at:
        return None, 'FUTURE_SIGNAL'
    if at - seen > history:
        return None, 'EXPIRED_SIGNAL'
    try:
        value = number(entry.get(key), key, 0, maximum)
    except ContractError:
        return None, 'INVALID_VALUE'
    return value, 'CURRENT'


@dataclass(frozen=True)
class WeightSummary:
    origins: Mapping
    count: int
    fallback: int
    zero: int
    mass: float

    @classmethod
    def result(cls, origins, adjusted):
        from math import fsum
        real_sources = {'CALIBRATED_PROOF', 'TIME_DECAY', 'LOAD_MEDIAN', 'FEATURE_V1', 'FEATURE_V2', 'ASSIGNED_LANE'}
        flags = frozenset({'LANE_MISMATCH', 'NOT_EXPERIMENT_SPECIFIC'})
        degraded = sum(count for code, count in origins.items() if code not in real_sources and code not in flags)
        return cls(dict(origins), len(adjusted), degraded, sum(hit.signal == 0 for hit in adjusted),
                   round(fsum(hit.signal for hit in adjusted), 7))
