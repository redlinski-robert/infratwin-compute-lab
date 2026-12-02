"""AUTO-GENERATED from contracts/schemas/compute_envelope.schema.json. DO NOT EDIT MANUALLY."""
from __future__ import annotations

from enum import Enum

CONTRACT_VERSION = '1.0.0'
SCHEMA_SHA256 = '85594ecb63bd5e0a6ddfae6eb3294f308142366850580844f5ee90979652cf70'


class DataPresenceState(str, Enum):
    VALUE = 'value'
    ZERO = 'zero'
    NULL = 'null'
    UNKNOWN = 'unknown'
    NOT_APPLICABLE = 'not_applicable'
    NOT_CALCULATED = 'not_calculated'
    DISABLED = 'disabled'
    INCOMPLETE = 'incomplete'
    LIMIT_REACHED = 'limit_reached'


class TriState(str, Enum):
    TRUE = 'TRUE'
    FALSE = 'FALSE'
    UNKNOWN = 'UNKNOWN'


class OperationKind(str, Enum):
    GRAPH_BUILD_AND_TRAVERSE = 'graph_build_and_traverse'
    FAILURE_PROPAGATION = 'failure_propagation'
    DES_EVENTS = 'des_events'
    SECURITY_SCENARIOS = 'security_scenarios'
    POPULATION_COHORTS = 'population_cohorts'
    RULE_AST_EVAL = 'rule_ast_eval'
    STATE_DEDUP = 'state_dedup'
    FULL_POC_SUITE = 'full_poc_suite'


class AvailabilityState(str, Enum):
    OPERATIONAL = 'OPERATIONAL'
    DEGRADED = 'DEGRADED'
    UNAVAILABLE = 'UNAVAILABLE'
    UNKNOWN = 'UNKNOWN'


class SecurityState(str, Enum):
    CLEAN = 'CLEAN'
    EXPOSED = 'EXPOSED'
    COMPROMISED = 'COMPROMISED'
    UNKNOWN = 'UNKNOWN'


class CompletenessStatus(str, Enum):
    COMPLETE = 'complete'
    INCOMPLETE = 'incomplete'
    LIMIT_REACHED = 'limit_reached'


RELATIONSHIP_TYPES: tuple[str, ...] = ('REQUIRES', 'HOSTED_ON', 'ROUTES_TO', 'CALLS_API', 'CONNECTS_TO', 'READS_FROM', 'WRITES_TO', 'READS_WRITES', 'AUTHENTICATES_VIA', 'FAILOVER_TO', 'REPLICATES_TO', 'MONITORED_BY', 'PROTECTED_BY', 'BACKED_UP_BY', 'BELONGS_TO_ZONE', 'OPTIONAL')
AST_OPERATORS: tuple[str, ...] = ('const', 'eq', 'neq', 'gt', 'gte', 'lt', 'lte', 'and', 'or', 'not', 'in', 'has_control', 'add', 'sub', 'mul', 'div')
RESULT_REQUIRED_FIELDS: tuple[str, ...] = ('contract_version', 'engine_version', 'execution_implementation_id', 'model_version', 'input_snapshot_id', 'rules_version', 'parameters', 'computation_method', 'limits', 'probabilistic_config', 'completeness_status', 'validation_info', 'summary', 'state_digest')
