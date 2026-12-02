// AUTO-GENERATED from contracts/schemas/compute_envelope.schema.json. DO NOT EDIT MANUALLY.
export const CONTRACT_VERSION = "1.0.0";
export const SCHEMA_SHA256 = "85594ecb63bd5e0a6ddfae6eb3294f308142366850580844f5ee90979652cf70";

export type DataPresenceState = "value" | "zero" | "null" | "unknown" | "not_applicable" | "not_calculated" | "disabled" | "incomplete" | "limit_reached";
export type TriState = "TRUE" | "FALSE" | "UNKNOWN";
export type OperationKind = "graph_build_and_traverse" | "failure_propagation" | "des_events" | "security_scenarios" | "population_cohorts" | "rule_ast_eval" | "state_dedup" | "full_poc_suite";
export type RelationshipType = "REQUIRES" | "HOSTED_ON" | "ROUTES_TO" | "CALLS_API" | "CONNECTS_TO" | "READS_FROM" | "WRITES_TO" | "READS_WRITES" | "AUTHENTICATES_VIA" | "FAILOVER_TO" | "REPLICATES_TO" | "MONITORED_BY" | "PROTECTED_BY" | "BACKED_UP_BY" | "BELONGS_TO_ZONE" | "OPTIONAL";
export type AvailabilityState = "OPERATIONAL" | "DEGRADED" | "UNAVAILABLE" | "UNKNOWN";
export type SecurityState = "CLEAN" | "EXPOSED" | "COMPROMISED" | "UNKNOWN";
export type AstOperator = "const" | "eq" | "neq" | "gt" | "gte" | "lt" | "lte" | "and" | "or" | "not" | "in" | "has_control" | "add" | "sub" | "mul" | "div";
export type CompletenessStatus = "complete" | "incomplete" | "limit_reached";

export interface OptionalNumericValue {
  presence: DataPresenceState;
  decimal_value?: string | null;
  unit?: string | null;
}

export interface ResultVersioningMetadata {
  contract_version: typeof CONTRACT_VERSION;
  engine_version: string;
  execution_implementation_id: string;
  model_version: string;
  input_snapshot_id: string;
  rules_version: string;
  parameters: Record<string, unknown>;
  computation_method: string;
  limits: Record<string, number>;
  probabilistic_config: Record<string, unknown>;
  completeness_status: CompletenessStatus;
  validation_info: Record<string, unknown>;
}
