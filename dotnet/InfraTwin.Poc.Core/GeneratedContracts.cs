// AUTO-GENERATED from contracts/schemas/compute_envelope.schema.json. DO NOT EDIT MANUALLY.
#nullable enable
using System;
using System.Collections.Generic;

namespace InfraTwin.Poc.Core;

public static class CanonicalContracts
{
    public const string ContractVersion = "1.0.0";
    public const string SchemaSha256 = "85594ecb63bd5e0a6ddfae6eb3294f308142366850580844f5ee90979652cf70";

    public static readonly string[] DataPresenceStates = new[] { "value", "zero", "null", "unknown", "not_applicable", "not_calculated", "disabled", "incomplete", "limit_reached" };
    public static readonly string[] TriStates = new[] { "TRUE", "FALSE", "UNKNOWN" };
    public static readonly string[] Operations = new[] { "graph_build_and_traverse", "failure_propagation", "des_events", "security_scenarios", "population_cohorts", "rule_ast_eval", "state_dedup", "full_poc_suite" };
    public static readonly string[] RelationshipTypes = new[] { "REQUIRES", "HOSTED_ON", "ROUTES_TO", "CALLS_API", "CONNECTS_TO", "READS_FROM", "WRITES_TO", "READS_WRITES", "AUTHENTICATES_VIA", "FAILOVER_TO", "REPLICATES_TO", "MONITORED_BY", "PROTECTED_BY", "BACKED_UP_BY", "BELONGS_TO_ZONE", "OPTIONAL" };
    public static readonly string[] AvailabilityStates = new[] { "OPERATIONAL", "DEGRADED", "UNAVAILABLE", "UNKNOWN" };
    public static readonly string[] SecurityStates = new[] { "CLEAN", "EXPOSED", "COMPROMISED", "UNKNOWN" };
    public static readonly string[] AstOperators = new[] { "const", "eq", "neq", "gt", "gte", "lt", "lte", "and", "or", "not", "in", "has_control", "add", "sub", "mul", "div" };
    public static readonly string[] CompletenessStatuses = new[] { "complete", "incomplete", "limit_reached" };
    public static readonly string[] ResultRequiredFields = new[] { "contract_version", "engine_version", "execution_implementation_id", "model_version", "input_snapshot_id", "rules_version", "parameters", "computation_method", "limits", "probabilistic_config", "completeness_status", "validation_info", "summary", "state_digest" };
}
