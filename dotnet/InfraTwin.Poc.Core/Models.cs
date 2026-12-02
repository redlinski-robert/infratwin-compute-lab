// Strongly-typed compute contract DTOs conforming to contracts/schemas/compute_envelope.schema.json.
#nullable enable
using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace InfraTwin.Poc.Core;

public sealed class ComputeEnvelope
{
    [JsonPropertyName("contract_version")] public string ContractVersion { get; set; } = "1.0.0";
    [JsonPropertyName("task_id")] public string TaskId { get; set; } = "";
    [JsonPropertyName("operation")] public string Operation { get; set; } = "";
    [JsonPropertyName("snapshot")] public SnapshotDto Snapshot { get; set; } = new();
    [JsonPropertyName("config")] public SimulationConfigDto Config { get; set; } = new();
    [JsonPropertyName("model")] public SimulationModelDto? Model { get; set; }
    [JsonPropertyName("initial_events")] public List<SimulationEventDto>? InitialEvents { get; set; }
    [JsonPropertyName("rules")] public List<TransitionRuleDto>? Rules { get; set; }
    [JsonPropertyName("populations")] public List<PopulationSpecDto>? Populations { get; set; }
    [JsonPropertyName("scenarios")] public List<ScenarioSpecDto>? Scenarios { get; set; }
    [JsonPropertyName("parameters")] public List<ParameterSpecDto>? Parameters { get; set; }
}

public sealed class SnapshotDto
{
    [JsonPropertyName("snapshot_id")] public string SnapshotId { get; set; } = "";
    [JsonPropertyName("model_version")] public string ModelVersion { get; set; } = "1.0.0";
    [JsonPropertyName("components")] public List<ComponentDto> Components { get; set; } = new();
    [JsonPropertyName("relationships")] public List<RelationshipDto> Relationships { get; set; } = new();
}

public sealed class OptionalNumericDto
{
    [JsonPropertyName("presence")] public string Presence { get; set; } = "unknown";
    [JsonPropertyName("decimal_value")] public string? DecimalValue { get; set; }
    [JsonPropertyName("unit")] public string? Unit { get; set; }
}

public sealed class ComponentStateDto
{
    [JsonPropertyName("availability")] public string Availability { get; set; } = "OPERATIONAL";
    [JsonPropertyName("security")] public string Security { get; set; } = "CLEAN";
    [JsonPropertyName("execution")] public string Execution { get; set; } = "RUNNING";
    [JsonPropertyName("connectivity")] public string Connectivity { get; set; } = "CONNECTED";
    [JsonPropertyName("capacity")] public string Capacity { get; set; } = "NORMAL";
    [JsonPropertyName("integrity")] public string Integrity { get; set; } = "INTACT";
    [JsonPropertyName("confidentiality")] public string Confidentiality { get; set; } = "PROTECTED";
    [JsonPropertyName("configuration")] public string Configuration { get; set; } = "VALID";
    [JsonPropertyName("control_enforcement")] public string ControlEnforcement { get; set; } = "ENFORCING";
}

public sealed class ComponentDto
{
    [JsonPropertyName("uid")] public string Uid { get; set; } = "";
    [JsonPropertyName("type_key")] public string TypeKey { get; set; } = "";
    [JsonPropertyName("failure_domain")] public string? FailureDomain { get; set; }
    [JsonPropertyName("exposed_public")] public bool ExposedPublic { get; set; }
    [JsonPropertyName("blocking_controls")] public List<string>? BlockingControls { get; set; }
    [JsonPropertyName("state")] public ComponentStateDto State { get; set; } = new();
    [JsonPropertyName("quantities")] public Dictionary<string, OptionalNumericDto>? Quantities { get; set; }
    [JsonPropertyName("properties")] public Dictionary<string, JsonElement>? Properties { get; set; }
}

public sealed class RelationshipDto
{
    [JsonPropertyName("id")] public string Id { get; set; } = "";
    [JsonPropertyName("source_uid")] public string SourceUid { get; set; } = "";
    [JsonPropertyName("target_uid")] public string TargetUid { get; set; } = "";
    [JsonPropertyName("type_key")] public string TypeKey { get; set; } = "";
    [JsonPropertyName("dependency_group")] public string? DependencyGroup { get; set; }
    [JsonPropertyName("dependency_op")] public string? DependencyOp { get; set; }
    [JsonPropertyName("k_required")] public int? KRequired { get; set; }
    [JsonPropertyName("propagates_availability")] public bool? PropagatesAvailability { get; set; }
    [JsonPropertyName("propagates_lateral")] public bool? PropagatesLateral { get; set; }
}

public sealed class LimitsDto
{
    [JsonPropertyName("max_steps")] public int MaxSteps { get; set; } = 500;
    [JsonPropertyName("max_events")] public int MaxEvents { get; set; } = 100000;
    [JsonPropertyName("max_depth")] public int MaxDepth { get; set; } = 12;
    [JsonPropertyName("max_paths")] public int MaxPaths { get; set; } = 500;
    [JsonPropertyName("max_cohorts")] public int MaxCohorts { get; set; } = 50000;
    [JsonPropertyName("time_limit_ms")] public int TimeLimitMs { get; set; } = 60000;
}

public sealed class SimulationConfigDto
{
    [JsonPropertyName("mode")] public string Mode { get; set; } = "STATIC";
    [JsonPropertyName("unknown_data_policy")] public string UnknownDataPolicy { get; set; } = "CONSERVATIVE_INDETERMINATE";
    [JsonPropertyName("conflict_policy")] public string ConflictPolicy { get; set; } = "MOST_SEVERE_WINS";
    [JsonPropertyName("probabilistic_config")] public Dictionary<string, object?>? ProbabilisticConfig { get; set; }
    [JsonPropertyName("limits")] public LimitsDto Limits { get; set; } = new();
}

public sealed class SimulationModelDto
{
    [JsonPropertyName("model_id")] public string ModelId { get; set; } = "";
    [JsonPropertyName("version")] public string Version { get; set; } = "1.0.0";
    [JsonPropertyName("method")] public string Method { get; set; } = "deterministic";
}

public sealed class SimulationEventDto
{
    [JsonPropertyName("event_id")] public string EventId { get; set; } = "";
    [JsonPropertyName("event_type")] public string EventType { get; set; } = "";
    [JsonPropertyName("target_uid")] public string TargetUid { get; set; } = "";
    [JsonPropertyName("source_uid")] public string? SourceUid { get; set; }
    [JsonPropertyName("rule_id")] public string? RuleId { get; set; }
    [JsonPropertyName("occurred_at_ms")] public long OccurredAtMs { get; set; }
    [JsonPropertyName("delay_ms")] public long DelayMs { get; set; }
    [JsonPropertyName("duration_ms")] public long? DurationMs { get; set; }
    [JsonPropertyName("priority")] public int Priority { get; set; }
    [JsonPropertyName("internal_kind")] public string InternalKind { get; set; } = "domain";
    [JsonPropertyName("cancelled")] public bool Cancelled { get; set; }
}

public sealed class ConditionExprDto
{
    [JsonPropertyName("op")] public string Op { get; set; } = "";
    [JsonPropertyName("path")] public string? Path { get; set; }
    [JsonPropertyName("value")] public JsonElement? Value { get; set; }
    [JsonPropertyName("left")] public ConditionExprDto? Left { get; set; }
    [JsonPropertyName("right")] public ConditionExprDto? Right { get; set; }
    [JsonPropertyName("args")] public List<ConditionExprDto>? Args { get; set; }
}

public sealed class EffectSpecDto
{
    [JsonPropertyName("dimension")] public string Dimension { get; set; } = "";
    [JsonPropertyName("value")] public string Value { get; set; } = "";
    [JsonPropertyName("delay_ms")] public long DelayMs { get; set; }
    [JsonPropertyName("emit_event_type")] public string? EmitEventType { get; set; }
}

public sealed class TransitionRuleDto
{
    [JsonPropertyName("rule_id")] public string RuleId { get; set; } = "";
    [JsonPropertyName("version")] public string Version { get; set; } = "1.0.0";
    [JsonPropertyName("event_type")] public string EventType { get; set; } = "";
    [JsonPropertyName("target_type_key")] public string? TargetTypeKey { get; set; }
    [JsonPropertyName("priority")] public int Priority { get; set; }
    [JsonPropertyName("condition")] public ConditionExprDto Condition { get; set; } = new();
    [JsonPropertyName("effects")] public List<EffectSpecDto> Effects { get; set; } = new();
}

public sealed class CohortDto
{
    [JsonPropertyName("cohort_id")] public string CohortId { get; set; } = "";
    [JsonPropertyName("profile_id")] public string ProfileId { get; set; } = "";
    [JsonPropertyName("size")] public long Size { get; set; }
    [JsonPropertyName("state")] public string State { get; set; } = "ACTIVE";
    [JsonPropertyName("retry_count")] public int RetryCount { get; set; }
    [JsonPropertyName("wait_ms")] public long WaitMs { get; set; }
}

public sealed class SplitRatioDto
{
    [JsonPropertyName("next_state")] public string NextState { get; set; } = "";
    [JsonPropertyName("ratio_decimal")] public string RatioDecimal { get; set; } = "0";
    [JsonPropertyName("delta_retry")] public int DeltaRetry { get; set; }
    [JsonPropertyName("delta_wait_ms")] public long DeltaWaitMs { get; set; }
}

public sealed class PopulationSpecDto
{
    [JsonPropertyName("population_id")] public string PopulationId { get; set; } = "";
    [JsonPropertyName("total_count")] public long TotalCount { get; set; }
    [JsonPropertyName("cohorts")] public List<CohortDto> Cohorts { get; set; } = new();
    [JsonPropertyName("steps")] public int Steps { get; set; }
    [JsonPropertyName("split_ratios")] public List<SplitRatioDto> SplitRatios { get; set; } = new();
    [JsonPropertyName("enable_merge")] public bool EnableMerge { get; set; } = true;
}

public sealed class ScenarioSpecDto
{
    [JsonPropertyName("scenario_id")] public string ScenarioId { get; set; } = "";
    [JsonPropertyName("kind")] public string Kind { get; set; } = "";
    [JsonPropertyName("entry_uids")] public List<string> EntryUids { get; set; } = new();
    [JsonPropertyName("target_uids")] public List<string>? TargetUids { get; set; }
    [JsonPropertyName("required_control")] public string? RequiredControl { get; set; }
}

public sealed class ParameterSpecDto
{
    [JsonPropertyName("name")] public string Name { get; set; } = "";
    [JsonPropertyName("value")] public OptionalNumericDto Value { get; set; } = new();
}

public sealed class ComputeResultDto
{
    [JsonPropertyName("contract_version")] public string ContractVersion { get; set; } = "1.0.0";
    [JsonPropertyName("engine_version")] public string EngineVersion { get; set; } = "1.0.0-poc";
    [JsonPropertyName("execution_implementation_id")] public string ExecutionImplementationId { get; set; } = "dotnet-10-poc";
    [JsonPropertyName("model_version")] public string ModelVersion { get; set; } = "1.0.0";
    [JsonPropertyName("input_snapshot_id")] public string InputSnapshotId { get; set; } = "";
    [JsonPropertyName("rules_version")] public string RulesVersion { get; set; } = "1.0.0";
    [JsonPropertyName("parameters")] public Dictionary<string, object?> Parameters { get; set; } = new();
    [JsonPropertyName("computation_method")] public string ComputationMethod { get; set; } = "";
    [JsonPropertyName("limits")] public LimitsDto Limits { get; set; } = new();
    [JsonPropertyName("probabilistic_config")] public Dictionary<string, object?> ProbabilisticConfig { get; set; } = new();
    [JsonPropertyName("completeness_status")] public string CompletenessStatus { get; set; } = "complete";
    [JsonPropertyName("validation_info")] public Dictionary<string, object?> ValidationInfo { get; set; } = new();
    [JsonPropertyName("state_digest")] public string StateDigest { get; set; } = "";
    [JsonPropertyName("summary")] public Dictionary<string, object?> Summary { get; set; } = new();
    [JsonPropertyName("trace")] public List<object> Trace { get; set; } = new();
    [JsonPropertyName("errors")] public List<object> Errors { get; set; } = new();
}
