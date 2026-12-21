using System.Text.Json;

namespace ServiceBusLite.Management;

public interface IRuleManager
{
    Task<RuleSet> GetAsync(EntityTarget target, CancellationToken cancellationToken);
    Task<RuleSet> CreateAsync(SaveRule request, CancellationToken cancellationToken);
    Task<RuleSet> UpdateAsync(SaveRule request, CancellationToken cancellationToken);
    Task<RuleSet> DeleteAsync(DeleteRule request, CancellationToken cancellationToken);
    RuleTrial Simulate(RuleDefinition rule, IReadOnlyDictionary<string, JsonElement> sample);
}

/// <summary>One draft rule evaluated in isolation. Changes are SET results on the routed copy.</summary>
public sealed record RuleTrial(bool Matched, IReadOnlyDictionary<string, PropertyValue> Changes);

/// <summary>An empty list matches nothing unless ImplicitMatchAll is true.</summary>
public sealed record RuleSet(EntityTarget Target, string Version, bool ConfigurationOwned, bool ImplicitMatchAll,
    IReadOnlyList<RuleDefinition> Rules, int MaxSqlLength, int MaxSqlExpressions);

/// <summary>Exactly one filter is required. Only SQL filters support an action.</summary>
public sealed record RuleDefinition(string Name, string? SqlFilter = null, string? SqlAction = null,
    CorrelationCriteria? Correlation = null);

public sealed record CorrelationCriteria(string? CorrelationId = null, string? ContentType = null,
    string? Subject = null, string? MessageId = null, string? ReplyTo = null, string? ReplyToSessionId = null,
    string? SessionId = null, string? To = null, IReadOnlyDictionary<string, PropertyValue>? ApplicationProperties = null);

public sealed record SaveRule(EntityTarget Target, string Version, RuleDefinition Rule);

/// <summary>Confirmation must exactly match the stored rule name, including case.</summary>
public sealed record DeleteRule(EntityTarget Target, string Version, string Name, string Confirmation);
