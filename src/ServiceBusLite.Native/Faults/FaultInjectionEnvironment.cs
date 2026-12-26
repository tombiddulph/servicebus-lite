using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;
using ServiceBusLite.Management;

namespace ServiceBusLite.Native.Faults;

internal static class FaultInjectionEnvironment
{
    public const string EnabledVariable = "SERVICEBUSLITE_FAULT_INJECTION_ENABLED";
    public const string RulesJsonVariable = "SERVICEBUSLITE_FAULT_RULES_JSON";
    public const string RulesPathVariable = "SERVICEBUSLITE_FAULT_RULES_PATH";
    public const string SeedVariable = "SERVICEBUSLITE_FAULT_SEED";
    private const int MaxConfigurationBytes = 1024 * 1024;

    internal static FaultInjectionOptions? Load(Func<string, string?> getEnvironment)
    {
        ArgumentNullException.ThrowIfNull(getEnvironment);
        bool enabled = false;
        if (getEnvironment(EnabledVariable) is { } rawEnabled &&
            (!bool.TryParse(rawEnabled, out enabled)))
        {
            throw new InvalidOperationException($"Set {EnabledVariable} to true or false.");
        }

        string? rulesJson = getEnvironment(RulesJsonVariable);
        string? rulesPath = getEnvironment(RulesPathVariable);
        string? rawSeed = getEnvironment(SeedVariable);
        if (!enabled)
        {
            if (rulesJson is not null || rulesPath is not null)
            {
                throw new InvalidOperationException(
                    $"{RulesJsonVariable} and {RulesPathVariable} require {EnabledVariable}=true.");
            }

            if (rawSeed is not null)
            {
                throw new InvalidOperationException($"{SeedVariable} requires {EnabledVariable}=true.");
            }

            return null;
        }

        int? seed = null;
        if (rawSeed is not null)
        {
            if (!int.TryParse(rawSeed, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out int parsed))
            {
                throw new InvalidOperationException($"{SeedVariable} must be a 32-bit integer.");
            }

            seed = parsed;
        }

        if (rulesJson is not null && rulesPath is not null)
        {
            throw new InvalidOperationException(
                $"Set either {RulesJsonVariable} or {RulesPathVariable}, not both.");
        }

        string? source = rulesJson;
        if (rulesPath is not null)
        {
            try
            {
                var info = new FileInfo(rulesPath);
                if (!info.Exists || info.Length > MaxConfigurationBytes)
                {
                    throw new InvalidOperationException(
                        $"{RulesPathVariable} must identify a readable fault rules JSON file of at most 1 MiB.");
                }

                source = File.ReadAllText(rulesPath);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or ArgumentException)
            {
                throw new InvalidOperationException(
                    $"{RulesPathVariable} must identify a readable fault rules JSON file of at most 1 MiB.", ex);
            }
        }

        SaveFaultRule[] rules = [];
        if (source is not null)
        {
            try
            {
                string trimmed = source.TrimStart();
                if (trimmed.StartsWith('['))
                {
                    rules = JsonSerializer.Deserialize(source, FaultInjectionJsonContext.Default.SaveFaultRuleArray)
                        ?? throw new JsonException("The rules array is null.");
                }
                else
                {
                    FaultRuleFile file = JsonSerializer.Deserialize(
                        source, FaultInjectionJsonContext.Default.FaultRuleFile)
                        ?? throw new JsonException("The fault rule file is null.");
                    rules = file.Rules ?? [];
                    seed ??= file.Seed;
                }
            }
            catch (JsonException ex)
            {
                throw new InvalidOperationException(
                    $"Fault rule configuration must be valid JSON matching the fault rule schema: {ex.Message}");
            }
        }

        var ids = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (SaveFaultRule rule in rules)
        {
            try
            {
                FaultRuleValidation.Validate(rule);
            }
            catch (ArgumentException ex)
            {
                throw new InvalidOperationException($"Invalid fault rule configuration: {ex.Message}", ex);
            }

            if (!string.IsNullOrEmpty(rule.Id) && !ids.Add(rule.Id))
            {
                throw new InvalidOperationException($"Invalid fault rule configuration: duplicate rule id '{rule.Id}'.");
            }
        }

        return new FaultInjectionOptions
        {
            Enabled = true,
            Seed = seed ?? 1,
            Rules = rules,
        };
    }

    internal sealed record FaultRuleFile(int? Seed = null, SaveFaultRule[]? Rules = null);
}

[JsonSourceGenerationOptions(JsonSerializerDefaults.Web,
    RespectNullableAnnotations = true,
    RespectRequiredConstructorParameters = true,
    AllowDuplicateProperties = false,
    UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow,
    UseStringEnumConverter = true,
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
[JsonSerializable(typeof(SaveFaultRule))]
[JsonSerializable(typeof(SaveFaultRule[]))]
[JsonSerializable(typeof(FaultInjectionEnvironment.FaultRuleFile))]
internal sealed partial class FaultInjectionJsonContext : JsonSerializerContext;
