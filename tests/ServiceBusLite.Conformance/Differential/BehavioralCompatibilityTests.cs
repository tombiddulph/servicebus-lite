using Xunit;

namespace ServiceBusLite.Conformance.Differential;

[Collection("differential-conformance")]
public sealed class BehavioralCompatibilityTests
{
    [Fact]
    public void Normalization_ignores_order_but_preserves_counts_destinations_and_errors()
    {
        string[] baseline =
        [
            "queue-message:a",
            "queue-message:a",
            "queue-count:2",
            "error:MessageLockLost",
        ];
        var canonical = BehavioralCompatibilityScenarios.Normalize(baseline);
        Assert.Equal(canonical, BehavioralCompatibilityScenarios.Normalize(baseline.Reverse()));
        Assert.NotEqual(
            canonical,
            BehavioralCompatibilityScenarios.Normalize([
                "queue-message:a",
                "queue-count:1",
                "error:MessageLockLost",
            ])
        );
        Assert.NotEqual(
            canonical,
            BehavioralCompatibilityScenarios.Normalize([
                "dlq-message:a",
                "queue-message:a",
                "queue-count:2",
                "error:MessageLockLost",
            ])
        );
        Assert.NotEqual(
            canonical,
            BehavioralCompatibilityScenarios.Normalize([
                "queue-message:a",
                "queue-message:a",
                "queue-count:2",
                "error:MessageNotFound",
            ])
        );
    }

    [Theory]
    [InlineData("SqlTypes")]
    [InlineData("Forwarding")]
    [InlineData("Settlement")]
    [InlineData("SessionOwnership")]
    [InlineData("Duplicates")]
    [InlineData("ScheduledExpiry")]
    [Trait("Category", "BehavioralCompatibility")]
    [Trait("Target", "Local")]
    public async Task Local_stores_produce_expected_normalized_observations(string scenario)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var memory = await RunLocalAsync(scenario, false, timeout.Token);
        var sqlite = await RunLocalAsync(scenario, true, timeout.Token);
        Assert.Equal(Expected(scenario), memory);
        Assert.Equal(memory, sqlite);
    }

    [ReferenceConformanceFact]
    [Trait("Category", "BehavioralCompatibility")]
    [Trait("Target", "Reference")]
    public Task Sql_types_against_reference() => CompareAsync("SqlTypes");

    [ReferenceConformanceFact]
    [Trait("Category", "BehavioralCompatibility")]
    [Trait("Target", "Reference")]
    public Task Dead_letter_forwarding_against_reference() => CompareAsync("Forwarding");

    [ReferenceConformanceFact]
    [Trait("Category", "BehavioralCompatibility")]
    [Trait("Target", "Reference")]
    public Task Settlement_against_reference() => CompareAsync("Settlement");

    [ReferenceConformanceFact]
    [Trait("Category", "BehavioralCompatibility")]
    [Trait("Target", "Reference")]
    public Task Session_ownership_against_reference() => CompareAsync("SessionOwnership");

    [ReferenceConformanceFact]
    [Trait("Category", "BehavioralCompatibility")]
    [Trait("Target", "Reference")]
    public Task Duplicate_detection_against_reference() => CompareAsync("Duplicates");

    [ReferenceConformanceFact]
    [Trait("Category", "BehavioralCompatibility")]
    [Trait("Target", "Reference")]
    public Task Scheduled_expiry_against_reference() => CompareAsync("ScheduledExpiry");

    private static Task CompareAsync(string scenario) =>
        ReferenceScenarioRunner.RunAsync(scenario, async (reference, ct) =>
        {
            var local = await RunLocalAsync(scenario, false, ct);
            Assert.Equal(Expected(scenario), local);
            var actual = await BehavioralCompatibilityScenarios.RunAsync(scenario, reference, ct);
            Assert.Equal(local, actual);
        });

    private static async Task<string[]> RunLocalAsync(
        string scenario,
        bool durable,
        CancellationToken ct
    )
    {
        await using var target = await DifferentialTarget.StartLocalAsync(durable, ct);
        return await BehavioralCompatibilityScenarios.RunAsync(scenario, target, ct);
    }

    private static readonly Dictionary<string, string[]> Expectations = new()
    {
        ["SqlTypes"] =
        [
            "filtered-message:integer-match",
            "filtered-message:long-match",
            "filtered-count:2",
        ],
        ["Forwarding"] =
        [
            "source-received:True",
            "source-settlement:dead-lettered",
            "sink-message:poison",
            "sink-count:1",
            "source-dlq-count:0",
        ],
        ["Settlement"] =
        [
            "first:True",
            "redelivered:True",
            "same-sequence:True",
            "new-lock:True",
            "delivery-count:2",
            "settlement:completed",
            "repeat-settlement:MessageLockLost",
            "remaining-count:0",
        ],
        ["SessionOwnership"] =
        [
            "competing-owner:SessionCannotBeLocked",
            "owner-received:session-message",
            "owner-settlement:completed",
        ],
        ["Duplicates"] = ["queue-message:first", "queue-message:distinct", "queue-count:2"],
        ["ScheduledExpiry"] =
        [
            "before-due:none",
            "dlq-before-due:none",
            "active-count:0",
            "dlq-message:expires",
            "dlq-count:1",
        ],
    };

    private static string[] Expected(string scenario) =>
        [.. Expectations[scenario].Order(StringComparer.Ordinal)];
}
