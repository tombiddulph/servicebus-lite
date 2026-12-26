using ServiceBusLite.Management;
using Xunit;
using static ServiceBusLite.Management.FaultOperation;
using static ServiceBusLite.Management.FaultType;

namespace ServiceBusLite.Tests.Diagnostics;

public sealed class FaultRuleValidationTests
{
    [Theory]
    [InlineData(null, null)]
    [InlineData("", null)]
    [InlineData("  * ", null)]
    [InlineData(" * ", null)]
    [InlineData(" Orders ", "orders")]
    [InlineData("/events/Subscriptions/all/", "events/subscriptions/all")]
    public void Entity_paths_are_wildcard_normalized_or_case_insensitive(string? input, string? expected) =>
        Assert.Equal(expected, FaultRuleValidation.NormalizeEntityPath(input));

    [Fact]
    public void Rules_validate_probability_triggers_latency_and_time_windows()
    {
        FaultRuleValidation.Validate(new SaveFaultRule(null, "*", Any, ServerBusy));
        FaultRuleValidation.Validate(new SaveFaultRule("id-1", "Orders", Send, Latency,
            Probability: 0.5, MaxTriggers: 1, DelayMilliseconds: 30_000));
        Assert.Throws<ArgumentException>(() => FaultRuleValidation.Validate(
            new SaveFaultRule(null, null, Send, ServerBusy, Probability: double.NaN)));
        Assert.Throws<ArgumentException>(() => FaultRuleValidation.Validate(
            new SaveFaultRule(null, null, Send, ServerBusy, Probability: 1.01)));
        Assert.Throws<ArgumentException>(() => FaultRuleValidation.Validate(
            new SaveFaultRule(null, null, Send, ServerBusy, MaxTriggers: 0)));
        Assert.Throws<ArgumentException>(() => FaultRuleValidation.Validate(
            new SaveFaultRule(null, null, Send, Latency, DelayMilliseconds: 0)));
        Assert.Throws<ArgumentException>(() => FaultRuleValidation.Validate(
            new SaveFaultRule(null, null, Send, Latency, DelayMilliseconds: 30_001)));
        Assert.Throws<ArgumentException>(() => FaultRuleValidation.Validate(
            new SaveFaultRule(null, null, Send, ServerBusy, DelayMilliseconds: 1)));
        DateTimeOffset start = new(2030, 1, 1, 0, 0, 0, TimeSpan.Zero);
        Assert.Throws<ArgumentException>(() => FaultRuleValidation.Validate(
            new SaveFaultRule(null, null, Send, ServerBusy, ActiveFromUtc: start, ActiveUntilUtc: start)));
        Assert.Throws<ArgumentException>(() => FaultRuleValidation.Validate(
            new SaveFaultRule(null, "orders/bad?path", Send, ServerBusy)));
    }

    [Fact]
    public void Lock_lost_faults_only_apply_to_settle_or_renew_lock()
    {
        foreach (FaultType type in new[] { MessageLockLost, SessionLockLost })
        {
            foreach (FaultOperation operation in new[] { Any, Settle, RenewLock })
            {
                FaultRuleValidation.Validate(new SaveFaultRule(null, null, operation, type));
            }

            foreach (FaultOperation operation in new[] { Send, Receive, ServiceBusLite.Management.FaultOperation.Management })
            {
                Assert.Throws<ArgumentException>(() => FaultRuleValidation.Validate(
                    new SaveFaultRule(null, null, operation, type)));
            }
        }
    }

    [Fact]
    public void Rule_ids_and_labels_are_bounded_and_stable()
    {
        FaultRuleValidation.ValidateId("send-busy");
        FaultRuleValidation.ValidateId("x".PadRight(64, 'x'));
        Assert.Throws<ArgumentException>(() => FaultRuleValidation.ValidateId("has space"));
        Assert.Throws<ArgumentException>(() => FaultRuleValidation.ValidateId("x".PadRight(65, 'x')));
        Assert.Throws<ArgumentException>(() => FaultRuleValidation.ValidateId("path/id"));
        Assert.Equal("server_busy", FaultRuleValidation.TypeLabel(ServerBusy));
        Assert.Equal("renew_lock", FaultRuleValidation.OperationLabel(RenewLock));
    }
}
