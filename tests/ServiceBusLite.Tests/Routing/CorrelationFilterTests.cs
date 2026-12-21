using ServiceBusLite.Broker.Routing;
using Xunit;

namespace ServiceBusLite.Tests.Routing;

public sealed class CorrelationFilterTests
{
    [Theory]
    [InlineData(nameof(CorrelationFilter.CorrelationId), "correlation-id")]
    [InlineData(nameof(CorrelationFilter.MessageId), "message-id")]
    [InlineData(nameof(CorrelationFilter.To), "to")]
    [InlineData(nameof(CorrelationFilter.ReplyTo), "reply-to")]
    [InlineData(nameof(CorrelationFilter.Subject), "subject")]
    [InlineData(nameof(CorrelationFilter.SessionId), "session-id")]
    [InlineData(nameof(CorrelationFilter.ReplyToSessionId), "reply-to-session-id")]
    [InlineData(nameof(CorrelationFilter.ContentType), "content-type")]
    public void Matches_each_system_correlation_field(string field, string value)
    {
        var filter = new CorrelationFilter();
        typeof(CorrelationFilter).GetProperty(field)!.SetValue(filter, value);

        Assert.True(filter.Matches(
            new Dictionary<string, object?> { [field] = value },
            new Dictionary<string, object?>()));
        Assert.False(filter.Matches(
            new Dictionary<string, object?> { [field] = "different" },
            new Dictionary<string, object?>()));
    }

    [Fact]
    public void Label_is_an_alias_for_subject()
    {
        var filter = new CorrelationFilter { Label = "notice" };

        Assert.Equal("notice", filter.Subject);
        Assert.True(filter.Matches(
            new Dictionary<string, object?> { [nameof(CorrelationFilter.Subject)] = "notice" },
            new Dictionary<string, object?>()));
    }

    [Fact]
    public void Matches_application_properties_by_key_and_value()
    {
        var filter = new CorrelationFilter
        {
            ApplicationProperties = new Dictionary<string, object?> { ["region"] = "west", ["attempt"] = 2 }
        };

        Assert.True(filter.Matches(
            new Dictionary<string, object?>(),
            new Dictionary<string, object?> { ["region"] = "west", ["attempt"] = 2 }));
        Assert.False(filter.Matches(
            new Dictionary<string, object?>(),
            new Dictionary<string, object?> { ["region"] = "west", ["attempt"] = 3 }));
        Assert.False(filter.Matches(
            new Dictionary<string, object?>(),
            new Dictionary<string, object?> { ["region"] = "west" }));
    }

    [Fact]
    public void Matches_binary_application_properties_by_value()
    {
        var filter = new CorrelationFilter
        {
            ApplicationProperties = new Dictionary<string, object?> { ["payload"] = new byte[] { 1, 2, 3 } }
        };

        Assert.True(filter.Matches(
            new Dictionary<string, object?>(),
            new Dictionary<string, object?> { ["payload"] = new byte[] { 1, 2, 3 } }));
        Assert.False(filter.Matches(
            new Dictionary<string, object?>(),
            new Dictionary<string, object?> { ["payload"] = new byte[] { 1, 2, 4 } }));
    }
}
