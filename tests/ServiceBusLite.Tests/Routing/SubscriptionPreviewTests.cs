using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Filters;
using ServiceBusLite.Broker.Routing;
using Xunit;

namespace ServiceBusLite.Tests.Routing;

public sealed class SubscriptionPreviewTests
{
    private static readonly IReadOnlyList<SubscriptionConfiguration> Subscriptions =
        ConfigJsonParser
            .Parse(
                """
                {"UserConfig":{"Namespaces":[{"Name":"ns","Topics":[{"Name":"events","Subscriptions":[
                  {"Name":"all"},
                  {"Name":"west","Rules":[
                    {"Name":"western","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"region = 'west'"},
                      "Action":{"SqlExpression":"SET routed = 'yes'"}}}
                  ]},
                  {"Name":"alerts","Rules":[
                    {"Name":"notice","Properties":{"FilterType":"Correlation",
                      "CorrelationFilter":{"Label":"notice","Properties":{"region":"west"}}}}
                  ]}
                ]}]}]}}
                """
            )
            .Topics[0]
            .Subscriptions;

    private static readonly Dictionary<string, object?> SystemProperties = new()
    {
        ["Subject"] = "notice",
    };

    [Fact]
    public void Optional_explanation_is_the_evaluation_used_for_routing()
    {
        var subscription = Subscriptions[1] with
        {
            Rules = [new("test", new SqlRuleFilter("region = 'west' AND priority = 'High'"), null)],
        };
        var properties = new Dictionary<string, object?>
        {
            ["region"] = "west",
            ["priority"] = "high",
        };
        SubscriptionPreview preview = SubscriptionRouter.Preview(
            subscription,
            SystemProperties,
            properties,
            explain: true
        );
        IReadOnlyList<RoutedMessage> delivered = SubscriptionRouter
            .FromConfiguration(subscription)
            .Route(SystemProperties, properties);

        Assert.Equal(delivered.Count, preview.CopyCount);
        var rule = Assert.Single(preview.Rules);
        Assert.False(rule.Matched);
        Assert.False(rule.Explanation!.Result);
        Assert.Collection(
            rule.Explanation.Comparisons,
            comparison => Assert.True(comparison.Result),
            comparison => Assert.False(comparison.Result)
        );
        Assert.Null(
            Assert
                .Single(
                    SubscriptionRouter.Preview(subscription, SystemProperties, properties).Rules
                )
                .Explanation
        );
        Assert.Equal("high", properties["priority"]);
    }

    [Fact]
    public void West_sample_changes_only_west_and_leaves_the_source_message_and_sequence_untouched()
    {
        using var queue = new MessageQueue("events");
        long sequence = queue.Enqueue(new Message { UserProperties = { ["region"] = "west" } });
        var properties = Assert.Single(queue.Peek()).UserProperties;

        var all = PreviewAndCompare(Subscriptions[0], properties);
        var west = PreviewAndCompare(Subscriptions[1], properties);

        Assert.Equal("all", all.SubscriptionName);
        var defaultRule = Assert.Single(all.Rules);
        Assert.True(defaultRule.IsImplicitDefault);
        Assert.Equal(Rule.DefaultName, defaultRule.Name);
        Assert.Empty(defaultRule.Changes);
        Assert.False(Assert.Single(all.Copies).ApplicationProperties.ContainsKey("routed"));
        Assert.Equal("west", west.SubscriptionName);
        var western = Assert.Single(west.Rules);
        Assert.Equal("western", western.Name);
        Assert.False(western.IsImplicitDefault);
        Assert.True(western.HasAction);
        Assert.Equal(
            new ApplicationPropertyChange("routed", false, null, "yes"),
            Assert.Single(western.Changes)
        );
        Assert.Equal("yes", Assert.Single(west.Copies).ApplicationProperties["routed"]);
        Assert.Single(properties);
        Assert.Equal("west", Assert.Single(Assert.Single(queue.Peek()).UserProperties).Value);
        Assert.Equal(sequence + 1, queue.Enqueue(new Message()));
    }

    [Fact]
    public void Overlapping_sql_and_correlation_share_one_copy_and_actions_have_independent_typed_changes()
    {
        var candidate = Subscriptions[2] with
        {
            Rules =
            [
                new("first", new SqlRuleFilter("1=1"), "SET tag = TRUE; SET added = missing"),
                Subscriptions[2].Rules[0],
                new(
                    "second",
                    new SqlRuleFilter("tag IS NULL"),
                    "SET tag = sys.Subject; SET old = NULL"
                ),
                new("also", new SqlRuleFilter("region LIKE 'we%'"), null),
            ],
        };
        var properties = new Dictionary<string, object?>
        {
            ["region"] = "west",
            ["tag"] = null,
            ["old"] = 42,
            ["binary"] = new byte[] { 1, 2 },
        };

        var preview = PreviewAndCompare(candidate, properties);

        Assert.Equal(3, preview.CopyCount);
        Assert.Equal([0, 1, 2, 1], preview.Rules.Select(r => r.CopyIndex));
        Assert.Equal(
            new ApplicationPropertyChange("tag", true, null, true),
            preview.Rules[0].Changes[0]
        );
        Assert.Equal(
            new ApplicationPropertyChange("added", false, null, null),
            preview.Rules[0].Changes[1]
        );
        Assert.Equal(2, preview.Rules[0].Changes.Count);
        Assert.Equal(
            new ApplicationPropertyChange("tag", true, null, "notice"),
            preview.Rules[2].Changes[0]
        );
        Assert.Equal(
            new ApplicationPropertyChange("old", true, 42, null),
            preview.Rules[2].Changes[1]
        );
        Assert.Empty(preview.Rules[1].Changes);
        Assert.Empty(preview.Rules[3].Changes);
        Assert.False(preview.Copies[2].ApplicationProperties.ContainsKey("added"));
        Assert.Null(properties["tag"]);
        Assert.Equal(42, properties["old"]);
        Assert.Single(Subscriptions[2].Rules);
        Assert.Equal("notice", SystemProperties["Subject"]);
    }

    [Theory]
    [InlineData(false, null)]
    [InlineData(true, null)]
    [InlineData(true, 42)]
    [InlineData(true, "east")]
    public void Unmatched_sql_and_correlation_report_actual_lookups(bool exists, object? value)
    {
        var properties = new Dictionary<string, object?>();
        if (exists)
        {
            properties.Add("region", value);
        }

        foreach (var subscription in Subscriptions.Skip(1))
        {
            var preview = PreviewAndCompare(subscription, properties);
            Assert.Empty(preview.Copies);
            var rule = Assert.Single(preview.Rules);
            Assert.False(rule.Matched);
            Assert.Empty(rule.Changes);
            Assert.Contains(new FilterPropertyRead("user.region", exists, value), rule.FilterReads);
        }
    }

    [Fact]
    public void Missing_lookups_can_still_match_and_binary_results_are_isolated()
    {
        var candidate = Subscriptions[0] with
        {
            Rules =
            [
                new("unknown", new SqlRuleFilter("NOT (missing = 1)"), null),
                new("or", new SqlRuleFilter("missing = 1 OR EXISTS(data)"), "SET saved = data"),
                new("null", new SqlRuleFilter("sys.Missing IS NULL"), null),
            ],
        };
        byte[] bytes = [1, 2];
        var preview = PreviewAndCompare(
            candidate,
            new Dictionary<string, object?> { ["data"] = bytes }
        );

        Assert.False(preview.Rules[0].Matched);
        Assert.True(preview.Rules[1].Matched);
        Assert.True(preview.Rules[2].Matched);
        Assert.Equal(
            new FilterPropertyRead("sys.Missing", false, null),
            Assert.Single(preview.Rules[2].FilterReads)
        );
        Assert.NotSame(bytes, preview.Rules[1].FilterReads[1].Value);
        var change = Assert.Single(preview.Rules[1].Changes);
        Assert.Equal("saved", change.Name);
        Assert.IsType<byte[]>(change.After)[0] = 9;
        Assert.Equal(1, bytes[0]);
        Assert.Equal(1, Assert.IsType<byte[]>(preview.Copies[1].ApplicationProperties["data"])[0]);
    }

    [Fact]
    public void Case_insensitive_quoted_identifiers_and_sequential_sets_preview_reads_and_in_place_updates()
    {
        var candidate = Subscriptions[0] with
        {
            Rules =
            [
                new(
                    "quoted",
                    new SqlRuleFilter(
                        """sys.subject = 'notice' AND user.REGION = 'west' AND "Order Type" = 'priority' AND [HR-EmployeeID] = 'E-123'"""
                    ),
                    "SET region = 'north'; SET copy = region"
                ),
            ],
        };
        var properties = new Dictionary<string, object?>
        {
            ["Region"] = "west",
            ["Order Type"] = "priority",
            ["HR-EmployeeID"] = "E-123",
        };

        var preview = PreviewAndCompare(candidate, properties);

        var rule = Assert.Single(preview.Rules);
        Assert.True(rule.Matched);
        Assert.True(rule.HasAction);
        Assert.Equal(
            [
                new FilterPropertyRead("sys.subject", true, "notice"),
                new FilterPropertyRead("user.REGION", true, "west"),
                new FilterPropertyRead("user.Order Type", true, "priority"),
                new FilterPropertyRead("user.HR-EmployeeID", true, "E-123"),
            ],
            rule.FilterReads
        );
        Assert.Equal(
            [
                new ApplicationPropertyChange("Region", true, "west", "north"),
                new ApplicationPropertyChange("copy", false, null, "north"),
            ],
            rule.Changes
        );
        var copy = Assert.Single(preview.Copies).ApplicationProperties;
        Assert.Equal("north", copy["Region"]);
        Assert.Equal("north", copy["copy"]);
        Assert.False(copy.ContainsKey("region"));
        Assert.Equal("west", properties["Region"]);
    }

    [Fact]
    public void Remove_clause_is_reported_in_preview_changes()
    {
        var candidate = Subscriptions[0] with
        {
            Rules = [new("clean", new SqlRuleFilter("1=1"), "SET added = 1; REMOVE region")],
        };
        var properties = new Dictionary<string, object?> { ["region"] = "west", ["keep"] = "yes" };

        var preview = PreviewAndCompare(candidate, properties);
        var rule = Assert.Single(preview.Rules);
        Assert.Contains(new ApplicationPropertyChange("added", false, null, 1L), rule.Changes);
        Assert.Contains(new ApplicationPropertyChange("region", true, "west", null), rule.Changes);
        var copy = Assert.Single(preview.Copies).ApplicationProperties;
        Assert.False(copy.ContainsKey("region"));
        Assert.Equal("yes", copy["keep"]);
        Assert.Equal(1L, copy["added"]);
    }

    [Fact]
    public void Removing_the_last_rule_can_disable_the_default_without_editing_the_subscription()
    {
        var west = Subscriptions[1];
        var candidate = west with { Rules = [], CreateDefaultRuleWhenEmpty = false };
        var preview = PreviewAndCompare(candidate, new Dictionary<string, object?>());

        Assert.Empty(preview.Rules);
        Assert.Empty(preview.Copies);
        Assert.Equal("western", Assert.Single(west.Rules).Name);
    }

    [Theory]
    [InlineData("a=1 AND b=2", null)]
    [InlineData("1=1", "SET a=1; SET b=2")]
    [InlineData("1=1", "SET sys.SequenceNumber = 1")]
    [InlineData("1=1", "REMOVE sys.Subject")]
    public void Invalid_candidate_uses_runtime_parser_and_limits(string expression, string? action)
    {
        var options = new SqlOptions { MaxExpressions = 1 };
        var candidate = Subscriptions[0] with
        {
            Rules = [new("test", new SqlRuleFilter(expression), action)],
        };
        var expected = Assert.Throws<SqlParseException>(() =>
            SubscriptionRouter.FromConfiguration(candidate, options)
        );
        var error = Assert.Throws<SqlParseException>(() =>
            SubscriptionRouter.Preview(
                candidate,
                SystemProperties,
                new Dictionary<string, object?>(),
                options
            )
        );
        Assert.Equal(expected.Message, error.Message);
    }

    private static SubscriptionPreview PreviewAndCompare(
        SubscriptionConfiguration subscription,
        IReadOnlyDictionary<string, object?> properties
    )
    {
        var actual = SubscriptionRouter
            .FromConfiguration(subscription)
            .Route(SystemProperties, properties);
        var preview = SubscriptionRouter.Preview(subscription, SystemProperties, properties);
        Assert.Equal(actual.Count, preview.CopyCount);
        for (int i = 0; i < actual.Count; i++)
        {
            Assert.Equal(actual[i].SystemProperties, preview.Copies[i].SystemProperties);
            Assert.Equal(actual[i].ApplicationProperties, preview.Copies[i].ApplicationProperties);
        }
        return preview;
    }
}
