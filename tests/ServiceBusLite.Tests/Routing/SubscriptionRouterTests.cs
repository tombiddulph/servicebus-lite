using ServiceBusLite.Broker.Routing;
using Xunit;

namespace ServiceBusLite.Tests.Routing;

public sealed class SubscriptionRouterTests
{
    private static readonly IReadOnlyDictionary<string, object?> SystemProperties =
        new Dictionary<string, object?> { ["Subject"] = "notice" };
    private static readonly IReadOnlyDictionary<string, object?> ApplicationProperties =
        new Dictionary<string, object?> { ["kind"] = "alert", ["source"] = "test" };

    [Fact]
    public void Actionless_rules_are_or_combined_and_default_rule_matches_all()
    {
        var router = new SubscriptionRouter();
        router.RemoveRule(Rule.DefaultName);
        router.AddRule(new Rule("never", static (_, _) => false));
        router.AddRule(new Rule("match-one", static (_, app) => Equals(app["kind"], "alert")));
        router.AddRule(new Rule("match-two", static (_, _) => true));

        var result = router.Route(SystemProperties, ApplicationProperties);

        Assert.Single(result);
        Assert.Equal("test", result[0].ApplicationProperties["source"]);
    }

    [Fact]
    public void Default_rule_is_installed_and_removable()
    {
        var router = new SubscriptionRouter();

        Assert.Single(router.Route(SystemProperties, ApplicationProperties));
        Assert.True(router.RemoveRule(Rule.DefaultName));
        Assert.Empty(router.Route(SystemProperties, ApplicationProperties));
        Assert.False(router.RemoveRule(Rule.DefaultName));
    }

    [Fact]
    public void Each_matching_action_gets_an_independent_copy()
    {
        var router = new SubscriptionRouter();
        router.RemoveRule(Rule.DefaultName);
        router.AddRule(new Rule("one", static (_, _) => true, (_, app) => app["tag"] = "one"));
        router.AddRule(new Rule("two", static (_, _) => true, (_, app) => app["tag"] = "two"));
        router.AddRule(new Rule("actionless", static (_, _) => true));

        var result = router.Route(SystemProperties, ApplicationProperties);

        Assert.Equal(3, result.Count);
        Assert.Equal("one", result[0].ApplicationProperties["tag"]);
        Assert.Equal("two", result[1].ApplicationProperties["tag"]);
        Assert.Equal("test", result[2].ApplicationProperties["source"]);
        result[0].ApplicationProperties["source"] = "changed";
        result[0].SystemProperties["Subject"] = "changed";
        Assert.Equal("test", result[1].ApplicationProperties["source"]);
        Assert.Equal("notice", result[1].SystemProperties["Subject"]);
        Assert.Equal("test", ApplicationProperties["source"]);
        Assert.Equal("notice", SystemProperties["Subject"]);
    }

    [Fact]
    public void Actions_receive_system_properties_first_and_run_only_when_matched()
    {
        var router = new SubscriptionRouter();
        router.RemoveRule(Rule.DefaultName);
        router.AddRule(new Rule("matched", static (system, _) => Equals(system["Subject"], "notice"),
            (system, app) => app["subject-copy"] = system["Subject"]));
        router.AddRule(new Rule("unmatched", static (_, _) => false,
            (_, app) => app["wrong"] = true));

        var result = router.Route(SystemProperties, ApplicationProperties);

        Assert.Single(result);
        Assert.Equal("notice", result[0].ApplicationProperties["subject-copy"]);
        Assert.False(result[0].ApplicationProperties.ContainsKey("wrong"));
    }
}
