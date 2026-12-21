using ServiceBusLite.Broker.Configuration;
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
    public void Parsed_subscription_rules_route_correlation_and_sql_with_independent_actions()
    {
        var configuration = ConfigJsonParser.Parse("""
            {"UserConfig":{"Namespaces":[{"Name":"ns","Topics":[{"Name":"events","Subscriptions":[
              {"Name":"alerts","Rules":[
                {"Name":"west","Properties":{"FilterType":"Correlation","CorrelationFilter":{"Label":"notice","Properties":{"region":"west"}}}},
                {"Name":"important","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"user.Priority >= 2"},"Action":{"SqlExpression":"SET category = 'important'"}}},
                {"Name":"regional","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"user.Region = 'west'"},"Action":{"SqlExpression":"SET zone = 'west'"}}}
              ]}
            ]}]}]}}
            """);
        var router = SubscriptionRouter.FromConfiguration(configuration.Topics[0].Subscriptions[0]);
        var system = new Dictionary<string, object?> { ["Subject"] = "notice" };
        var application = new Dictionary<string, object?> { ["region"] = "west", ["Priority"] = 2, ["Region"] = "west" };

        var routed = router.Route(system, application);

        Assert.Equal(3, routed.Count);
        Assert.Equal("west", routed[0].ApplicationProperties["region"]);
        Assert.False(routed[0].ApplicationProperties.ContainsKey("category"));
        Assert.Equal("important", routed[1].ApplicationProperties["category"]);
        Assert.False(routed[1].ApplicationProperties.ContainsKey("zone"));
        Assert.Equal("west", routed[2].ApplicationProperties["zone"]);
        Assert.False(routed[2].ApplicationProperties.ContainsKey("category"));
        Assert.Empty(router.Route(system, new Dictionary<string, object?> { ["region"] = "east", ["Priority"] = 1, ["Region"] = "east" }));
    }

    [Fact]
    public void Parsed_subscription_without_rules_keeps_default_match()
    {
        var configuration = ConfigJsonParser.Parse(
            """{"UserConfig":{"Namespaces":[{"Name":"ns","Topics":[{"Name":"events","Subscriptions":[{"Name":"all"}]}]}]}}""");
        var router = SubscriptionRouter.FromConfiguration(configuration.Topics[0].Subscriptions[0]);

        Assert.Single(router.Route(SystemProperties, ApplicationProperties));
    }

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

    [Fact]
    public void Rule_names_are_case_insensitive_for_add_and_remove()
    {
        var router = new SubscriptionRouter();
        router.AddRule(new Rule("CaseSensitive", static (_, _) => true));

        Assert.Throws<ArgumentException>(() => router.AddRule(new Rule("casesensitive", static (_, _) => true)));
        Assert.True(router.RemoveRule("CASESENSITIVE"));
        Assert.False(router.RemoveRule("casesensitive"));
    }

    [Fact]
    public async Task Routing_uses_a_rule_snapshot_without_holding_the_lock_for_callbacks()
    {
        var router = new SubscriptionRouter();
        router.RemoveRule(Rule.DefaultName);
        using var callbackEntered = new ManualResetEventSlim();
        using var continueCallback = new ManualResetEventSlim();
        router.AddRule(new Rule("blocking", static (_, _) => true, (_, _) =>
        {
            callbackEntered.Set();
            Assert.True(continueCallback.Wait(TimeSpan.FromSeconds(5)));
        }));

        var routing = Task.Run(() => router.Route(SystemProperties, ApplicationProperties));
        Assert.True(callbackEntered.Wait(TimeSpan.FromSeconds(5)));
        var mutation = Task.Run(() =>
        {
            router.AddRule(new Rule("added", static (_, _) => true));
            Assert.True(router.RemoveRule("BLOCKING"));
        });

        try
        {
            await mutation.WaitAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            continueCallback.Set();
        }

        Assert.Single(await routing);
        Assert.Single(router.Route(SystemProperties, ApplicationProperties));
        Assert.Equal("added", router.Rules.Single().Name);
    }

    [Fact]
    public void Routed_copies_clone_mutable_binary_property_values()
    {
        var systemBytes = new byte[] { 1, 2 };
        var applicationBytes = new byte[] { 3, 4 };
        var system = new Dictionary<string, object?> { ["binary"] = systemBytes };
        var application = new Dictionary<string, object?> { ["binary"] = applicationBytes };
        var router = new SubscriptionRouter();
        router.RemoveRule(Rule.DefaultName);
        router.AddRule(new Rule("first", static (_, _) => true, (_, app) => app["tag"] = "first"));
        router.AddRule(new Rule("second", static (_, _) => true, (_, app) => app["tag"] = "second"));

        var result = router.Route(system, application);
        var firstSystemBytes = (byte[])result[0].SystemProperties["binary"]!;
        var secondSystemBytes = (byte[])result[1].SystemProperties["binary"]!;
        var firstApplicationBytes = (byte[])result[0].ApplicationProperties["binary"]!;
        var secondApplicationBytes = (byte[])result[1].ApplicationProperties["binary"]!;

        Assert.NotSame(systemBytes, firstSystemBytes);
        Assert.NotSame(firstSystemBytes, secondSystemBytes);
        Assert.NotSame(applicationBytes, firstApplicationBytes);
        Assert.NotSame(firstApplicationBytes, secondApplicationBytes);
        firstSystemBytes[0] = 9;
        firstApplicationBytes[0] = 9;
        Assert.Equal(new byte[] { 1, 2 }, systemBytes);
        Assert.Equal(new byte[] { 3, 4 }, applicationBytes);
        Assert.Equal(new byte[] { 1, 2 }, secondSystemBytes);
        Assert.Equal(new byte[] { 3, 4 }, secondApplicationBytes);
    }
}
