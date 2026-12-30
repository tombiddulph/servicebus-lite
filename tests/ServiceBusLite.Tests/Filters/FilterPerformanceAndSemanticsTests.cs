using System.Collections;
using ServiceBusLite.Broker.Filters;
using ServiceBusLite.Broker.Routing;
using Xunit;

namespace ServiceBusLite.Tests.Filters;

public sealed class FilterPerformanceAndSemanticsTests
{
    private sealed class CountingDictionary(Dictionary<string, object?> inner) : IReadOnlyDictionary<string, object?>
    {
        public int LookupCount { get; private set; }
        public List<string> LookedUpKeys { get; } = [];

        public object? this[string key] => inner[key];
        public IEnumerable<string> Keys => inner.Keys;
        public IEnumerable<object?> Values => inner.Values;
        public int Count => inner.Count;
        public bool ContainsKey(string key) => inner.ContainsKey(key);

        public bool TryGetValue(string key, out object? value)
        {
            LookupCount++;
            LookedUpKeys.Add(key);
            return inner.TryGetValue(key, out value);
        }

        public IEnumerator<KeyValuePair<string, object?>> GetEnumerator() => inner.GetEnumerator();
        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
    }

    [Fact]
    public void SqlFilter_short_circuits_AND_and_OR_on_Matches_but_evaluates_all_branches_on_Explain()
    {
        var andFilter = SqlFilter.Parse("a = 'yes' AND b = 'x' AND c = 'y'");
        var sys = new Dictionary<string, object?>();
        var countingAnd = new CountingDictionary(new Dictionary<string, object?> { ["a"] = "no" });

        Assert.False(andFilter.Matches(sys, countingAnd));
        Assert.Equal(["a"], countingAnd.LookedUpKeys);

        var explainCountingAnd = new CountingDictionary(new Dictionary<string, object?> { ["a"] = "no" });
        SqlFilterEvaluation andEval = andFilter.Explain(sys, explainCountingAnd);
        Assert.False(andEval.Result);
        Assert.Equal(3, andEval.Comparisons.Count);
        Assert.Contains("b", explainCountingAnd.LookedUpKeys);
        Assert.Contains("c", explainCountingAnd.LookedUpKeys);

        var orFilter = SqlFilter.Parse("a = 'yes' OR b = 'x' OR c = 'y'");
        var countingOr = new CountingDictionary(new Dictionary<string, object?> { ["a"] = "yes" });

        Assert.True(orFilter.Matches(sys, countingOr));
        Assert.Equal(["a"], countingOr.LookedUpKeys);

        var explainCountingOr = new CountingDictionary(new Dictionary<string, object?> { ["a"] = "yes" });
        SqlFilterEvaluation orEval = orFilter.Explain(sys, explainCountingOr);
        Assert.True(orEval.Result);
        Assert.Equal(3, orEval.Comparisons.Count);
        Assert.Contains("b", explainCountingOr.LookedUpKeys);
        Assert.Contains("c", explainCountingOr.LookedUpKeys);
    }

    [Fact]
    public void SqlFilter_preserves_three_valued_logic_when_left_is_unknown_under_NOT()
    {
        var filter = SqlFilter.Parse("NOT (missing = 1 AND a = 2)");
        var sys = new Dictionary<string, object?>();
        // NULL AND FALSE = FALSE => NOT FALSE = TRUE!
        Assert.True(filter.Matches(sys, new Dictionary<string, object?> { ["a"] = 99 }));
        // NULL AND TRUE = NULL => NOT NULL = NULL (not match)
        Assert.False(filter.Matches(sys, new Dictionary<string, object?> { ["a"] = 2 }));
    }

    [Fact]
    public void CaseInsensitivePropertyDictionary_handles_exact_ignore_case_and_collisions()
    {
        var dict = new CaseInsensitivePropertyDictionary
        {
            { "Region", "west" },
            { "Priority", 3 },
        };

        // Exact lookup (CorrelationFilter)
        Assert.True(dict.TryGetValue("Region", out object? exact));
        Assert.Equal("west", exact);
        Assert.False(dict.TryGetValue("region", out _));
        Assert.False(dict.TryGetValue("missing", out _));

        // Ignore-case lookup (SqlFilter)
        Assert.True(dict.TryGetValueIgnoreCase("region", out object? ci));
        Assert.Equal("west", ci);
        Assert.True(dict.TryGetValueIgnoreCase("REGION", out object? ciUpper));
        Assert.Equal("west", ciUpper);
        Assert.False(dict.TryGetValueIgnoreCase("missing", out _));

        // Case-collision fallback: exact wins for both exact and ignore-case, first inserted wins for third casing
        dict.Add("region", "east");
        Assert.True(dict.HasCaseCollision);
        Assert.Equal(3, dict.Count);
        Assert.True(dict.TryGetValue("Region", out object? upperVal));
        Assert.Equal("west", upperVal);
        Assert.True(dict.TryGetValue("region", out object? lowerVal));
        Assert.Equal("east", lowerVal);
        Assert.True(dict.TryGetValueIgnoreCase("Region", out object? ciExactUpper));
        Assert.Equal("west", ciExactUpper);
        Assert.True(dict.TryGetValueIgnoreCase("region", out object? ciExactLower));
        Assert.Equal("east", ciExactLower);
        Assert.True(dict.TryGetValueIgnoreCase("REGION", out object? ciThird));
        Assert.Equal("west", ciThird);
    }

    [Fact]
    public void CorrelationFilter_and_SqlFilter_evaluate_with_zero_allocations()
    {
        var correlation = new CorrelationFilter
        {
            Subject = "order",
            ApplicationProperties = new Dictionary<string, object?> { ["region"] = "west", ["tier"] = "gold" },
        };
        var sqlExact = SqlFilter.Parse("sys.Label = 'order' AND user.region = 'west'");
        var sqlCaseMismatch = SqlFilter.Parse("user.REGION = 'west'");
        var sqlMissing = SqlFilter.Parse("user.missing = 'x'");
        var sqlShortCircuit = SqlFilter.Parse("user.region = 'east' AND user.m1 = 'a' AND user.m2 = 'b' AND user.m3 = 'c'");

        var fastSys = new CaseInsensitivePropertyDictionary
        {
            { "Subject", "order" },
            { "Label", "order" },
        };
        var fastUser = new CaseInsensitivePropertyDictionary
        {
            { "region", "west" },
            { "tier", "gold" },
        };

        var plainSys = new Dictionary<string, object?> { ["Subject"] = "order", ["Label"] = "order" };
        var plainUser = new Dictionary<string, object?> { ["region"] = "west", ["tier"] = "gold" };

        // Warmup JIT
        Assert.True(correlation.Matches(fastSys, fastUser));
        Assert.True(sqlExact.Matches(fastSys, fastUser));
        Assert.True(sqlCaseMismatch.Matches(fastSys, fastUser));
        Assert.False(sqlMissing.Matches(fastSys, fastUser));
        Assert.False(sqlShortCircuit.Matches(fastSys, fastUser));
        Assert.True(sqlCaseMismatch.Matches(plainSys, plainUser));
        Assert.False(sqlMissing.Matches(plainSys, plainUser));

        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 100; i++)
        {
            _ = correlation.Matches(fastSys, fastUser);
            _ = sqlExact.Matches(fastSys, fastUser);
            _ = sqlCaseMismatch.Matches(fastSys, fastUser);
            _ = sqlMissing.Matches(fastSys, fastUser);
            _ = sqlShortCircuit.Matches(fastSys, fastUser);
            _ = sqlCaseMismatch.Matches(plainSys, plainUser);
            _ = sqlMissing.Matches(plainSys, plainUser);
        }
        long after = GC.GetAllocatedBytesForCurrentThread();

        Assert.Equal(0L, after - before);
    }

    [Fact]
    public void SqlFilter_extracts_accurate_index_hints()
    {
        Assert.Equal(SqlIndexKind.AlwaysTrue, SqlFilter.Parse("1=1").IndexHint.Kind);
        Assert.Equal(SqlIndexKind.AlwaysFalse, SqlFilter.Parse("0=1").IndexHint.Kind);
        Assert.Equal(SqlIndexKind.AlwaysFalse, SqlFilter.Parse("1=0").IndexHint.Kind);

        SqlIndexHint sysHint = SqlFilter.Parse("sys.label = 'alert'").IndexHint;
        Assert.Equal(SqlIndexKind.SystemStringEquals, sysHint.Kind);
        Assert.Equal("Subject", sysHint.PropertyName);
        Assert.Equal("alert", sysHint.StringValue);
        Assert.False(sysHint.NeedsFullCheck);

        SqlIndexHint reversedHint = SqlFilter.Parse("'west' = user.Region").IndexHint;
        Assert.Equal(SqlIndexKind.UserStringEquals, reversedHint.Kind);
        Assert.Equal("Region", reversedHint.PropertyName);
        Assert.Equal("west", reversedHint.StringValue);
        Assert.False(reversedHint.NeedsFullCheck);

        SqlIndexHint compoundHint = SqlFilter.Parse("sys.CorrelationId = 'c1' AND user.Priority > 2").IndexHint;
        Assert.Equal(SqlIndexKind.SystemStringEquals, compoundHint.Kind);
        Assert.Equal("CorrelationId", compoundHint.PropertyName);
        Assert.Equal("c1", compoundHint.StringValue);
        Assert.True(compoundHint.NeedsFullCheck);

        SqlIndexHint intHint = SqlFilter.Parse("tenantId = 42").IndexHint;
        Assert.Equal(SqlIndexKind.UserInt64Equals, intHint.Kind);
        Assert.Equal("tenantId", intHint.PropertyName);
        Assert.Equal(42L, intHint.Int64Value);
        Assert.False(intHint.NeedsFullCheck);

        SqlIndexHint boolHint = SqlFilter.Parse("isVip = TRUE").IndexHint;
        Assert.Equal(SqlIndexKind.UserBoolEquals, boolHint.Kind);
        Assert.Equal("isVip", boolHint.PropertyName);
        Assert.True(boolHint.BoolValue);

        Assert.Equal(SqlIndexKind.None, SqlFilter.Parse("region = 'west' OR region = 'east'").IndexHint.Kind);
        Assert.Equal(SqlIndexKind.None, SqlFilter.Parse("NOT (region = 'west')").IndexHint.Kind);
        Assert.Equal(SqlIndexKind.None, SqlFilter.Parse("region LIKE 'we%'").IndexHint.Kind);
    }
}
