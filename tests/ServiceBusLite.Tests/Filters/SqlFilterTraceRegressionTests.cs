using ServiceBusLite.Broker.Filters;
using Xunit;

namespace ServiceBusLite.Tests.Filters;

public sealed class SqlFilterTraceRegressionTests
{
    [Fact]
    public void Nested_not_and_parentheses_have_accurate_spans_and_results()
    {
        const string expression = "NOT NOT (a = 1 OR b = 2)";
        var user = new Dictionary<string, object?> { ["a"] = 1, ["b"] = 3 };
        var filter = SqlFilter.Parse(expression);
        var evaluation = filter.Explain(new Dictionary<string, object?>(), user);
        var nots = evaluation.Predicates.Where(p => p.Kind == "NOT").ToArray();

        Assert.True(filter.Matches(new Dictionary<string, object?>(), user));
        Assert.True(evaluation.Result);
        Assert.Collection(
            nots,
            inner =>
            {
                Assert.False(inner.Result);
                Assert.Equal("NOT (a = 1 OR b = 2)", expression[inner.Start..inner.End].Trim());
            },
            outer =>
            {
                Assert.True(outer.Result);
                Assert.Equal(expression, expression[outer.Start..outer.End].Trim());
            }
        );
        Assert.Contains(evaluation.Predicates, p =>
            p.Kind == "OR" && expression[p.Start..p.End].Trim() == "a = 1 OR b = 2"
        );
    }

    [Fact]
    public void Dynamic_property_names_are_bounded_without_changing_the_match()
    {
        var user = new Dictionary<string, object?> { ["key"] = new string('x', 20_000) };
        var system = new Dictionary<string, object?>();
        var filter = SqlFilter.Parse("property(key) IS NULL");
        var evaluation = filter.Explain(system, user);

        Assert.True(filter.Matches(system, user));
        Assert.True(evaluation.Result);
        Assert.True(evaluation.Truncated);
        Assert.All(evaluation.Predicates.SelectMany(p => p.Properties), p =>
            Assert.True(p.Name.Length <= 256)
        );
    }
}
