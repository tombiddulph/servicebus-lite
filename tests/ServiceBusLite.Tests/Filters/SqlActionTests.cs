using ServiceBusLite.Broker.Filters;
using Xunit;

namespace ServiceBusLite.Tests.Filters;

public class SqlActionTests
{
    private static readonly Dictionary<string, object?> System = new()
    {
        ["Label"] = "orig",
    };

    private static readonly Dictionary<string, object?> User = new()
    {
        ["Priority"] = 1,
        ["Reason"] = "old",
        ["Age"] = 7,
    };

    [Fact]
    public void Sets_user_property_from_literal()
    {
        var result = SqlAction.Parse("SET Priority = 5").Apply(System, User);
        Assert.Equal(5L, result["Priority"]);
    }

    [Fact]
    public void Sets_bare_target() => Assert.Equal(5L, SqlAction.Parse("SET Priority = 5").Apply(System, User)["Priority"]);

    [Fact]
    public void Sets_user_prefixed_target()
    {
        var result = SqlAction.Parse("SET user.Priority = 9").Apply(System, User);
        Assert.Equal(9L, result["Priority"]);
    }

    [Fact]
    public void Multiple_clauses()
    {
        var result = SqlAction.Parse("SET Priority = 2; SET Reason = 'new'").Apply(System, User);
        Assert.Equal(2L, result["Priority"]);
        Assert.Equal("new", result["Reason"]);
    }

    [Fact]
    public void Trailing_semicolon_is_allowed()
    {
        var result = SqlAction.Parse("SET Priority = 3;").Apply(System, User);
        Assert.Equal(3L, result["Priority"]);
    }

    [Fact]
    public void Copies_value_from_user_property()
    {
        var result = SqlAction.Parse("SET Priority = user.Age").Apply(System, User);
        Assert.Equal(7, result["Priority"]);
    }

    [Fact]
    public void Copies_value_from_system_property()
    {
        var result = SqlAction.Parse("SET Reason = sys.Label").Apply(System, User);
        Assert.Equal("orig", result["Reason"]);
    }

    [Fact]
    public void Missing_reference_sets_null()
    {
        var result = SqlAction.Parse("SET Priority = user.Nope").Apply(System, User);
        Assert.Null(result["Priority"]);
    }

    [Fact]
    public void Does_not_mutate_input()
    {
        var before = new Dictionary<string, object?> { ["Priority"] = 1 };
        var result = SqlAction.Parse("SET Priority = 99").Apply(System, before);
        Assert.Equal(1, before["Priority"]);    // unchanged
        Assert.Equal(99L, result["Priority"]);  // changed
    }

    [Fact]
    public void Keeps_untouched_properties()
    {
        var result = SqlAction.Parse("SET Priority = 4").Apply(System, User);
        Assert.Equal("old", result["Reason"]);
    }

    // --- invalid / unsupported syntax ---

    [Theory]
    [InlineData("")]
    [InlineData("Priority = 1")]          // missing SET
    [InlineData("SET Priority")]          // missing '='
    [InlineData("SET Priority =")]        // missing value
    [InlineData("SET sys.Label = 'x'")]   // sys.* targets are rejected
    [InlineData("SET Priority = 1 Priority = 2")] // missing ';'
    [InlineData("SET Priority = user.Name + 1")]  // arithmetic unsupported
    public void Unsupported_or_invalid_throws(string expression)
        => Assert.Throws<SqlParseException>(() => SqlAction.Parse(expression));

    [Fact]
    public void Length_limit_is_enforced()
    {
        var options = new SqlOptions { MaxLength = 10 };
        Assert.Throws<SqlParseException>(() => SqlAction.Parse("SET Priority = 1", options));
        Assert.NotNull(SqlAction.Parse("SET a = 1", options));
    }

    [Fact]
    public void Expression_count_limit_is_enforced()
    {
        var options = new SqlOptions { MaxExpressions = 1 };
        Assert.Throws<SqlParseException>(() => SqlAction.Parse("SET a = 1; SET b = 2", options));
        Assert.NotNull(SqlAction.Parse("SET a = 1", options));
    }
}
