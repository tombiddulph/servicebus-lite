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

    // --- case-insensitive property names ---

    [Fact]
    public void Case_insensitive_target_updates_existing_key_in_place()
    {
        var result = SqlAction.Parse("SET priority = 9").Apply(System, User);
        Assert.Equal(9L, result["Priority"]);
        Assert.False(result.ContainsKey("priority")); // no duplicate key added
        Assert.Equal(User.Count, result.Count);
    }

    [Fact]
    public void Case_insensitive_user_reference()
    {
        var result = SqlAction.Parse("SET Priority = user.age").Apply(System, User);
        Assert.Equal(7, result["Priority"]);
    }

    [Fact]
    public void Case_insensitive_system_reference()
    {
        var result = SqlAction.Parse("SET Reason = sys.label").Apply(System, User);
        Assert.Equal("orig", result["Reason"]);
    }

    [Fact]
    public void Case_insensitive_bare_reference()
    {
        var result = SqlAction.Parse("SET Copy = AGE").Apply(System, User);
        Assert.Equal(7, result["Copy"]);
    }

    // --- sequential SET visibility ---

    [Fact]
    public void Later_clause_sees_earlier_literal()
    {
        var result = SqlAction.Parse("SET Temp = 'v2'; SET Final = Temp").Apply(System, User);
        Assert.Equal("v2", result["Final"]);
    }

    [Fact]
    public void Later_clause_sees_earlier_numeric()
    {
        var result = SqlAction.Parse("SET Priority = 10; SET Copy = Priority").Apply(System, User);
        Assert.Equal(10L, result["Priority"]);
        Assert.Equal(10L, result["Copy"]);
    }

    // --- quoted and bracket-delimited identifiers ---

    [Fact]
    public void Sets_quoted_target()
    {
        var result = SqlAction.Parse("SET \"Order Type\" = 'priority'").Apply(System, new Dictionary<string, object?>());
        Assert.Equal("priority", result["Order Type"]);
    }

    [Fact]
    public void Sets_bracket_target_with_escaped_bracket()
    {
        var result = SqlAction.Parse("SET [Order]]Type] = 'priority'").Apply(System, new Dictionary<string, object?>());
        Assert.Equal("priority", result["Order]Type"]);
    }

    [Fact]
    public void Sets_quoted_user_prefixed_target()
    {
        var result = SqlAction.Parse("SET user.\"HR-EmployeeID\" = 'E123'").Apply(System, new Dictionary<string, object?>());
        Assert.Equal("E123", result["HR-EmployeeID"]);
    }

    [Fact]
    public void Sets_quoted_keyword_target()
    {
        var result = SqlAction.Parse("SET \"TRUE\" = 1").Apply(System, new Dictionary<string, object?>());
        Assert.Equal(1L, result["TRUE"]);
    }

    [Fact]
    public void Sets_bracket_keyword_target()
    {
        var result = SqlAction.Parse("SET [AND] = 1").Apply(System, new Dictionary<string, object?>());
        Assert.Equal(1L, result["AND"]);
    }

    [Fact]
    public void Sets_from_quoted_property_reference()
    {
        var user = new Dictionary<string, object?> { ["Order Type"] = "priority" };
        var result = SqlAction.Parse("SET Copy = \"Order Type\"").Apply(System, user);
        Assert.Equal("priority", result["Copy"]);
    }

    [Fact]
    public void Sets_from_bracket_property_reference_after_user_scope()
    {
        var user = new Dictionary<string, object?> { ["Order]Type"] = "priority" };
        var result = SqlAction.Parse("SET Copy = user.[Order]]Type]").Apply(System, user);
        Assert.Equal("priority", result["Copy"]);
    }

    // --- signed numeric values ---

    [Fact]
    public void Sets_negative_literal()
        => Assert.Equal(-42L, SqlAction.Parse("SET Delta = -42").Apply(System, User)["Delta"]);

    [Fact]
    public void Sets_positive_signed_literal()
        => Assert.Equal(10L, SqlAction.Parse("SET Delta = +10").Apply(System, User)["Delta"]);

    [Fact]
    public void Sets_leading_dot_decimal()
        => Assert.Equal(0.5, SqlAction.Parse("SET Delta = .5").Apply(System, User)["Delta"]);

    [Fact]
    public void Sets_negative_leading_dot_decimal()
        => Assert.Equal(-0.5, SqlAction.Parse("SET Delta = -.5").Apply(System, User)["Delta"]);

    [Fact]
    public void Sets_min_long_literal()
        => Assert.Equal(long.MinValue, SqlAction.Parse("SET Delta = -9223372036854775808").Apply(System, User)["Delta"]);

    // --- invalid / unsupported syntax ---

    [Theory]
    [InlineData("")]
    [InlineData("Priority = 1")]                    // missing SET
    [InlineData("SET Priority")]                    // missing '='
    [InlineData("SET Priority =")]                  // missing value
    [InlineData("SET sys.Label = 'x'")]             // sys.* targets are rejected
    [InlineData("SET Priority = 1 Priority = 2")]   // missing ';'
    [InlineData("SET Priority = user.Name + 1")]    // arithmetic unsupported
    [InlineData("SET Priority = -user.Age")]        // sign on a property
    [InlineData("SET Priority = --5")]              // double sign
    [InlineData("SET Priority = +")]                // dangling sign
    [InlineData("SET AND = 1")]                     // reserved keyword target
    [InlineData("SET LIKE = 1")]                    // reserved keyword target
    [InlineData("SET EXISTS = 1")]                  // reserved keyword target
    [InlineData("SET \"\" = 1")]                    // empty quoted identifier
    [InlineData("SET [] = 1")]                      // empty bracket identifier
    [InlineData("SET [abc = 1")]                    // unterminated bracket identifier
    [InlineData("SET \"abc = 1")]                   // unterminated quoted identifier
    [InlineData("SET \"user\".Name = 1")]           // quoted identifier cannot be a scope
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
