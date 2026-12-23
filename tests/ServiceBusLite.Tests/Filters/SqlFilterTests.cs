using ServiceBusLite.Broker.Filters;
using Xunit;

namespace ServiceBusLite.Tests.Filters;

public class SqlFilterTests
{
    private static readonly Dictionary<string, object?> System = new()
    {
        ["Label"] = "hello",
        ["SequenceNumber"] = 42L,
        ["EnqueuedTimeUtc"] = new DateTime(2026, 1, 2, 3, 4, 5, DateTimeKind.Utc),
    };

    private static readonly Dictionary<string, object?> User = new()
    {
        ["Name"] = "John",
        ["Age"] = 30,
        ["Score"] = 87.5,
        ["Region"] = "eu",
        ["Active"] = true,
        ["Code"] = "A_B",
        ["Empty"] = null,
    };

    private static bool Match(string expression) => SqlFilter.Parse(expression).Matches(System, User);

    // --- comparisons ---

    [Fact]
    public void Equality_string() => Assert.True(Match("user.Name = 'John'"));

    [Fact]
    public void Equality_bare_user_property() => Assert.True(Match("Name = 'John'"));

    [Fact]
    public void Equality_system_property() => Assert.True(Match("sys.Label = 'hello'"));

    [Fact]
    public void NotEqual_angle() => Assert.True(Match("user.Name <> 'Jane'"));

    [Fact]
    public void NotEqual_bang() => Assert.True(Match("user.Name != 'Jane'"));

    [Fact]
    public void LessThan() => Assert.True(Match("user.Age < 40"));

    [Fact]
    public void LessOrEqual() => Assert.True(Match("user.Age <= 30"));

    [Fact]
    public void GreaterThan() => Assert.True(Match("user.Age > 20"));

    [Fact]
    public void GreaterOrEqual() => Assert.True(Match("user.Age >= 30"));

    [Fact]
    public void Numeric_decimal_literal() => Assert.True(Match("user.Score > 80"));

    [Fact]
    public void Numeric_system_sequence() => Assert.True(Match("sys.SequenceNumber = 42"));

    [Fact]
    public void Comparison_is_case_sensitive() => Assert.False(Match("user.Name = 'john'"));

    // --- LIKE ---

    [Fact]
    public void Like_prefix() => Assert.True(Match("user.Name LIKE 'Jo%'"));

    [Fact]
    public void Like_single_wildcard() => Assert.True(Match("user.Name LIKE 'J_hn'"));

    [Fact]
    public void Like_escaped_wildcard() => Assert.True(Match("user.Code LIKE 'A\\_B'"));

    [Fact]
    public void NotLike() => Assert.True(Match("user.Name NOT LIKE 'A%'"));

    // --- IN ---

    [Fact]
    public void In_strings() => Assert.True(Match("user.Region IN ('eu','us')"));

    [Fact]
    public void In_numbers() => Assert.True(Match("user.Age IN (30, 40)"));

    [Fact]
    public void In_no_match() => Assert.False(Match("user.Region IN ('us','ca')"));

    [Fact]
    public void NotIn() => Assert.True(Match("user.Region NOT IN ('us','ca')"));

    // --- IS NULL / EXISTS ---

    [Fact]
    public void IsNull_present_null() => Assert.True(Match("user.Empty IS NULL"));

    [Fact]
    public void IsNull_missing() => Assert.True(Match("user.Missing IS NULL"));

    [Fact]
    public void IsNull_present_value_is_false() => Assert.False(Match("user.Name IS NULL"));

    [Fact]
    public void IsNotNull_present_value() => Assert.True(Match("user.Name IS NOT NULL"));

    [Fact]
    public void IsNotNull_missing_is_false() => Assert.False(Match("user.Missing IS NOT NULL"));

    [Fact]
    public void Exists_present() => Assert.True(Match("EXISTS(user.Name)"));

    [Fact]
    public void Exists_missing() => Assert.False(Match("EXISTS(user.Missing)"));

    [Fact]
    public void Exists_present_with_null_value() => Assert.True(Match("EXISTS(user.Empty)"));

    [Fact]
    public void NotExists() => Assert.True(Match("NOT EXISTS(user.Missing)"));

    // --- logical operators and precedence ---

    [Fact]
    public void And_true() => Assert.True(Match("user.Age > 20 AND user.Region = 'eu'"));

    [Fact]
    public void Or_true() => Assert.True(Match("user.Age > 100 OR user.Region = 'eu'"));

    [Fact]
    public void Not_inverts() => Assert.True(Match("NOT user.Age > 100"));

    [Fact]
    public void And_binds_tighter_than_or() =>
        Assert.True(Match("user.Age > 20 AND user.Region = 'eu' OR user.Region = 'zzz'"));

    [Fact]
    public void Parentheses_override_precedence() =>
        Assert.True(Match("(user.Age > 100 OR user.Name = 'John') AND user.Region = 'eu'"));

    // --- unknown (missing / null) results are not a match ---

    [Fact]
    public void Missing_property_is_not_a_match() => Assert.False(Match("user.Missing = 'x'"));

    [Fact]
    public void Not_of_unknown_is_unknown() => Assert.False(Match("NOT (user.Missing = 'x')"));

    [Fact]
    public void Unknown_or_true_is_true() => Assert.True(Match("user.Missing = 'x' OR user.Name = 'John'"));

    [Fact]
    public void Unknown_and_true_is_unknown() => Assert.False(Match("user.Missing = 'x' AND user.Name = 'John'"));

    [Fact]
    public void Null_value_comparison_is_unknown() => Assert.False(Match("user.Empty = 'x'"));

    // --- type handling ---

    [Fact]
    public void String_vs_number_is_not_equal() => Assert.False(Match("user.Age = '30'"));

    [Fact]
    public void Number_vs_string_is_not_equal() => Assert.False(Match("user.Name = 5"));

    [Fact]
    public void Bool_equality() => Assert.True(Match("user.Active = TRUE"));

    // --- limits are configurable ---

    [Fact]
    public void Length_limit_is_enforced()
    {
        var options = new SqlOptions { MaxLength = 8 };
        Assert.Throws<SqlParseException>(() => SqlFilter.Parse("a = 1 AND b = 2", options));
        Assert.NotNull(SqlFilter.Parse("a = 1", options));
    }

    [Fact]
    public void Expression_count_limit_is_enforced()
    {
        var options = new SqlOptions { MaxExpressions = 2 };
        Assert.Throws<SqlParseException>(() => SqlFilter.Parse("a = 1 AND b = 1", options));
        Assert.NotNull(SqlFilter.Parse("a = 1", options));
    }

    [Fact]
    public void Parenthesis_nesting_is_bounded()
        => Assert.Throws<SqlParseException>(() => SqlFilter.Parse(new string('(', 65) + "a = 1" + new string(')', 65)));

    [Fact]
    public void Like_patterns_do_not_backtrack_exponentially()
    {
        var pattern = string.Concat(Enumerable.Repeat("%a", 200)) + "%b";
        var filter = SqlFilter.Parse($"user.Name LIKE '{pattern}'");

        Assert.False(filter.Matches(System, new Dictionary<string, object?> { ["Name"] = new string('a', 10000) }));
    }

    [Fact]
    public void Numeric_overflow_is_rejected_and_large_runtime_values_do_not_throw()
    {
        Assert.Throws<SqlParseException>(() => SqlFilter.Parse("user.Value = 1e9999"));
        Assert.True(SqlFilter.Parse("user.Value > 1").Matches(
            System, new Dictionary<string, object?> { ["Value"] = double.MaxValue }));
        Assert.False(SqlFilter.Parse("user.Value > 1").Matches(
            System, new Dictionary<string, object?> { ["Value"] = double.PositiveInfinity }));
    }

    [Theory]
    [InlineData("'abc'", "abc", true)]
    [InlineData("'a_c'", "abc", true)]
    [InlineData("'a_c'", "ac", false)]
    [InlineData("'a%c'", "ac", true)]
    [InlineData("'a%c'", "abbbc", true)]
    [InlineData("'a%c'", "abbbd", false)]
    [InlineData(@"'a\%c'", "a%c", true)]
    [InlineData(@"'a\%c'", "abc", false)]
    [InlineData(@"'a\_c'", "a_c", true)]
    [InlineData(@"'a\_c'", "abc", false)]
    [InlineData(@"'a\\c'", @"a\c", true)]
    [InlineData("'%'", "", true)]
    [InlineData("'%'", "a\nb", true)]
    [InlineData("'_'", "\n", true)]
    [InlineData("'a%'", "a", true)]
    [InlineData("'%a%b%'", "xaybza", true)]
    [InlineData("'%a%b%'", "xay", false)]
    [InlineData("'a%c'", "a😀c", true)]
    [InlineData("'a_'", "a😀", false)]
    public void Like_matches_escapes_wildcards_and_newlines(string pattern, string value, bool expected)
    {
        var filter = SqlFilter.Parse($"user.Value LIKE {pattern}");
        var user = new Dictionary<string, object?> { ["Value"] = value };

        Assert.Equal(expected, filter.Matches(System, user));
    }

    [Fact]
    public void Like_on_non_string_is_false_and_negated_like_on_non_string_is_true()
    {
        Assert.False(Match("user.Age LIKE '3%'"));
        Assert.True(Match("user.Age NOT LIKE '3%'"));
    }

    [Fact]
    public void In_literal_sets_preserve_numeric_coercion_null_semantics_and_non_finite_values()
    {
        var user = new Dictionary<string, object?> { ["Age"] = 30, ["Value"] = 1L };
        Assert.True(SqlFilter.Parse("user.Age IN (30, 40.0, '30', TRUE)").Matches(System, user));
        Assert.True(SqlFilter.Parse("user.Value IN (1.0)").Matches(System, user));
        Assert.True(SqlFilter.Parse("user.Value IN (1e300)").Matches(
            System, new Dictionary<string, object?> { ["Value"] = 1e300 }));
        Assert.False(SqlFilter.Parse("user.Age IN (30, NULL)").Matches(
            System, new Dictionary<string, object?> { ["Age"] = 31 }));
        Assert.False(SqlFilter.Parse("user.Age NOT IN (30, NULL)").Matches(
            System, new Dictionary<string, object?> { ["Age"] = 31 }));

        var infinity = new Dictionary<string, object?> { ["Value"] = double.PositiveInfinity };
        Assert.False(SqlFilter.Parse("user.Value IN (1, 2)").Matches(System, infinity));
        Assert.False(SqlFilter.Parse("user.Value NOT IN (1, 2)").Matches(System, infinity));
        Assert.True(SqlFilter.Parse("user.Value NOT IN ('x')").Matches(System, infinity));
    }

    // --- invalid / unsupported syntax ---

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData("user.Name")]                       // missing predicate
    [InlineData("user.Name = 'x' AND")]             // dangling AND
    [InlineData("user.Name = 'x' OR")]              // dangling OR
    [InlineData("NOT")]                             // dangling NOT
    [InlineData("user.Name =")]                     // missing right operand
    [InlineData("'unterminated")]                   // unterminated string
    [InlineData("user.Name LIKE")]                  // LIKE without a pattern
    [InlineData(@"user.Name LIKE 'abc\'")]           // dangling LIKE escape
    [InlineData("user.Age IN (1,")]                 // malformed IN
    [InlineData("user.Age + 1 = 2")]                // arithmetic is unsupported
    [InlineData("SELECT * FROM x")]                 // SQL not allowed
    [InlineData("user.Name = 'a' ; DROP TABLE x")]  // trailing input
    [InlineData("EXISTS(1)")]                       // EXISTS requires a property
    [InlineData("COUNT(user.Name) = 1")]            // functions are unsupported
    [InlineData("user.Name = 'a' & user.Age = 1")]  // unknown operator
    public void Unsupported_or_invalid_throws(string expression)
        => Assert.Throws<SqlParseException>(() => SqlFilter.Parse(expression));
}
