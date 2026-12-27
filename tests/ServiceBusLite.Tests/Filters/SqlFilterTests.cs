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

    private static bool Match(string expression) =>
        SqlFilter.Parse(expression).Matches(System, User);

    private static bool Match(string expression, Dictionary<string, object?> user) =>
        SqlFilter.Parse(expression).Matches(System, user);

    [Fact]
    public void Explain_records_nested_comparisons_using_broker_semantics()
    {
        var filter = SqlFilter.Parse("(region = 'eu' AND Name = 'john') OR Age > 20");
        SqlFilterEvaluation result = filter.Explain(System, User);

        Assert.Equal(filter.Matches(System, User), result.Result == true);
        Assert.True(result.Result);
        Assert.Collection(
            result.Comparisons,
            c =>
            {
                Assert.Equal("user.region", c.LeftProperty);
                Assert.True(c.Result);
            },
            c =>
            {
                Assert.Equal("user.Name", c.LeftProperty);
                Assert.False(c.Result);
            },
            c =>
            {
                Assert.Equal("user.Age", c.LeftProperty);
                Assert.True(c.Result);
            }
        );
        Assert.False(result.Truncated);
    }

    [Theory]
    [InlineData("absent = 1", null, "missing")]
    [InlineData("Empty = 1", null, "null")]
    [InlineData("Age = '30'", false, "incompatible-types")]
    [InlineData("Age > '30'", null, "incompatible-types")]
    [InlineData("Age / 0 = 1", null, "unknown")]
    [InlineData("Age = 30", true, null)]
    public void Explain_distinguishes_comparison_outcomes(
        string expression,
        bool? expected,
        string? reason
    )
    {
        var filter = SqlFilter.Parse(expression);
        SqlFilterEvaluation result = filter.Explain(System, User);

        Assert.Equal(expected, result.Result);
        Assert.Equal(filter.Matches(System, User), result.Result == true);
        Assert.Equal(reason, Assert.Single(result.Comparisons).Reason);
    }

    [Fact]
    public void Explain_bounds_comparisons_without_affecting_result()
    {
        string expression = string.Join(" OR ", Enumerable.Repeat("Age = 30", 70));
        var filter = SqlFilter.Parse(expression, new SqlOptions { MaxExpressions = 256 });
        SqlFilterEvaluation result = filter.Explain(System, User);

        Assert.True(result.Truncated);
        Assert.Equal(64, result.Comparisons.Count);
        Assert.Equal(filter.Matches(System, User), result.Result == true);
    }

    [Fact]
    public void Explain_records_noncomparison_predicates_and_three_valued_logical_nodes()
    {
        var filter = SqlFilter.Parse("(missing IS NULL AND Name LIKE 'J%') OR EXISTS(missing)");
        var result = filter.Explain(System, User);

        Assert.Equal(filter.Matches(System, User), result.Result == true);
        Assert.True(result.Result);
        Assert.Contains(result.Predicates, p => p.Kind == "AND" && p.Result == true);
        Assert.Contains(result.Predicates, p => p.Kind == "OR" && p.Result == true);
        Assert.Contains(result.Predicates, p =>
            result.Expression[p.Start..p.End].Contains("EXISTS") && p.Result == false
        );
        Assert.Contains(result.Predicates, p =>
            p.Properties.Any(v => v.Name == "user.missing" && v.State == "missing")
        );
    }

    // --- comparisons ---

    [Theory]
    [InlineData("Name LIKE 'J%'", true)]
    [InlineData("Age IN (10, 30)", true)]
    [InlineData("Empty IS NULL", true)]
    [InlineData("NOT EXISTS(missing)", true)]
    [InlineData("missing LIKE 'x%'", null)]
    [InlineData("Empty IN (1, 2)", null)]
    public void Explain_preserves_noncomparison_predicate_results(string expression, bool? expected)
    {
        var filter = SqlFilter.Parse(expression);
        var evaluation = filter.Explain(System, User);
        Assert.Equal(expected, evaluation.Result);
        Assert.Equal(filter.Matches(System, User), evaluation.Result == true);
        Assert.NotEmpty(evaluation.Predicates);
        Assert.NotEmpty(evaluation.Predicates.SelectMany(p => p.Properties));
    }

    [Fact]
    public void Explain_distinguishes_null_and_missing_property_reads()
    {
        var evaluation = SqlFilter.Parse("Empty IS NULL AND missing IS NULL").Explain(System, User);
        var properties = evaluation.Predicates.SelectMany(p => p.Properties).ToArray();
        Assert.Contains(properties, p => p.Name == "user.Empty" && p.State == "null");
        Assert.Contains(properties, p => p.Name == "user.missing" && p.State == "missing");
        Assert.True(evaluation.Result);
    }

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

    // --- case-insensitive property names ---

    [Fact]
    public void System_property_name_is_case_insensitive() =>
        Assert.True(Match("sys.label = 'hello'"));

    [Fact]
    public void System_property_name_case_is_ignored_for_matching() =>
        Assert.True(Match("sys.SEQUENCENUMBER = 42"));

    [Fact]
    public void User_property_name_is_case_insensitive() =>
        Assert.True(Match("user.name = 'John'"));

    [Fact]
    public void Bare_property_name_is_case_insensitive() => Assert.True(Match("NAME = 'John'"));

    [Fact]
    public void String_values_remain_case_sensitive() => Assert.False(Match("user.Name = 'john'"));

    // --- Unicode identifiers ---

    [Fact]
    public void Unicode_property_after_user_scope() =>
        Assert.True(Match("user.Größe = 10", new Dictionary<string, object?> { ["Größe"] = 10 }));

    [Fact]
    public void Unicode_bare_property() =>
        Assert.True(Match("Café = 'open'", new Dictionary<string, object?> { ["Café"] = "open" }));

    [Fact]
    public void Identifier_with_digits_and_underscore() =>
        Assert.True(Match("user.Item_2 = 5", new Dictionary<string, object?> { ["Item_2"] = 5 }));

    // --- reserved keywords cannot be unquoted property names ---

    [Theory]
    [InlineData("EXISTS(NULL)")]
    [InlineData("EXISTS(TRUE)")]
    [InlineData("EXISTS(FALSE)")]
    [InlineData("EXISTS(AND)")]
    [InlineData("EXISTS(OR)")]
    [InlineData("EXISTS(NOT)")]
    [InlineData("EXISTS(LIKE)")]
    [InlineData("EXISTS(ESCAPE)")]
    [InlineData("EXISTS(IN)")]
    [InlineData("EXISTS(IS)")]
    [InlineData("EXISTS(EXISTS)")]
    [InlineData("AND = 1")]
    [InlineData("OR = 1")]
    [InlineData("user.LIKE = 'a'")]
    [InlineData("user.IN = 'a'")]
    [InlineData("user.ESCAPE = 'a'")]
    [InlineData("sys.NULL = 1")]
    [InlineData("user.TRUE = 1")]
    public void Reserved_keywords_cannot_be_unquoted_property_names(string expression) =>
        Assert.Throws<SqlParseException>(() => SqlFilter.Parse(expression));

    // --- quoted and bracket-delimited identifiers ---

    [Fact]
    public void Double_quoted_identifier() =>
        Assert.True(
            Match(
                "\"Order Type\" = 'priority'",
                new Dictionary<string, object?> { ["Order Type"] = "priority" }
            )
        );

    [Fact]
    public void Double_quoted_identifier_after_user_scope() =>
        Assert.True(
            Match(
                "user.\"HR-EmployeeID\" = 'E123'",
                new Dictionary<string, object?> { ["HR-EmployeeID"] = "E123" }
            )
        );

    [Fact]
    public void Double_quoted_identifier_after_sys_scope() =>
        Assert.True(Match("sys.\"Label\" = 'hello'"));

    [Fact]
    public void Double_quoted_identifier_with_escaped_quote() =>
        Assert.True(
            Match(
                "\"Contoso \"\"&\"\" Northwind\" = 'x'",
                new Dictionary<string, object?> { ["Contoso \"&\" Northwind"] = "x" }
            )
        );

    [Fact]
    public void Bracket_identifier_with_escaped_bracket() =>
        Assert.True(
            Match(
                "[Order]]Type] = 'priority'",
                new Dictionary<string, object?> { ["Order]Type"] = "priority" }
            )
        );

    [Fact]
    public void Bracket_identifier_containing_punctuation() =>
        Assert.True(
            Match(
                "[http://schemas.microsoft.com/xrm/2011/Claims/EntityLogicalName] = 'account'",
                new Dictionary<string, object?>
                {
                    ["http://schemas.microsoft.com/xrm/2011/Claims/EntityLogicalName"] = "account",
                }
            )
        );

    [Fact]
    public void Quoted_identifier_equal_to_keyword_literal() =>
        Assert.True(
            Match("\"TRUE\" = 'yes'", new Dictionary<string, object?> { ["TRUE"] = "yes" })
        );

    [Fact]
    public void Bracket_identifier_equal_to_keyword() =>
        Assert.True(Match("[AND] = 1", new Dictionary<string, object?> { ["AND"] = 1 }));

    [Fact]
    public void Exists_with_quoted_keyword_name() =>
        Assert.True(Match("EXISTS(\"NULL\")", new Dictionary<string, object?> { ["NULL"] = null }));

    [Fact]
    public void Quoted_identifier_in_in_list() =>
        Assert.True(
            Match(
                "\"Order Type\" IN ('priority', 'normal')",
                new Dictionary<string, object?> { ["Order Type"] = "priority" }
            )
        );

    [Fact]
    public void Bracket_identifier_in_like_predicate() =>
        Assert.True(
            Match(
                "user.[Order]]Type] LIKE 'pri%'",
                new Dictionary<string, object?> { ["Order]Type"] = "priority" }
            )
        );

    [Fact]
    public void Quoted_identifier_in_is_null() => Assert.True(Match("\"Order Type\" IS NULL", []));

    [Theory]
    [InlineData("\"\" = 1")] // empty quoted identifier
    [InlineData("[] = 1")] // empty bracket identifier
    [InlineData("\"abc = 1")] // unterminated quoted identifier
    [InlineData("[abc = 1")] // unterminated bracket identifier
    [InlineData("\"user\".Name = 'x'")] // quoted identifier cannot be a scope
    [InlineData("other.Name = 'x'")] // unknown unquoted scope
    [InlineData("user.\"\" = 1")] // empty quoted identifier after a scope
    [InlineData("sys.[] = 1")] // empty bracket identifier after a scope
    [InlineData("EXISTS(\"\")")] // empty quoted identifier inside EXISTS
    public void Invalid_identifiers_throw(string expression) =>
        Assert.Throws<SqlParseException>(() => SqlFilter.Parse(expression));

    // --- LIKE ---

    [Fact]
    public void Like_prefix() => Assert.True(Match("user.Name LIKE 'Jo%'"));

    [Fact]
    public void Like_single_wildcard() => Assert.True(Match("user.Name LIKE 'J_hn'"));

    [Fact]
    public void NotLike() => Assert.True(Match("user.Name NOT LIKE 'A%'"));

    [Fact]
    public void Like_backslash_is_a_literal_without_escape()
    {
        // Without ESCAPE, '\' is an ordinary character and '_'/'%' stay wildcards.
        Assert.True(
            Match("user.Name LIKE 'abc\\'", new Dictionary<string, object?> { ["Name"] = "abc\\" })
        );
        Assert.True(
            Match(
                "user.Value LIKE 'C:\\temp\\%'",
                new Dictionary<string, object?> { ["Value"] = @"C:\temp\file.txt" }
            )
        );
        Assert.False(
            Match("user.Code LIKE 'a\\_c'", new Dictionary<string, object?> { ["Code"] = "aXc" })
        );
        Assert.True(
            Match("user.Code LIKE 'a\\_c'", new Dictionary<string, object?> { ["Code"] = @"a\Xc" })
        );
    }

    [Theory]
    [InlineData("'abc'", "abc", true)]
    [InlineData("'a_c'", "abc", true)]
    [InlineData("'a_c'", "ac", false)]
    [InlineData("'a%c'", "ac", true)]
    [InlineData("'a%c'", "abbbc", true)]
    [InlineData("'a%c'", "abbbd", false)]
    [InlineData("'%'", "", true)]
    [InlineData("'%'", "a\nb", true)]
    [InlineData("'_'", "\n", true)]
    [InlineData("'a%'", "a", true)]
    [InlineData("'%a%b%'", "xaybza", true)]
    [InlineData("'%a%b%'", "xay", false)]
    [InlineData("'a%c'", "a😀c", true)]
    [InlineData("'a_'", "a😀", false)]
    public void Like_matches_wildcards_and_newlines(string pattern, string value, bool expected)
    {
        var filter = SqlFilter.Parse($"user.Value LIKE {pattern}");
        var user = new Dictionary<string, object?> { ["Value"] = value };

        Assert.Equal(expected, filter.Matches(System, user));
    }

    [Theory]
    [InlineData(@"'A\_B' ESCAPE '\'", "A_B", true)]
    [InlineData(@"'A\_B' ESCAPE '\'", "AXB", false)]
    [InlineData(@"'a\%c' ESCAPE '\'", "a%c", true)]
    [InlineData(@"'a\%c' ESCAPE '\'", "abc", false)]
    [InlineData(@"'a\_c' ESCAPE '\'", "a_c", true)]
    [InlineData(@"'a\_c' ESCAPE '\'", "abc", false)]
    [InlineData(@"'a\\c' ESCAPE '\'", @"a\c", true)]
    public void Like_with_backslash_escape(string like, string value, bool expected)
    {
        var filter = SqlFilter.Parse($"user.Value LIKE {like}");

        Assert.Equal(
            expected,
            filter.Matches(System, new Dictionary<string, object?> { ["Value"] = value })
        );
    }

    [Theory]
    [InlineData(@"'%!%%' ESCAPE '!'", "100%", true)]
    [InlineData(@"'%!%%' ESCAPE '!'", "100", false)]
    [InlineData(@"'order!_%' ESCAPE '!'", "order_123", true)]
    [InlineData(@"'order!_%' ESCAPE '!'", "orderX123", false)]
    [InlineData(@"'folder!!%' ESCAPE '!'", "folder!logs", true)]
    [InlineData(@"'folder!!%' ESCAPE '!'", "folderlogs", false)]
    public void Like_with_bang_escape_matches_documented_examples(
        string like,
        string value,
        bool expected
    )
    {
        var filter = SqlFilter.Parse($"user.Value LIKE {like}");

        Assert.Equal(
            expected,
            filter.Matches(System, new Dictionary<string, object?> { ["Value"] = value })
        );
    }

    [Fact]
    public void NotLike_with_escape()
    {
        Assert.True(
            Match(
                "user.Value NOT LIKE 'order!_%' ESCAPE '!'",
                new Dictionary<string, object?> { ["Value"] = "invoice" }
            )
        );
        Assert.False(
            Match(
                "user.Value NOT LIKE 'order!_%' ESCAPE '!'",
                new Dictionary<string, object?> { ["Value"] = "order_1" }
            )
        );
    }

    [Fact]
    public void Like_pattern_may_be_a_property()
    {
        var escaped = new Dictionary<string, object?> { ["Code"] = "A_B", ["Pattern"] = "A!_B" };
        Assert.True(
            SqlFilter.Parse("user.Code LIKE user.Pattern ESCAPE '!'").Matches(System, escaped)
        );

        var wildcard = new Dictionary<string, object?> { ["Code"] = "A_B", ["Pattern"] = "A_B" };
        Assert.True(SqlFilter.Parse("user.Code LIKE user.Pattern").Matches(System, wildcard));
    }

    [Fact]
    public void Like_with_missing_pattern_property_is_not_a_match()
    {
        var user = new Dictionary<string, object?> { ["Code"] = "A_B" };
        Assert.False(SqlFilter.Parse("user.Code LIKE user.Pattern").Matches(System, user));
    }

    [Fact]
    public void Like_with_dangling_escape_throws() =>
        Assert.Throws<SqlParseException>(() =>
            SqlFilter.Parse(@"user.Name LIKE 'abc\' ESCAPE '\'")
        );

    [Theory]
    [InlineData("user.Name LIKE 'a%' ESCAPE ''")] // escape must be exactly one character
    [InlineData("user.Name LIKE 'a%' ESCAPE 'ab'")] // escape must be exactly one character
    [InlineData("user.Name LIKE 'a%' ESCAPE 1")] // escape must be a string
    [InlineData("user.Name LIKE 'a%' ESCAPE")] // missing escape argument
    public void Like_with_invalid_escape_throws(string expression) =>
        Assert.Throws<SqlParseException>(() => SqlFilter.Parse(expression));

    [Fact]
    public void Like_on_non_string_is_false_and_negated_like_on_non_string_is_true()
    {
        Assert.False(Match("user.Age LIKE '3%'"));
        Assert.True(Match("user.Age NOT LIKE '3%'"));
    }

    // --- IN ---

    [Fact]
    public void In_strings() => Assert.True(Match("user.Region IN ('eu','us')"));

    [Fact]
    public void In_numbers() => Assert.True(Match("user.Age IN (30, 40)"));

    [Fact]
    public void In_no_match() => Assert.False(Match("user.Region IN ('us','ca')"));

    [Fact]
    public void NotIn() => Assert.True(Match("user.Region NOT IN ('us','ca')"));

    [Fact]
    public void In_literal_sets_preserve_numeric_coercion_null_semantics_and_non_finite_values()
    {
        var user = new Dictionary<string, object?> { ["Age"] = 30, ["Value"] = 1L };
        Assert.True(SqlFilter.Parse("user.Age IN (30, 40.0, '30', TRUE)").Matches(System, user));
        Assert.True(SqlFilter.Parse("user.Value IN (1.0)").Matches(System, user));
        Assert.True(
            SqlFilter
                .Parse("user.Value IN (1e300)")
                .Matches(System, new Dictionary<string, object?> { ["Value"] = 1e300 })
        );
        Assert.False(
            SqlFilter
                .Parse("user.Age IN (30, NULL)")
                .Matches(System, new Dictionary<string, object?> { ["Age"] = 31 })
        );
        Assert.False(
            SqlFilter
                .Parse("user.Age NOT IN (30, NULL)")
                .Matches(System, new Dictionary<string, object?> { ["Age"] = 31 })
        );

        var infinity = new Dictionary<string, object?> { ["Value"] = double.PositiveInfinity };
        Assert.False(SqlFilter.Parse("user.Value IN (1, 2)").Matches(System, infinity));
        Assert.False(SqlFilter.Parse("user.Value NOT IN (1, 2)").Matches(System, infinity));
        Assert.True(SqlFilter.Parse("user.Value NOT IN ('x')").Matches(System, infinity));
    }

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
    public void Unknown_or_true_is_true() =>
        Assert.True(Match("user.Missing = 'x' OR user.Name = 'John'"));

    [Fact]
    public void Unknown_and_true_is_unknown() =>
        Assert.False(Match("user.Missing = 'x' AND user.Name = 'John'"));

    [Fact]
    public void Null_value_comparison_is_unknown() => Assert.False(Match("user.Empty = 'x'"));

    // --- type handling ---

    [Fact]
    public void String_vs_number_is_not_equal() => Assert.False(Match("user.Age = '30'"));

    [Fact]
    public void Number_vs_string_is_not_equal() => Assert.False(Match("user.Name = 5"));

    [Fact]
    public void Bool_equality() => Assert.True(Match("user.Active = TRUE"));

    [Fact]
    public void Ordering_on_incompatible_types_is_unknown() =>
        Assert.False(Match("user.Name > 20"));

    [Fact]
    public void Not_of_incompatible_ordering_is_unknown() =>
        Assert.False(Match("NOT (user.Name > 20)"));

    [Fact]
    public void Ordering_on_booleans_is_unknown() => Assert.False(Match("NOT (TRUE < FALSE)"));

    [Fact]
    public void Ordering_boolean_properties_is_unknown() =>
        Assert.False(Match("user.Active < TRUE"));

    // --- typed comparisons ---

    [Fact]
    public void DateTime_comparisons()
    {
        var earlier = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        var later = earlier.AddHours(1);
        var system = new Dictionary<string, object?> { ["EnqueuedTimeUtc"] = earlier };
        var user = new Dictionary<string, object?> { ["Earlier"] = earlier, ["Later"] = later };

        Assert.True(SqlFilter.Parse("sys.EnqueuedTimeUtc = user.Earlier").Matches(system, user));
        Assert.True(SqlFilter.Parse("sys.EnqueuedTimeUtc < user.Later").Matches(system, user));
        Assert.True(SqlFilter.Parse("user.Later > sys.EnqueuedTimeUtc").Matches(system, user));
        Assert.True(SqlFilter.Parse("user.Later >= sys.EnqueuedTimeUtc").Matches(system, user));
        Assert.False(SqlFilter.Parse("user.Earlier > sys.EnqueuedTimeUtc").Matches(system, user));
    }

    [Fact]
    public void DateTimeOffset_comparisons()
    {
        var earlier = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var later = earlier.AddMinutes(5);
        var system = new Dictionary<string, object?> { ["EnqueuedTimeUtc"] = earlier };
        var user = new Dictionary<string, object?> { ["Earlier"] = earlier, ["Later"] = later };

        Assert.True(SqlFilter.Parse("sys.EnqueuedTimeUtc = user.Earlier").Matches(system, user));
        Assert.True(SqlFilter.Parse("user.Later > sys.EnqueuedTimeUtc").Matches(system, user));
        Assert.False(SqlFilter.Parse("user.Earlier > sys.EnqueuedTimeUtc").Matches(system, user));
    }

    [Fact]
    public void Guid_comparisons()
    {
        var first = Guid.Parse("00000000-0000-0000-0000-000000000001");
        var second = Guid.Parse("00000000-0000-0000-0000-000000000002");
        var system = new Dictionary<string, object?> { ["Id"] = first };
        var user = new Dictionary<string, object?> { ["Same"] = first, ["Other"] = second };

        Assert.True(SqlFilter.Parse("sys.Id = user.Same").Matches(system, user));
        Assert.True(SqlFilter.Parse("sys.Id <> user.Other").Matches(system, user));
        Assert.True(SqlFilter.Parse("user.Other > sys.Id").Matches(system, user));
    }

    [Fact]
    public void TimeSpan_comparisons()
    {
        var shortSpan = TimeSpan.FromSeconds(1);
        var longSpan = TimeSpan.FromSeconds(2);
        var system = new Dictionary<string, object?> { ["Elapsed"] = shortSpan };
        var user = new Dictionary<string, object?> { ["Same"] = shortSpan, ["Longer"] = longSpan };

        Assert.True(SqlFilter.Parse("sys.Elapsed = user.Same").Matches(system, user));
        Assert.True(SqlFilter.Parse("user.Longer > sys.Elapsed").Matches(system, user));
        Assert.False(SqlFilter.Parse("user.Same > sys.Elapsed").Matches(system, user));
    }

    [Fact]
    public void Uri_comparisons()
    {
        var first = new Uri("http://aaa.example/");
        var second = new Uri("http://zzz.example/");
        var system = new Dictionary<string, object?> { ["Endpoint"] = first };
        var user = new Dictionary<string, object?> { ["Same"] = first, ["Other"] = second };

        Assert.True(SqlFilter.Parse("sys.Endpoint = user.Same").Matches(system, user));
        Assert.True(SqlFilter.Parse("sys.Endpoint <> user.Other").Matches(system, user));
        Assert.False(SqlFilter.Parse("sys.Endpoint = user.Other").Matches(system, user));
    }

    // --- signed numeric literals ---

    [Theory]
    [InlineData("user.Value = -5", -5L)]
    [InlineData("user.Value = +10", 10L)]
    [InlineData("user.Value = -3.14", -3.14)]
    [InlineData("user.Value = .5", 0.5)]
    [InlineData("user.Value = -.5", -0.5)]
    [InlineData("user.Value = +0.25", 0.25)]
    [InlineData("user.Value = 9223372036854775807", long.MaxValue)]
    [InlineData("user.Value = -9223372036854775808", long.MinValue)]
    public void Signed_numeric_literals_match(string expression, object value) =>
        Assert.True(Match(expression, new Dictionary<string, object?> { ["Value"] = value }));

    [Fact]
    public void Signed_numeric_literals_in_in_list()
    {
        Assert.True(
            Match("user.Value IN (-1, 0, +1)", new Dictionary<string, object?> { ["Value"] = -1 })
        );
        Assert.True(
            Match("user.Value IN (-1, 0, +1)", new Dictionary<string, object?> { ["Value"] = 1 })
        );
        Assert.False(
            Match("user.Value IN (-1, 0, +1)", new Dictionary<string, object?> { ["Value"] = 2 })
        );
    }

    // --- exact numeric comparison ---

    [Fact]
    public void Sixteen_digit_double_matches_its_exact_long_without_rounding()
    {
        var user = new Dictionary<string, object?> { ["Value"] = 1234567890123456.0 };
        Assert.True(SqlFilter.Parse("user.Value = 1234567890123456").Matches(System, user));
        Assert.True(SqlFilter.Parse("user.Value IN (1234567890123456)").Matches(System, user));
        Assert.False(SqlFilter.Parse("user.Value = 1234567890123460").Matches(System, user));
        Assert.False(SqlFilter.Parse("user.Value IN (1234567890123460)").Matches(System, user));
    }

    [Fact]
    public void Decimal_max_value_is_less_than_two_to_the_96()
    {
        var user = new Dictionary<string, object?> { ["Value"] = decimal.MaxValue };
        Assert.False(
            SqlFilter.Parse("user.Value = 79228162514264337593543950336.0").Matches(System, user)
        );
        Assert.False(
            SqlFilter.Parse("user.Value IN (79228162514264337593543950336.0)").Matches(System, user)
        );
        Assert.True(
            SqlFilter.Parse("user.Value < 79228162514264337593543950336.0").Matches(System, user)
        );
    }

    [Fact]
    public void Small_fractional_decimal_and_double_compare_by_exact_magnitude()
    {
        // dbl = (2^52 + 1) * 2^-101 ≈ 1.776e-15 > 1e-20m, with binary exponent exp2 = -101.
        double dbl = Math.ScaleB((double)((1UL << 52) + 1), -101);
        var user = new Dictionary<string, object?> { ["Dec"] = 1e-20m, ["Dbl"] = dbl };
        Assert.True(SqlFilter.Parse("user.Dec < user.Dbl").Matches(System, user));
        Assert.True(SqlFilter.Parse("user.Dbl > user.Dec").Matches(System, user));
        Assert.False(SqlFilter.Parse("user.Dec = user.Dbl").Matches(System, user));
    }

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
    public void Parenthesis_nesting_is_bounded() =>
        Assert.Throws<SqlParseException>(() =>
            SqlFilter.Parse(new string('(', 65) + "a = 1" + new string(')', 65))
        );

    [Fact]
    public void Like_patterns_do_not_backtrack_exponentially()
    {
        var pattern = string.Concat(Enumerable.Repeat("%a", 200)) + "%b";
        var filter = SqlFilter.Parse($"user.Name LIKE '{pattern}'");

        Assert.False(
            filter.Matches(
                System,
                new Dictionary<string, object?> { ["Name"] = new string('a', 10000) }
            )
        );
    }

    [Fact]
    public void Numeric_overflow_is_rejected_and_large_runtime_values_do_not_throw()
    {
        Assert.Throws<SqlParseException>(() => SqlFilter.Parse("user.Value = 1e9999"));
        Assert.True(
            SqlFilter
                .Parse("user.Value > 1")
                .Matches(System, new Dictionary<string, object?> { ["Value"] = double.MaxValue })
        );
        Assert.False(
            SqlFilter
                .Parse("user.Value > 1")
                .Matches(
                    System,
                    new Dictionary<string, object?> { ["Value"] = double.PositiveInfinity }
                )
        );
    }

    // --- invalid / unsupported syntax ---

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData("user.Name")] // missing predicate
    [InlineData("user.Name = 'x' AND")] // dangling AND
    [InlineData("user.Name = 'x' OR")] // dangling OR
    [InlineData("NOT")] // dangling NOT
    [InlineData("user.Name =")] // missing right operand
    [InlineData("'unterminated")] // unterminated string
    [InlineData("user.Name LIKE")] // LIKE without a pattern
    [InlineData("user.Age IN (1,")] // malformed IN
    [InlineData("SELECT * FROM x")] // SQL not allowed
    [InlineData("user.Name = 'a' ; DROP TABLE x")] // trailing input
    [InlineData("EXISTS(1)")] // EXISTS requires a property
    [InlineData("COUNT(user.Name) = 1")] // functions are unsupported
    [InlineData("user.Name = 'a' & user.Age = 1")] // unknown operator
    public void Unsupported_or_invalid_throws(string expression) =>
        Assert.Throws<SqlParseException>(() => SqlFilter.Parse(expression));

    [Fact]
    public void Invalid_numeric_or_unary_syntax_throws_and_arithmetic_works()
    {
        Assert.Throws<SqlParseException>(() => SqlFilter.Parse("user.Value = 1e"));
        Assert.Throws<SqlParseException>(() => SqlFilter.Parse("user.Value = 1e+"));
        Assert.Throws<SqlParseException>(() => SqlFilter.Parse("user.Value = 1e-"));
        Assert.Throws<SqlParseException>(() => SqlFilter.Parse("user.Value = --5"));
        Assert.Throws<SqlParseException>(() => SqlFilter.Parse("user.Value = ++5"));
        Assert.Throws<SqlParseException>(() => SqlFilter.Parse("user.Value = +"));
        Assert.Throws<SqlParseException>(() => SqlFilter.Parse("user.Value = -"));
        Assert.Throws<SqlParseException>(() => SqlFilter.Parse("user.Age + = 2"));
        Assert.Throws<SqlParseException>(() => SqlFilter.Parse("user.Age * = 2"));
        Assert.Throws<SqlParseException>(() => SqlFilter.Parse("(user.Age = 1) + 2 = 3"));
        Assert.Throws<SqlParseException>(() => SqlFilter.Parse("user.Age + 1"));
        Assert.Throws<SqlParseException>(() => SqlFilter.Parse("user.Age = 1 AND user.Age"));
        Assert.Throws<SqlParseException>(() => SqlFilter.Parse("NOT user.Age"));
        Assert.Throws<SqlParseException>(() => SqlFilter.Parse("newid(1) = 'x'"));
        Assert.Throws<SqlParseException>(() => SqlFilter.Parse("property() = 'x'"));
        Assert.Throws<SqlParseException>(() => SqlFilter.Parse("property('a', 'b') = 'x'"));
        Assert.Throws<SqlParseException>(() => SqlFilter.Parse("unknownfn(1) = 1"));
        Assert.Throws<SqlParseException>(() =>
            SqlFilter.Parse(new string('(', 65) + "1" + new string(')', 65) + " = 1")
        );
    }

    // --- arithmetic ---

    [Theory]
    [InlineData("user.Age + 5 = 35")]
    [InlineData("user.Age - 5 = 25")]
    [InlineData("user.Age * 2 = 60")]
    [InlineData("user.Age / 4 = 7")]
    [InlineData("user.Age / 4.0 = 7.5")]
    [InlineData("user.Age % 4 = 2")]
    [InlineData("2 + 3 * 4 = 14")]
    [InlineData("(2 + 3) * 4 = 20")]
    [InlineData("10 - 3 - 2 = 5")]
    [InlineData("20 / 4 / 2 = 2")]
    [InlineData("10 + -5 = 5")]
    [InlineData("10 - -5 = 15")]
    [InlineData("-user.Age = -30")]
    [InlineData("+user.Age = 30")]
    [InlineData("-(user.Age + 5) = -35")]
    [InlineData("-(-5) = 5")]
    [InlineData("user.Age * -2 = -60")]
    [InlineData("user.Score + 0.5 = 88.0")]
    [InlineData("user.Age + 0.5 = 30.5")]
    [InlineData("user.Name + '!' = 'John!'")]
    [InlineData("'Hello ' + user.Name = 'Hello John'")]
    [InlineData("'Age=' + user.Age = 'Age=30'")]
    [InlineData("user.Age + 'y' = '30y'")]
    [InlineData("user.Name + '!' LIKE 'Jo%'")]
    [InlineData("user.Age + 5 IN (30, 35, 40)")]
    [InlineData("user.Name LIKE 'Jo' + '%'")]
    [InlineData("sys.SequenceNumber * 2 = 84")]
    [InlineData("(user.Age + 10) / 2 = 20")]
    public void Arithmetic_and_string_concatenation_match(string expression) =>
        Assert.True(Match(expression));

    [Theory]
    [InlineData("user.Missing + 1 = 2")]
    [InlineData("user.Empty + 1 = 2")]
    [InlineData("user.Name + user.Missing = 'John'")]
    [InlineData("user.Name + user.Empty = 'John'")]
    [InlineData("user.Age / 0 = 0")]
    [InlineData("user.Age % 0 = 0")]
    [InlineData("user.Score / 0.0 = 0")]
    [InlineData("user.Score % 0.0 = 0")]
    [InlineData("NOT (user.Age / 0 = 0)")]
    [InlineData("NOT (user.Missing + 1 = 2)")]
    [InlineData("user.Name - 1 = 2")]
    [InlineData("user.Name * 2 = 4")]
    [InlineData("-user.Name = 0")]
    [InlineData("user.Name + 1 = 2")]
    public void Arithmetic_null_propagation_division_by_zero_and_type_mismatch_evaluate_safely(
        string expression
    ) => Assert.False(Match(expression));

    [Theory]
    [InlineData("user.Missing + 1 IS NULL")]
    [InlineData("user.Empty * 2 IS NULL")]
    [InlineData("user.Age / 0 IS NULL")]
    [InlineData("user.Age % 0 IS NULL")]
    [InlineData("user.Score / 0.0 IS NULL")]
    [InlineData("user.Name + user.Missing IS NULL")]
    public void Arithmetic_null_and_div_by_zero_are_null(string expression) =>
        Assert.True(Match(expression));

    [Fact]
    public void Arithmetic_handles_long_overflow_and_decimal_promotion()
    {
        var user = new Dictionary<string, object?>
        {
            ["Max"] = long.MaxValue,
            ["Min"] = long.MinValue,
            ["Price"] = 10.25m,
            ["Qty"] = 4,
        };
        Assert.True(Match("user.Max + 1 > user.Max", user));
        Assert.True(Match("user.Min / -1 > 0", user));
        Assert.True(Match("user.Min % -1 = 0", user));
        Assert.True(Match("-user.Min > 0", user));
        Assert.True(Match("user.Price * user.Qty = 41.0", user));
    }

    [Fact]
    public void Arithmetic_operators_count_toward_max_expressions()
    {
        var options = new SqlOptions { MaxExpressions = 2 };
        Assert.NotNull(SqlFilter.Parse("a + 1 = 2", options));
        Assert.Throws<SqlParseException>(() => SqlFilter.Parse("a + 1 + 2 = 3", options));
    }

    // --- functions ---

    [Fact]
    public void Newid_returns_valid_guid_string()
    {
        Assert.True(Match("newid() IS NOT NULL"));
        Assert.True(Match("NEWID() <> NEWID()"));
        Assert.True(Match("newid() LIKE '________-____-____-____-____________'"));
    }

    [Fact]
    public void Property_function_resolves_user_sys_and_dynamic_names()
    {
        var user = new Dictionary<string, object?>
        {
            ["my-prop"] = "alpha",
            ["x"] = 42,
            ["KeyName"] = "my-prop",
            ["Name"] = "John",
        };
        Assert.True(Match("property('my-prop') = 'alpha'", user));
        Assert.True(Match("PROPERTY('user.x') = 42", user));
        Assert.True(Match("property('user.x') + 8 = 50", user));
        Assert.True(Match("property('sys.Label') = 'hello'", user));
        Assert.True(Match("property(user.KeyName) = 'alpha'", user));
        Assert.True(Match("property('my-' + 'prop') = 'alpha'", user));
        Assert.True(Match("p('my-prop') = 'alpha'", user));
        Assert.True(Match("property('does-not-exist') IS NULL", user));
        Assert.True(Match("property(user.MissingKey) IS NULL", user));
        Assert.True(Match("property(123) IS NULL", user));
        Assert.False(Match("property('user.x') = 99", user));
    }
}
