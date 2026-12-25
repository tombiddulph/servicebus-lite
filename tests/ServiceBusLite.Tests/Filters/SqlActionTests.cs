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

    // --- arithmetic, functions, REMOVE, and writable sys.* ---

    [Fact]
    public void Evaluates_arithmetic_precedence_and_string_concatenation()
    {
        Assert.Equal(14L, SqlAction.Parse("SET R = 2 + 3 * 4").Apply(System, User)["R"]);
        Assert.Equal(20L, SqlAction.Parse("SET R = (2 + 3) * 4").Apply(System, User)["R"]);
        Assert.Equal(14L, SqlAction.Parse("SET R = user.Age * 2").Apply(System, User)["R"]);
        Assert.Equal(3L, SqlAction.Parse("SET R = user.Age / 2").Apply(System, User)["R"]);
        Assert.Equal(3.5, SqlAction.Parse("SET R = user.Age / 2.0").Apply(System, User)["R"]);
        Assert.Equal(1L, SqlAction.Parse("SET R = user.Age % 2").Apply(System, User)["R"]);
        Assert.Equal(-7L, SqlAction.Parse("SET R = -user.Age").Apply(System, User)["R"]);
        Assert.Equal(7L, SqlAction.Parse("SET R = +user.Age").Apply(System, User)["R"]);
        Assert.Equal(-8L, SqlAction.Parse("SET R = -(user.Age + 1)").Apply(System, User)["R"]);
        Assert.Equal("old-1", SqlAction.Parse("SET R = user.Reason + '-' + user.Priority").Apply(System, User)["R"]);
        Assert.Null(SqlAction.Parse("SET R = user.Missing + 1").Apply(System, User)["R"]);
        Assert.Null(SqlAction.Parse("SET R = user.Age / 0").Apply(System, User)["R"]);
        Assert.Null(SqlAction.Parse("SET R = user.Age % 0").Apply(System, User)["R"]);
        Assert.Null(SqlAction.Parse("SET R = 1.5 / 0.0").Apply(System, User)["R"]);
    }

    [Fact]
    public void Evaluates_newid_and_property_functions()
    {
        var user = new Dictionary<string, object?> { ["my-prop"] = "val", ["Key"] = "my-prop", ["Age"] = 7 };
        var result = SqlAction.Parse(
            "SET Id1 = newid(); SET Id2 = NEWID(); SET P1 = property('my-prop'); SET P2 = property('user.Age'); SET P3 = property('sys.Label'); SET P4 = property(user.Key); SET P5 = p('my-prop')")
            .Apply(System, user);

        var id1 = Assert.IsType<string>(result["Id1"]);
        var id2 = Assert.IsType<string>(result["Id2"]);
        Assert.True(Guid.TryParse(id1, out _));
        Assert.True(Guid.TryParse(id2, out _));
        Assert.NotEqual(id1, id2);
        Assert.Equal("val", result["P1"]);
        Assert.Equal(7, result["P2"]);
        Assert.Equal("orig", result["P3"]);
        Assert.Equal("val", result["P4"]);
        Assert.Equal("val", result["P5"]);
    }

    [Fact]
    public void Remove_clauses_remove_user_properties_in_order()
    {
        var result = SqlAction.Parse("SET a = 1; REMOVE user.Reason; REMOVE priority; REMOVE Missing; SET Seen = Reason")
            .Apply(System, User);

        Assert.Equal(1L, result["a"]);
        Assert.False(result.ContainsKey("Reason"));
        Assert.False(result.ContainsKey("Priority"));
        Assert.Null(result["Seen"]);
        Assert.Equal(7, result["Age"]);
    }

    [Fact]
    public void Remove_quoted_and_after_set()
    {
        var user = new Dictionary<string, object?> { ["Order Type"] = "fast" };
        var result = SqlAction.Parse("REMOVE \"Order Type\"; SET Temp = 1; REMOVE Temp")
            .Apply(System, user);

        Assert.Empty(result);
    }

    [Fact]
    public void Sets_writable_system_properties_and_syncs_label_subject()
    {
        var action = SqlAction.Parse(
            "SET sys.Label = 'lbl'; " +
            "SET sys.CorrelationId = newid(); " +
            "SET sys.To = 'dest'; " +
            "SET sys.ReplyTo = 'reply'; " +
            "SET sys.ReplyToSessionId = 'rsid'; " +
            "SET sys.SessionId = 'sid'; " +
            "SET sys.ContentType = 'application/json'; " +
            "SET sys.MessageId = 'mid-2'; " +
            "SET sys.PartitionKey = 'pk-2'; " +
            "SET sys.TimeToLive = '00:05:00'; " +
            "SET sys.ScheduledEnqueueTimeUtc = '2030-01-02T03:04:05Z'; " +
            "SET CopiedSubject = sys.Subject");

        Assert.True(action.ModifiesSystemProperties);
        var (sys, usr) = action.ApplyAll(System, User);

        Assert.Equal("lbl", sys["Label"]);
        Assert.Equal("lbl", sys["Subject"]);
        Assert.Equal("lbl", usr["CopiedSubject"]);
        Assert.True(Guid.TryParse(Assert.IsType<string>(sys["CorrelationId"]), out _));
        Assert.Equal("dest", sys["To"]);
        Assert.Equal("reply", sys["ReplyTo"]);
        Assert.Equal("rsid", sys["ReplyToSessionId"]);
        Assert.Equal("sid", sys["SessionId"]);
        Assert.Equal("application/json", sys["ContentType"]);
        Assert.Equal("mid-2", sys["MessageId"]);
        Assert.Equal("pk-2", sys["PartitionKey"]);
        Assert.Equal(TimeSpan.FromMinutes(5), sys["TimeToLive"]);
        Assert.Equal(new DateTime(2030, 1, 2, 3, 4, 5, DateTimeKind.Utc), sys["ScheduledEnqueueTimeUtc"]);
        Assert.Equal("orig", System["Label"]);
    }

    [Fact]
    public void Sets_subject_syncs_label_and_null_clears_system_properties()
    {
        var initialSystem = new Dictionary<string, object?>
        {
            ["Label"] = "old",
            ["Subject"] = "old",
            ["CorrelationId"] = "c1",
            ["TimeToLive"] = TimeSpan.FromMinutes(1),
            ["ScheduledEnqueueTimeUtc"] = new DateTime(2028, 1, 1, 0, 0, 0, DateTimeKind.Utc),
        };
        var (sys, _) = SqlAction.Parse(
            "SET sys.Subject = 'new-subj'; SET sys.CorrelationId = NULL; SET sys.TimeToLive = NULL; SET sys.ScheduledEnqueueTimeUtc = NULL")
            .ApplyAll(initialSystem, User);

        Assert.Equal("new-subj", sys["Subject"]);
        Assert.Equal("new-subj", sys["Label"]);
        Assert.False(sys.ContainsKey("CorrelationId"));
        Assert.False(sys.ContainsKey("TimeToLive"));
        Assert.False(sys.ContainsKey("ScheduledEnqueueTimeUtc"));
    }

    [Fact]
    public void Sets_timetolive_from_iso8601_duration()
    {
        var (sys, _) = SqlAction.Parse("SET sys.TimeToLive = 'PT2M30S'").ApplyAll(System, User);
        Assert.Equal(TimeSpan.FromSeconds(150), sys["TimeToLive"]);
    }

    // --- invalid / unsupported syntax ---

    [Theory]
    [InlineData("")]
    [InlineData("Priority = 1")]                    // missing SET/REMOVE
    [InlineData("SET Priority")]                    // missing '='
    [InlineData("SET Priority =")]                  // missing value
    [InlineData("SET sys.SequenceNumber = 1")]      // read-only sys.* target
    [InlineData("SET sys.EnqueuedTimeUtc = '2026-01-01T00:00:00Z'")]
    [InlineData("SET sys.DeliveryCount = 1")]
    [InlineData("SET sys.Size = 100")]
    [InlineData("SET sys.LockedUntilUtc = '2026-01-01T00:00:00Z'")]
    [InlineData("SET sys.UnknownProp = 'x'")]
    [InlineData("REMOVE sys.Label")]                // REMOVE rejects sys.*
    [InlineData("REMOVE")]                          // missing target
    [InlineData("SET Priority = 1 Priority = 2")]   // missing ';'
    [InlineData("SET Priority = 1 REMOVE Temp")]    // missing ';'
    [InlineData("SET Priority = --5")]              // double sign
    [InlineData("SET Priority = +")]                // dangling sign
    [InlineData("SET Priority = newid(1)")]         // bad arity
    [InlineData("SET Priority = property()")]       // bad arity
    [InlineData("SET Priority = property('a','b')")]// bad arity
    [InlineData("SET Priority = foo()")]            // unknown function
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
    public void Parenthesis_nesting_limit_is_enforced()
        => Assert.Throws<SqlParseException>(() => SqlAction.Parse("SET a = " + new string('(', 65) + "1" + new string(')', 65)));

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
