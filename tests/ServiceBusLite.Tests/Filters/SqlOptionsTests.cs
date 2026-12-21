using ServiceBusLite.Broker.Filters;
using Xunit;

namespace ServiceBusLite.Tests.Filters;

public sealed class SqlOptionsTests
{
    [Fact]
    public void Uses_parser_defaults_when_environment_overrides_are_absent()
    {
        var options = SqlOptions.FromEnvironment(_ => null);

        Assert.Equal(1024, options.MaxLength);
        Assert.Equal(64, options.MaxExpressions);
    }

    [Fact]
    public void Applies_valid_environment_overrides()
    {
        var values = new Dictionary<string, string?>
        {
            [SqlOptions.MaxLengthEnvironmentVariable] = "2048",
            [SqlOptions.MaxExpressionsEnvironmentVariable] = "128"
        };

        var options = SqlOptions.FromEnvironment(name => values.GetValueOrDefault(name));

        Assert.Equal(2048, options.MaxLength);
        Assert.Equal(128, options.MaxExpressions);
    }

    [Theory]
    [InlineData(SqlOptions.MaxLengthEnvironmentVariable, "0")]
    [InlineData(SqlOptions.MaxLengthEnvironmentVariable, "2")]
    [InlineData(SqlOptions.MaxLengthEnvironmentVariable, "4097")]
    [InlineData(SqlOptions.MaxLengthEnvironmentVariable, "nope")]
    [InlineData(SqlOptions.MaxExpressionsEnvironmentVariable, "0")]
    [InlineData(SqlOptions.MaxExpressionsEnvironmentVariable, "257")]
    [InlineData(SqlOptions.MaxExpressionsEnvironmentVariable, "")]
    public void Rejects_invalid_environment_overrides(string name, string value)
    {
        var exception = Assert.Throws<InvalidOperationException>(
            () => SqlOptions.FromEnvironment(variable => variable == name ? value : null));

        Assert.Contains(name, exception.Message);
    }
}
