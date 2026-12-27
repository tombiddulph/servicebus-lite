using Xunit;

namespace ServiceBusLite.Mcp.Tests;

public sealed class InstanceSelectionTests
{
    [Fact]
    public void Explicit_instance_is_selected()
    {
        Assert.True(
            Program.TrySelectInstance(
                ["--instance", "broker-1"],
                null,
                out var instance,
                out var error
            )
        );
        Assert.Equal("broker-1", instance);
        Assert.Empty(error);
    }

    [Fact]
    public void Existing_environment_is_preserved_and_conflicts_fail()
    {
        Assert.True(Program.TrySelectInstance([], "broker-1", out var instance, out _));
        Assert.Equal("broker-1", instance);
        Assert.True(
            Program.TrySelectInstance(["--instance", "broker-1"], "broker-1", out _, out _)
        );
        Assert.False(
            Program.TrySelectInstance(["--instance", "broker-2"], "broker-1", out _, out var error)
        );
        Assert.Contains("conflicts", error);
    }

    [Theory]
    [InlineData("--instance", "bad instance")]
    [InlineData("--other", "broker")]
    [InlineData("--instance", "")]
    public void Invalid_arguments_fail(string option, string value)
    {
        Assert.False(Program.TrySelectInstance([option, value], null, out _, out var error));
        Assert.NotEmpty(error);
    }

    [Fact]
    public void Missing_value_fails()
    {
        Assert.False(Program.TrySelectInstance(["--instance"], null, out _, out _));
    }
}
