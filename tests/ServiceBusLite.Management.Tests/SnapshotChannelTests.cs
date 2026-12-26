using ServiceBusLite.Fixtures;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;
using Xunit;
using static ServiceBusLite.Fixtures.ManagementExamples;

namespace ServiceBusLite.Management.Tests;

public sealed class SnapshotChannelTests
{
    private static string NewInstance() => $"sc-{Guid.NewGuid():N}"[..16];

    [Fact]
    public async Task Snapshot_commands_round_trip_and_validate_names_and_confirmation()
    {
        var instance = NewInstance();
        var services = new LocalTestServices();
        services.Snapshots.Add(new SnapshotInfo("existing", Now, 2, 1, 3, 4));
        var server = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = instance,
            Reader = services
        });
        await using (server)
        {
            await using var client = await LocalManagementClient.ConnectAsync(
                new LocalManagementClientOptions { Instance = instance });
            Assert.True(client.Capabilities.HasFlag(LocalManagementCapabilities.Snapshots));

            var listed = await client.ListSnapshotsAsync(default);
            Assert.Equal("existing", Assert.Single(listed).Name);

            var saved = await client.SaveSnapshotAsync(new SnapshotRequest("base-1"), default);
            Assert.Equal("base-1", saved.Name);
            Assert.Equal(3, saved.MessageCount);
            Assert.Equal("base-1", services.LastSnapshot?.Name);

            await client.RestoreSnapshotAsync(new RestoreSnapshotRequest("base-1", "base-1"), default);
            var missing = await Assert.ThrowsAsync<ManagementException>(() =>
                client.RestoreSnapshotAsync(new RestoreSnapshotRequest("missing", "missing"), default));
            Assert.Equal(ManagementError.NotFound, missing.Error);

            var mismatch = await Assert.ThrowsAsync<ManagementException>(() =>
                client.RestoreSnapshotAsync(new RestoreSnapshotRequest("base-1", "wrong"), default));
            Assert.Equal(ManagementError.InvalidRequest, mismatch.Error);

            foreach (var invalid in new[] { "", "../escape", "with space", "has.dot", new string('a', 65) })
            {
                var save = await Assert.ThrowsAsync<ManagementException>(() =>
                    client.SaveSnapshotAsync(new SnapshotRequest(invalid), default));
                Assert.Equal(ManagementError.InvalidRequest, save.Error);

                var restore = await Assert.ThrowsAsync<ManagementException>(() =>
                    client.RestoreSnapshotAsync(new RestoreSnapshotRequest(invalid, invalid), default));
                Assert.Equal(ManagementError.InvalidRequest, restore.Error);

                var delete = await Assert.ThrowsAsync<ManagementException>(() =>
                    client.DeleteSnapshotAsync(new DeleteSnapshotRequest(invalid), default));
                Assert.Equal(ManagementError.InvalidRequest, delete.Error);
            }

            await client.DeleteSnapshotAsync(new DeleteSnapshotRequest("base-1"), default);
            var deleted = await Assert.ThrowsAsync<ManagementException>(() =>
                client.DeleteSnapshotAsync(new DeleteSnapshotRequest("base-1"), default));
            Assert.Equal(ManagementError.NotFound, deleted.Error);

            Assert.Contains("list", services.SnapshotCalls);
            Assert.Contains("save:base-1", services.SnapshotCalls);
            Assert.Contains("restore:base-1", services.SnapshotCalls);
            Assert.Contains("delete:base-1", services.SnapshotCalls);
        }
    }

    [Fact]
    public async Task Snapshot_capability_is_absent_without_a_snapshot_manager()
    {
        var instance = NewInstance();
        await using var server = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = instance,
            Reader = new ManagementExamples()
        });
        await using var client = await LocalManagementClient.ConnectAsync(
            new LocalManagementClientOptions { Instance = instance });
        Assert.False(client.Capabilities.HasFlag(LocalManagementCapabilities.Snapshots));
        await Assert.ThrowsAsync<NotSupportedException>(() => client.ListSnapshotsAsync(default));
        await Assert.ThrowsAsync<NotSupportedException>(() =>
            client.RestoreSnapshotAsync(new RestoreSnapshotRequest("base", "base"), default));
    }

    [Theory]
    [InlineData("a", true)]
    [InlineData("Orders-2026_v1", true)]
    [InlineData("", false)]
    [InlineData("../escape", false)]
    [InlineData("has space", false)]
    [InlineData("has/slash", false)]
    [InlineData("has.dot", false)]
    public void Snapshot_rules_bound_names(string name, bool valid)
    {
        Assert.Equal(valid, SnapshotRules.IsValidName(name));
    }

    [Fact]
    public void Snapshot_rules_bound_length()
    {
        Assert.True(SnapshotRules.IsValidName(new string('a', SnapshotRules.MaxNameLength)));
        Assert.False(SnapshotRules.IsValidName(new string('a', SnapshotRules.MaxNameLength + 1)));
        Assert.Equal(32, SnapshotRules.MaxSnapshots);
    }
}
