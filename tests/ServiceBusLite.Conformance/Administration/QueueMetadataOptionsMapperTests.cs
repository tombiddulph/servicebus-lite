using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using Xunit;

namespace ServiceBusLite.Conformance.Administration;

public sealed class QueueMetadataOptionsMapperTests
{
    private const string ServiceBusNamespace =
        "http://schemas.microsoft.com/netservices/2010/10/servicebus/connect";

    [Fact]
    public void Missing_properties_use_broker_defaults()
    {
        var options = QueueMetadataOptionsMapper.Parse(
            $"""<QueueDescription xmlns="{ServiceBusNamespace}"/>""");

        Assert.Null(options.DefaultTimeToLive);
        Assert.Equal(TimeSpan.FromMinutes(1), options.LockDuration);
        Assert.Equal(10, options.MaxDeliveryCount);
        Assert.False(options.DeadLetterOnExpiration);
        Assert.False(options.RequiresSession);
    }

    [Fact]
    public void Maps_configured_queue_properties()
    {
        var options = QueueMetadataOptionsMapper.Parse($"""
            <QueueDescription xmlns="{ServiceBusNamespace}">
              <DefaultMessageTimeToLive>PT2H</DefaultMessageTimeToLive>
              <LockDuration>PT45S</LockDuration>
              <MaxDeliveryCount>3</MaxDeliveryCount>
              <DeadLetteringOnMessageExpiration>true</DeadLetteringOnMessageExpiration>
              <RequiresDuplicateDetection>true</RequiresDuplicateDetection>
              <DuplicateDetectionHistoryTimeWindow>PT30S</DuplicateDetectionHistoryTimeWindow>
              <RequiresSession>true</RequiresSession>
            </QueueDescription>
            """);

        Assert.Equal(TimeSpan.FromHours(2), options.DefaultTimeToLive);
        Assert.Equal(TimeSpan.FromSeconds(45), options.LockDuration);
        Assert.Equal(3, options.MaxDeliveryCount);
        Assert.True(options.DeadLetterOnExpiration);
        Assert.True(options.RequiresDuplicateDetection);
        Assert.Equal(TimeSpan.FromSeconds(30), options.DuplicateDetectionHistoryTimeWindow);
        Assert.True(options.RequiresSession);
    }

    [Fact]
    public void Enabled_duplicate_detection_without_a_window_uses_the_default()
    {
        var options = QueueMetadataOptionsMapper.Parse($"""
            <QueueDescription xmlns="{ServiceBusNamespace}">
              <RequiresDuplicateDetection>true</RequiresDuplicateDetection>
            </QueueDescription>
            """);

        Assert.True(options.RequiresDuplicateDetection);
        Assert.Equal(TimeSpan.FromMinutes(10), options.DuplicateDetectionHistoryTimeWindow);
    }

    [Fact]
    public void Maps_forwarding_targets_including_loopback_sdk_uris()
    {
        var options = QueueMetadataOptionsMapper.Parse($"""
            <QueueDescription xmlns="{ServiceBusNamespace}">
              <ForwardTo>sb://127.0.0.1:5300/target</ForwardTo>
              <ForwardDeadLetteredMessagesTo>dead-target</ForwardDeadLetteredMessagesTo>
            </QueueDescription>
            """);

        Assert.Equal("target", options.ForwardTo);
        Assert.Equal("dead-target", options.ForwardDeadLetteredMessagesTo);
    }

    [Fact]
    public void Rejects_non_local_forwarding_targets()
    {
        Assert.Throws<FormatException>(() => QueueMetadataOptionsMapper.Parse($"""
            <QueueDescription xmlns="{ServiceBusNamespace}">
              <ForwardTo>sb://example.servicebus.windows.net/orders</ForwardTo>
            </QueueDescription>
            """));
    }

    [Fact]
    public void Maps_settings_from_existing_persisted_metadata_xml()
    {
        var directory = Path.Combine(Path.GetTempPath(), Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(directory);
        var databasePath = Path.Combine(directory, "queues.db");

        try
        {
            var configuration = new BrokerConfiguration("sbemulatorns",
            [
                new QueueConfiguration("orders", new QueueProperties(
                    DeadLetteringOnMessageExpiration: true,
                    DefaultMessageTimeToLive: TimeSpan.FromHours(1),
                    DuplicateDetectionHistoryTimeWindow: null,
                    LockDuration: TimeSpan.FromSeconds(30),
                    MaxDeliveryCount: 3,
                    RequiresDuplicateDetection: null,
                    RequiresSession: null,
                    ForwardDeadLetteredMessagesTo: null,
                    ForwardTo: null))
            ], [], null);
            using (var store = new QueueMetadataStore(databasePath))
                store.SeedQueues(configuration, _ => throw new Xunit.Sdk.XunitException("Unexpected warning."));

            using var reopened = new QueueMetadataStore(databasePath);
            var persisted = Assert.IsType<QueueMetadata>(reopened.Get("orders"));
            var options = QueueMetadataOptionsMapper.Parse(persisted.DescriptionXml);

            Assert.Equal(TimeSpan.FromHours(1), options.DefaultTimeToLive);
            Assert.Equal(TimeSpan.FromSeconds(30), options.LockDuration);
            Assert.Equal(3, options.MaxDeliveryCount);
            Assert.True(options.DeadLetterOnExpiration);
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    [Fact]
    public void Rejects_queue_metadata_with_the_wrong_namespace()
    {
        Assert.Throws<System.Xml.XmlException>(() =>
            QueueMetadataOptionsMapper.Parse("<QueueDescription><MaxDeliveryCount>3</MaxDeliveryCount></QueueDescription>"));
    }

    [Fact]
    public void Prohibits_dtd_processing()
    {
        var xml = $"""
            <!DOCTYPE QueueDescription [<!ENTITY value "3">]>
            <QueueDescription xmlns="{ServiceBusNamespace}"><MaxDeliveryCount>&value;</MaxDeliveryCount></QueueDescription>
            """;

        Assert.Throws<System.Xml.XmlException>(() => QueueMetadataOptionsMapper.Parse(xml));
    }
}
