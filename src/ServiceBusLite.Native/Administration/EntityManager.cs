using System.Xml;
using System.Xml.Linq;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Management;

namespace ServiceBusLite.Administration;

internal sealed class EntityManager(QueueMetadataStore store) : IEntityManager
{
    public async Task<EntitySnapshot> GetAsync(EntityTarget target, CancellationToken cancellationToken)
    {
        var snapshot = await Execute(target, Snapshot, cancellationToken);
        if (target.Kind != EntityKind.Subscription)
        {
            return snapshot;
        }

        var rules = await new RuleManager(store).GetAsync(target, cancellationToken);
        if (rules.Version != snapshot.Version)
        {
            throw Stale();
        }

        return snapshot with { Rules = rules.Rules };
    }

    public Task<EntitySnapshot> CreateAsync(CreateEntity request, CancellationToken cancellationToken) =>
        Execute(request?.Target, target =>
        {
            if (target.Name is "." or ".." || target.Name.IndexOfAny(['?', '#', '%']) >= 0 ||
                target.Name.Length > (target.Kind == EntityKind.Subscription ? 50 : 260))
            {
                throw Invalid("Invalid entity name.");
            }

            XmlConvert.VerifyXmlChars(target.Name);
            if (target.Topic is { } parent)
            {
                Check(new(EntityKind.Topic, parent), request!.ParentVersion);
            }
            else if (request!.ParentVersion is not null)
            {
                throw Invalid("Only subscriptions have a parent topic.");
            }

            return Save(target, request.Settings ?? new(null), create: true);
        }, cancellationToken);

    public Task<EntitySnapshot> UpdateAsync(UpdateEntity request, CancellationToken cancellationToken) =>
        Execute(request?.Target, target =>
        {
            var current = Check(target, request!.Version);
            return Save(current.Target, request.Settings ?? throw Invalid("Settings are required."), create: false);
        }, cancellationToken);

    public Task DeleteAsync(DeleteEntity request, CancellationToken cancellationToken) =>
        Execute(request?.Target, target =>
        {
            var current = Check(target, request!.Version);
            if (request.Confirmation != current.Target.Name)
            {
                throw Invalid("Type the exact entity name to confirm deletion.");
            }

            RequireSuccess(target.Kind switch
            {
                EntityKind.Queue => store.TryRemove(target.Name) ? TopicMutationResult.Success : TopicMutationResult.NotFound,
                EntityKind.Topic => store.TryRemoveTopic(target.Name),
                _ => store.TryRemoveSubscription(target.Topic!, target.Name)
            });
            return true;
        }, cancellationToken);

    private EntitySnapshot Check(EntityTarget target, string? version)
    {
        var current = Snapshot(target);
        if (current.ConfigurationOwned)
        {
            throw Invalid("Configured topics and their children are read-only.");
        }

        if (string.IsNullOrEmpty(version))
        {
            throw Invalid("A version is required.");
        }

        if (current.Version != version)
        {
            throw Stale();
        }

        return current;
    }

    private EntitySnapshot Snapshot(EntityTarget target)
    {
        if (target.Kind == EntityKind.Queue)
        {
            var queue = store.Get(target.Name) ?? throw Missing();
            var options = QueueMetadataOptionsMapper.Parse(queue.DescriptionXml);
            return new(new(EntityKind.Queue, queue.Name),
                new(options.DefaultTimeToLive, options.MaxDeliveryCount, options.LockDuration, options.DeadLetterOnExpiration,
                    options.Status.ToString()),
                false, store.VersionOf(queue.Name));
        }

        var topic = store.GetTopic(target.Topic ?? target.Name) ?? throw Missing();
        if (target.Kind == EntityKind.Topic)
        {
            return new(new(EntityKind.Topic, topic.Name),
                new(topic.Configuration.Properties.DefaultMessageTimeToLive,
                    Status: topic.Configuration.Properties.Status.ToString()),
                store.IsConfigurationReadOnly(topic), store.VersionOf(topic.Name));
        }

        var subscription = FindSubscription(topic, target.Name);
        var properties = subscription.Properties;
        return new(new(EntityKind.Subscription, subscription.Name, topic.Name),
            new(properties.DefaultMessageTimeToLive, properties.MaxDeliveryCount, properties.LockDuration,
                properties.DeadLetteringOnMessageExpiration, properties.Status.ToString()),
            store.IsConfigurationReadOnly(topic), store.VersionOf(topic.Name, subscription.Name));
    }

    private EntitySnapshot Save(EntityTarget target, EntitySettings settings, bool create)
    {
        var name = target.Name;
        var requestedStatus = ParseStatus(target.Kind, settings.Status);
        switch (target.Kind)
        {
            case EntityKind.Queue:
                var xml = Patch("QueueDescription", create ? null : store.Get(name)!.DescriptionXml, settings, requestedStatus);
                var options = QueueMetadataOptionsMapper.Parse(xml);
                QueueMetadataOptionsMapper.NormalizeForwarding(xml, options);
                var queue = new QueueMetadata(name, xml.ToString(SaveOptions.DisableFormatting));
                if (!(create ? store.TryAdd(queue) : store.TryUpdate(queue)))
                {
                    throw create ? Duplicate() : Missing();
                }

                break;
            case EntityKind.Topic:
                if (settings.MaxDeliveryCount.HasValue || settings.LockDuration.HasValue ||
                    settings.DeadLetterOnExpiration.HasValue)
                {
                    throw Invalid("Topics support only default time to live and status.");
                }

                var topic = TopicMetadataOptionsMapper.FromDescription(name,
                    Patch("TopicDescription", create ? null : store.GetTopic(name)!.DescriptionXml, settings, requestedStatus));
                RequireSuccess(create ? store.TryAddTopic(topic) : store.TryUpdateTopic(topic));
                break;
            case EntityKind.Subscription:
                var parent = target.Topic!;
                var previous = create ? null : FindSubscription(store.GetTopic(parent)!, name).Properties;
                var properties = new SubscriptionProperties(
                    settings.DeadLetterOnExpiration ?? previous?.DeadLetteringOnMessageExpiration,
                    settings.DefaultTimeToLive ?? previous?.DefaultMessageTimeToLive,
                    settings.LockDuration ?? previous?.LockDuration,
                    settings.MaxDeliveryCount ?? previous?.MaxDeliveryCount,
                    previous?.RequiresSession, previous?.ForwardDeadLetteredMessagesTo, previous?.ForwardTo,
                    requestedStatus ?? previous?.Status ?? MessagingStatus.Active,
                    previous?.UserMetadata, previous?.EnableBatchedOperations,
                    previous?.DeadLetteringOnFilterEvaluationExceptions);
                // Materialize the default rule so SDK clients can list and remove it. Updates retain existing rules.
                var subscription = new SubscriptionConfiguration(name, properties,
                    create ? [new(Broker.Routing.Rule.DefaultName, new SqlRuleFilter("1=1"), null)] : []);
                var parsed = SubscriptionRuleXmlParser.ParseSubscription(name,
                    SubscriptionRuleAdministration.SerializeSubscription(subscription), store.SqlOptions);
                RequireSuccess(create ? store.TryAddSubscription(parent, parsed) : store.TryUpdateSubscription(parent, parsed));
                break;
        }
        return Snapshot(target);
    }

    private static XElement Patch(string root, string? original, EntitySettings settings, MessagingStatus? requestedStatus)
    {
        var ns = QueueMetadataStore.ServiceBusNamespace;
        var xml = original is null ? new XElement(ns + root) : XElement.Parse(original, LoadOptions.PreserveWhitespace);
        if (settings.LockDuration is { } duration)
        {
            xml.SetElementValue(ns + "LockDuration", XmlConvert.ToString(duration));
        }

        if (settings.DefaultTimeToLive is { } ttl)
        {
            xml.SetElementValue(ns + "DefaultMessageTimeToLive", XmlConvert.ToString(ttl));
        }

        if (settings.DeadLetterOnExpiration is { } deadLetter)
        {
            xml.SetElementValue(ns + "DeadLetteringOnMessageExpiration", XmlConvert.ToString(deadLetter));
        }

        if (settings.MaxDeliveryCount is { } count)
        {
            xml.SetElementValue(ns + "MaxDeliveryCount", count);
        }

        if (requestedStatus is { } status)
        {
            xml.SetElementValue(ns + "Status", status.ToString());
        }

        return xml;
    }

    private static MessagingStatus? ParseStatus(EntityKind kind, string? text)
    {
        if (text is null)
        {
            return null;
        }

        var status = kind switch
        {
            EntityKind.Queue => MessagingStatusParser.ParseQueue(text),
            EntityKind.Topic => MessagingStatusParser.ParseTopic(text),
            EntityKind.Subscription => MessagingStatusParser.ParseSubscription(text),
            _ => throw Invalid("Invalid entity target.")
        };
        if (!string.Equals(text, status.ToString(), StringComparison.Ordinal))
        {
            throw Invalid("Status names are case-sensitive: Active, Disabled, SendDisabled or ReceiveDisabled.");
        }

        return status;
    }

    private Task<T> Execute<T>(EntityTarget? target, Func<EntityTarget, T> action, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (target is null || !Enum.IsDefined(target.Kind) || !QueueMetadataStore.IsValidEntityName(target.Name) ||
            (target.Kind == EntityKind.Subscription
                ? target.Topic is null || !QueueMetadataStore.IsValidEntityName(target.Topic)
                : target.Topic is not null))
        {
            throw Invalid("Invalid entity target.");
        }

        try
        {
            return Task.FromResult(store.WithMetadataLock(() =>
            {
                cancellationToken.ThrowIfCancellationRequested();
                return action(target);
            }));
        }
        catch (SqliteException ex)
        {
            throw new ManagementException(AmqpStorageError.IsBusy(ex) ? ManagementError.Busy : ManagementError.Unavailable,
                "Cannot access broker metadata.");
        }
        catch (Exception ex) when (ex is XmlException or FormatException or OverflowException or ArgumentException or InvalidOperationException or NotSupportedException)
        {
            throw Invalid(ex is ArgumentException && ex.Message.Contains("forwarding", StringComparison.OrdinalIgnoreCase)
                ? ex.Message
                : "Invalid entity settings. Durations and maximum deliveries must be positive.");
        }
    }

    private static SubscriptionConfiguration FindSubscription(TopicMetadata topic, string name) =>
        topic.Configuration.Subscriptions.FirstOrDefault(s => s.Name.Equals(name, StringComparison.OrdinalIgnoreCase))
        ?? throw Missing();

    private static void RequireSuccess(TopicMutationResult result)
    {
        if (result == TopicMutationResult.AlreadyExists)
        {
            throw Duplicate();
        }

        if (result == TopicMutationResult.ConfigurationOwned)
        {
            throw Invalid("Configured topics and their children are read-only.");
        }

        if (result != TopicMutationResult.Success)
        {
            throw Missing();
        }
    }

    private static ManagementException Invalid(string message) => new(ManagementError.InvalidRequest, message);
    private static ManagementException Stale() => new(ManagementError.StaleTarget, "Entity changed. Refresh before trying again.");
    private static ManagementException Duplicate() => Invalid("An entity with this name already exists.");
    private static ManagementException Missing() => new(ManagementError.NotFound, "Entity or parent topic not found.");
}
