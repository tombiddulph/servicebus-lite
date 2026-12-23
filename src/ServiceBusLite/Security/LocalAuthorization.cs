
using System.Runtime.CompilerServices;
using Amqp;
using Amqp.Framing;
using Amqp.Listener;
using Amqp.Types;

namespace ServiceBusLite.Security;
internal sealed class ConnectionAuthorizations : ConnectionAuthorizations<Connection>;

internal class ConnectionAuthorizations<TConnection> where TConnection : class
{
    // Only the lifetime and reference identity of the connection matter here.
    // Never key grants by a peer-supplied container name or address.
    private readonly ConditionalWeakTable<TConnection, ConnectionAuthorization> _connections = [];

    internal void AddGrant(TConnection connection, SasGrant grant)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(grant);
        _connections.GetOrCreateValue(connection).Add(grant);
    }

    internal bool IsAuthorized(TConnection? connection, string address, SasRights required, DateTimeOffset now)
    {
        if (connection is null || !_connections.TryGetValue(connection, out var authorization))
        {
            return false;
        }

        return authorization.IsAuthorized(address, required, now);
    }

    private sealed class ConnectionAuthorization
    {
        private readonly Lock _sync = new();
        private readonly List<SasGrant> _grants = [];

        public void Add(SasGrant grant)
        {
            lock (_sync)
            {
                _grants.RemoveAll(existing =>
                    existing.ScopePath.Equals(grant.ScopePath, StringComparison.OrdinalIgnoreCase) &&
                    existing.Rights == grant.Rights);
                _grants.Add(grant);
            }
        }

        public bool IsAuthorized(string address, SasRights required, DateTimeOffset now)
        {
            lock (_sync)
            {
                _grants.RemoveAll(grant => grant.ExpiresOn <= now);
                foreach (var grant in _grants)
                {
                    if (grant.Covers(address, required, now))
                    {
                        return true;
                    }
                }

                return false;
            }
        }
    }
}

internal class LocalAuthorizer<TConnection>(ConnectionAuthorizations<TConnection> authorizations, TimeProvider timeProvider)
    where TConnection : class
{
    internal ConnectionAuthorizations<TConnection> Authorizations => authorizations;

    internal bool IsAuthorized(TConnection? connection, string address, SasRights required) =>
        authorizations.IsAuthorized(connection, address, required, timeProvider.GetUtcNow());
}

internal sealed class LocalAuthorizer(ConnectionAuthorizations authorizations, TimeProvider timeProvider)
    : LocalAuthorizer<Connection>(authorizations, timeProvider)
{
    internal static Error UnauthorizedError() =>
        new(ErrorCode.UnauthorizedAccess) { Description = "Unauthorized." };
}

internal sealed class AuthorizingMessageProcessor(
    IMessageProcessor inner,
    LocalAuthorizer authorizer,
    string address) : IMessageProcessor
{
    public int Credit => inner.Credit;

    public void Process(MessageContext messageContext)
    {
        if (!authorizer.IsAuthorized(messageContext.Link.Session.Connection, address, SasRights.Send))
        {
            messageContext.Complete(LocalAuthorizer.UnauthorizedError());
            return;
        }

        inner.Process(messageContext);
    }
}

internal sealed class AuthorizingMessageSource(
    IMessageSource inner,
    LocalAuthorizer authorizer,
    string address,
    Action? releaseSession) : IMessageSource
{
    private void CloseUnauthorized(ListenerLink link, Error error)
    {
        try
        {
            // A peer can reattach as soon as it sees the detach. The normal
            // closed callback also calls Release, which is idempotent.
            releaseSession?.Invoke();
        }
        finally
        {
            link.Close(TimeSpan.Zero, error);
        }
    }

    public async Task<ReceiveContext> GetMessageAsync(ListenerLink link)
    {
        if (!authorizer.IsAuthorized(link.Session.Connection, address, SasRights.Listen))
        {
            CloseUnauthorized(link, LocalAuthorizer.UnauthorizedError());
            return null!;
        }

        return await inner.GetMessageAsync(link).ConfigureAwait(false);
    }

    public void DisposeMessage(ReceiveContext receiveContext, DispositionContext dispositionContext)
    {
        var link = dispositionContext.Link;
        // AMQPNetLite releases pending deliveries after notifying link closure.
        // Only that cleanup can bypass Listen; a live peer can also send Released.
        if ((link.IsClosed && dispositionContext.DeliveryState is Released) ||
            authorizer.IsAuthorized(link.Session.Connection, address, SasRights.Listen))
        {
            inner.DisposeMessage(receiveContext, dispositionContext);
            return;
        }

        using var message = receiveContext.Message;
        var error = LocalAuthorizer.UnauthorizedError();
        // Already-settled dispositions cannot receive a rejection; signal the
        // failure on the link too, leaving the connection available for renewal.
        link.DisposeMessage(message, new Rejected { Error = error }, true);
        CloseUnauthorized(link, error);
    }
}

internal sealed class AuthorizingRequestProcessor(
    IRequestProcessor inner,
    LocalAuthorizer authorizer,
    string address) : IRequestProcessor
{
    public int Credit => inner.Credit;

    public void Process(RequestContext requestContext)
    {
        var required = RequiredRight(requestContext.Message);
        if (!authorizer.IsAuthorized(requestContext.Link.Session.Connection, address, required))
        {
            var properties = new ApplicationProperties
            {
                ["statusCode"] = 401,
                ["statusDescription"] = "Unauthorized",
                ["errorCondition"] = new Symbol(ErrorCode.UnauthorizedAccess)
            };
            ManagementResponse.Complete(requestContext, [], properties);
            return;
        }

        inner.Process(requestContext);
    }

    private static SasRights RequiredRight(Message request)
    {
        var operation = request.ApplicationProperties?["operation"] as string;
        return operation switch
        {
            "com.microsoft:schedule-message" or "com.microsoft:cancel-scheduled-message" => SasRights.Send,
            "com.microsoft:peek-message" or "com.microsoft:receive-by-sequence-number" or
                "com.microsoft:renew-lock" or "com.microsoft:update-disposition" or
                "com.microsoft:renew-session-lock" or "com.microsoft:get-session-state" or
                "com.microsoft:set-session-state" or "com.microsoft:get-message-sessions" => SasRights.Listen,
            _ => SasRights.Manage
        };
    }
}
