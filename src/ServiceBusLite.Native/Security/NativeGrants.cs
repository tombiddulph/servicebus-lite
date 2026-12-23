using ServiceBusLite.Security;

namespace ServiceBusLite.Native.Security;

/// <summary>
/// Connection-scoped CBS grant store for the native listener. A connection must
/// be explicitly opened before token validation can record a grant, and closing
/// it removes every grant for that connection. Late validations for a closed or
/// unknown connection fail closed and never create connection state.
/// </summary>
internal sealed class NativeGrants
{
    private readonly Lock _gate = new();
    private readonly Dictionary<long, ConnectionState> _connections = [];
    private readonly ConnectionAuthorizations<ConnectionState> _authorizations = new();
    private readonly Func<string?, string?, string?, DateTimeOffset, SasTokenValidation> _validate;

    internal NativeGrants(LocalSecurityOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        if (options.Identity is { } identity)
        {
            if (options.TlsCertificate is null || options.Policies is not null ||
                options.SasNamespaceHost is not null)
            {
                throw new ArgumentException(
                    "Synthetic identity requires TLS and cannot be combined with SAS settings.", nameof(options));
            }

            _validate = identity.Validate;
            return;
        }

        if (options.Policies is { } policies)
        {
            if (options.TlsCertificate is null || string.IsNullOrWhiteSpace(options.SasNamespaceHost))
            {
                throw new ArgumentException(
                    "SAS policy validation requires a TLS certificate and expected namespace hostname.", nameof(options));
            }

            _validate = new SasTokenValidator(policies, options.SasNamespaceHost).Validate;
            return;
        }

        throw new ArgumentException(
            "Native CBS grants require a secured local security configuration.", nameof(options));
    }

    internal void Open(long connectionId)
    {
        lock (_gate)
        {
            _connections.TryAdd(connectionId, new ConnectionState());
        }
    }

    internal void Close(long connectionId)
    {
        lock (_gate)
        {
            _connections.Remove(connectionId);
        }
    }

    internal NativeCbsTokenValidation Validate(
        long connectionId,
        string? tokenType,
        string? audience,
        string? token,
        DateTimeOffset now)
    {
        lock (_gate)
        {
            if (!_connections.ContainsKey(connectionId))
            {
                return NativeCbsTokenValidation.Rejected;
            }
        }

        SasTokenValidation validation;
        try
        {
            validation = _validate(tokenType, audience, token, now);
        }
        catch (Exception)
        {
            return NativeCbsTokenValidation.Rejected;
        }

        if (!validation.IsValid || validation.Grant is not { } grant || grant.ExpiresOn <= now)
        {
            return NativeCbsTokenValidation.Rejected;
        }

        lock (_gate)
        {
            // Recheck under the lock so a concurrent close cannot be undone by
            // a validation that started while the connection was still open.
            if (!_connections.TryGetValue(connectionId, out ConnectionState? state))
            {
                return NativeCbsTokenValidation.Rejected;
            }

            _authorizations.AddGrant(state, grant);
        }

        return NativeCbsTokenValidation.Accepted;
    }

    internal bool IsAuthorized(long connectionId, string address, SasRights required, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(address);
        lock (_gate)
        {
            return _connections.TryGetValue(connectionId, out ConnectionState? state) &&
                _authorizations.IsAuthorized(state, address, required, now);
        }
    }

    private sealed class ConnectionState;
}

internal sealed class ConnectionAuthorizations<TConnection> where TConnection : class
{
    private readonly System.Runtime.CompilerServices.ConditionalWeakTable<TConnection, Grants> _grants = [];

    internal void AddGrant(TConnection connection, SasGrant grant)
    {
        ArgumentNullException.ThrowIfNull(grant);
        lock (_grants)
        {
            _grants.GetValue(connection, static _ => new Grants()).Add(grant);
        }
    }

    internal bool IsAuthorized(TConnection? connection, string address, SasRights required, DateTimeOffset now)
    {
        lock (_grants)
        {
            return connection is not null && _grants.TryGetValue(connection, out var grants) &&
                grants.IsAuthorized(address, required, now);
        }
    }

    private sealed class Grants
    {
        private readonly List<SasGrant> _grants = [];

        public void Add(SasGrant grant)
        {
            _grants.RemoveAll(existing =>
                existing.ScopePath.Equals(grant.ScopePath, StringComparison.OrdinalIgnoreCase) &&
                existing.Rights == grant.Rights);
            _grants.Add(grant);
        }

        public bool IsAuthorized(string address, SasRights required, DateTimeOffset now)
        {
            _grants.RemoveAll(grant => grant.ExpiresOn <= now);
            foreach (SasGrant grant in _grants)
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
