
using Amqp;
using Amqp.Framing;
using Amqp.Listener;
using ServiceBusLite.Security;

namespace ServiceBusLite;
internal delegate SasTokenValidation ValidateCbsToken(string? type, string? audience, string? token, DateTimeOffset now);

internal sealed class CbsLinkProcessor : ILinkProcessor
{
    private const int MaxPendingResponses = 100;
    private readonly Lock _sync = new();
    private readonly Dictionary<Session, CbsSession> _sessions = [];
    private readonly ValidateCbsToken? _validator;
    private readonly ConnectionAuthorizations? _authorizations;
    private readonly TransactionCoordinator? _transactions;
    private readonly TimeProvider _timeProvider;

    internal CbsLinkProcessor(ValidateCbsToken? validator = null, ConnectionAuthorizations? authorizations = null,
        TransactionCoordinator? transactions = null, TimeProvider? timeProvider = null)
    {
        _validator = validator;
        _authorizations = authorizations;
        _transactions = transactions;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    public void Process(AttachContext attachContext)
    {
        var attach = attachContext.Attach;
        if (!attach.Role && attach.Target is Amqp.Transactions.Coordinator)
        {
            if (_transactions is null)
            {
                attachContext.Complete(new Error(ErrorCode.NotAllowed)
                {
                    Description = "Transactions are not enabled."
                });
                return;
            }
            _transactions.Attach(attachContext);
            return;
        }
        var address = attach.Role
            ? (attach.Source as Source)?.Address
            : (attach.Target as Target)?.Address;
        if (address != "$cbs")
        {
            attachContext.Complete(string.IsNullOrWhiteSpace(address)
                ? new Error(ErrorCode.InvalidField) { Description = "The address field cannot be empty." }
                : new Error(ErrorCode.NotFound) { Description = $"No processor was found at {address}." });
            return;
        }

        var session = attachContext.Link.Session;
        var isResponseLink = attach.Role;
        CbsSession cbsSession;
        lock (_sync)
        {
            if (!_sessions.TryGetValue(session, out cbsSession!))
            {
                cbsSession = new CbsSession(this, session);
                _sessions.Add(session, cbsSession);
            }

            cbsSession.AddLink(attachContext.Link, isResponseLink);
        }

        attachContext.Complete(new CbsLinkEndpoint(cbsSession, isResponseLink), isResponseLink ? 0 : 100);
    }

    private (int StatusCode, string StatusDescription) Validate(MessageContext context, Session session)
    {
        if (_validator is null)
        {
            return (202, "Accepted");
        }

        var message = context.Message;
        var operation = message.ApplicationProperties?["operation"] as string;
        if (!string.Equals(operation, "put-token", StringComparison.Ordinal))
        {
            return (400, "Bad Request");
        }

        var tokenType = message.ApplicationProperties?["type"] as string;
        var audience = message.ApplicationProperties?["name"] as string;
        var token = message.Body switch
        {
            string text => text,
            byte[] bytes => System.Text.Encoding.UTF8.GetString(bytes),
            ArraySegment<byte> bytes => System.Text.Encoding.UTF8.GetString(bytes.AsSpan()),
            _ => null
        };

        SasTokenValidation validation;
        try
        {
            validation = _validator(tokenType, audience, token, _timeProvider.GetUtcNow());
        }
        catch (Exception)
        {
            // Treat malformed input as an authentication failure without reflecting token data.
            return (401, "Unauthorized");
        }

        if (!validation.IsValid || validation.Grant is null)
        {
            return (401, "Unauthorized");
        }

        if (session.Connection is { } connection)
        {
            _authorizations?.AddGrant(connection, validation.Grant);
        }
        else
        {
            return (401, "Unauthorized");
        }

        return (202, "Accepted");
    }

    private void Remove(Session session, CbsSession cbsSession)
    {
        lock (_sync)
        {
            if (_sessions.TryGetValue(session, out var current) &&
                ReferenceEquals(current, cbsSession) && cbsSession.IsEmpty)
            {
                _sessions.Remove(session);
            }
        }
    }

    private sealed class CbsSession(CbsLinkProcessor owner, Session session)
    {
        private readonly Lock _sync = new();
        private readonly Queue<Message> _pendingResponses = new();
        private ListenerLink? _requestLink;
        private ListenerLink? _responseLink;
        private int _responseCredit;

        public bool IsEmpty
        {
            get
            {
                lock (_sync)
                {
                    return _requestLink is null && _responseLink is null;
                }
            }
        }

        public void AddLink(ListenerLink link, bool isResponseLink)
        {
            lock (_sync)
            {
                if (isResponseLink)
                {
                    _responseLink = link;
                }
                else
                {
                    _requestLink = link;
                }
            }
        }

        public void OnRequest(MessageContext context)
        {
            var response = new Message
            {
                Properties = new Properties(),
                ApplicationProperties = new ApplicationProperties()
            };
            if (context.Message.Properties?.GetMessageId() is { } messageId)
            {
                response.Properties.SetCorrelationId(messageId);
            }

            var (statusCode, statusDescription) = owner.Validate(context, session);
            response.ApplicationProperties["status-code"] = statusCode;
            response.ApplicationProperties["status-description"] = statusDescription;
            Error? error = null;
            lock (_sync)
            {
                if (_responseLink is { IsClosed: false } link && _responseCredit > 0)
                {
                    link.SendMessage(response);
                    _responseCredit--;
                }
                else if (_pendingResponses.Count < MaxPendingResponses)
                {
                    _pendingResponses.Enqueue(response);
                }
                else
                {
                    error = new Error(ErrorCode.ResourceLimitExceeded);
                }
            }

            if (error is null)
            {
                context.Complete();
            }
            else
            {
                context.Complete(error);
            }
        }

        public void OnFlow(FlowContext flowContext)
        {
            lock (_sync)
            {
                if (!ReferenceEquals(flowContext.Link, _responseLink))
                {
                    return;
                }

                _responseCredit = (int)Math.Clamp((long)_responseCredit + flowContext.Messages, 0, int.MaxValue);
                while (_responseCredit > 0 && _pendingResponses.TryDequeue(out var response))
                {
                    flowContext.Link.SendMessage(response);
                    _responseCredit--;
                }
            }
        }

        public void OnLinkClosed(ListenerLink link)
        {
            lock (_sync)
            {
                if (ReferenceEquals(link, _requestLink))
                {
                    _requestLink = null;
                }

                if (ReferenceEquals(link, _responseLink))
                {
                    _responseLink = null;
                    _responseCredit = 0;
                }
            }

            owner.Remove(session, this);
        }
    }

    private sealed class CbsLinkEndpoint(CbsSession cbsSession, bool isResponseLink) : LinkEndpoint
    {
        public override void OnMessage(MessageContext messageContext)
        {
            if (isResponseLink)
            {
                messageContext.Complete(new Error(ErrorCode.NotAllowed));
                return;
            }

            cbsSession.OnRequest(messageContext);
        }

        public override void OnFlow(FlowContext flowContext)
        {
            if (isResponseLink)
            {
                cbsSession.OnFlow(flowContext);
            }
        }

        public override void OnDisposition(DispositionContext dispositionContext) => dispositionContext.Complete();

        public override void OnLinkClosed(ListenerLink link, Error error) => cbsSession.OnLinkClosed(link);
    }
}
