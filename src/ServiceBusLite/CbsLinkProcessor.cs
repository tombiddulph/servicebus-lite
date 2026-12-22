namespace ServiceBusLite;

using Amqp;
using Amqp.Framing;
using Amqp.Listener;

internal sealed class CbsLinkProcessor : ILinkProcessor
{
    private const int MaxPendingResponses = 100;
    private readonly object _sync = new();
    private readonly Dictionary<Session, CbsSession> _sessions = new();

    public void Process(AttachContext attachContext)
    {
        var attach = attachContext.Attach;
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
        private readonly object _sync = new();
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
                    _responseLink = link;
                else
                    _requestLink = link;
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
                response.Properties.SetCorrelationId(messageId);

            response.ApplicationProperties["status-code"] = 202;
            response.ApplicationProperties["status-description"] = "Accepted";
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
                context.Complete();
            else
                context.Complete(error);
        }

        public void OnFlow(FlowContext flowContext)
        {
            lock (_sync)
            {
                if (!ReferenceEquals(flowContext.Link, _responseLink))
                    return;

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
                    _requestLink = null;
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
                cbsSession.OnFlow(flowContext);
        }

        public override void OnDisposition(DispositionContext dispositionContext) => dispositionContext.Complete();

        public override void OnLinkClosed(ListenerLink link, Error error) => cbsSession.OnLinkClosed(link);
    }
}
