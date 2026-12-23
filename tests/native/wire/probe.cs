#:property PublishAot=false

using System.Buffers.Binary;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Text;

return await WireProbe.RunAsync(args);

internal sealed class ProbeException(string message, Exception? inner = null) : Exception(message, inner);

internal sealed class AmqpDecodeException(string message) : Exception(message);

internal sealed class Options
{
    public required int Port { get; init; }
    public bool Verbose { get; init; }
    public bool HoldForShutdown { get; init; }
    public string? ReadyFile { get; init; }
}

internal readonly record struct AmqpSymbol(string Value);

internal sealed record AmqpRaw(byte[] Bytes);

internal sealed record AmqpDescribed(object Descriptor, object? Value);

internal sealed class AmqpMap : List<KeyValuePair<object?, object?>>;

internal static class WireProbe
{
    internal static readonly byte[] SaslHeader = [(byte)'A', (byte)'M', (byte)'Q', (byte)'P', 3, 1, 0, 0];
    internal static readonly byte[] AmqpHeader = [(byte)'A', (byte)'M', (byte)'Q', (byte)'P', 0, 1, 0, 0];
    internal const int ClientMaxFrameSize = 256 * 1024;
    internal const uint SessionWindow = 1000;
    internal const uint MaxMessageSize = 256 * 1024;

    public static TimeSpan Timeout { get; private set; } = TimeSpan.FromSeconds(10);
    public static bool Verbose { get; private set; }

    public static async Task<int> RunAsync(string[] args)
    {
        Options options;
        try
        {
            options = ParseArgs(args);
        }
        catch (ProbeException ex)
        {
            Console.Error.WriteLine($"probe: {ex.Message}");
            Console.Error.WriteLine("Usage: dotnet run --file tests/native/wire/probe.cs -c Release -- --port <loopback-port> [--verbose] [--hold-for-shutdown [--ready-file <path>]]");
            return 2;
        }

        Verbose = options.Verbose;
        Timeout = TimeSpan.FromSeconds(10);
        using var global = new CancellationTokenSource(TimeSpan.FromSeconds(options.HoldForShutdown ? 45 : 75));
        var phase = "startup";
        try
        {
            if (options.HoldForShutdown)
            {
                phase = "hold-for-shutdown";
                await HoldForShutdownAsync(options, global.Token);
                Console.WriteLine("PASS hold-for-shutdown: broker closed active and idle receiver links within timeout");
            }
            else
            {
                await RunProbeAsync(options.Port, name => phase = name, global.Token);
            }
            return 0;
        }
        catch (ProbeException ex)
        {
            Console.Error.WriteLine($"FAIL {phase}: {ex.Message}");
            return 1;
        }
        catch (Exception ex) when (ex is IOException or SocketException or EndOfStreamException)
        {
            Console.Error.WriteLine($"FAIL {phase}: {ex.GetType().Name}: {ex.Message}");
            return 1;
        }
        catch (OperationCanceledException)
        {
            Console.Error.WriteLine($"FAIL {phase}: probe exceeded its bounded overall deadline.");
            return 1;
        }
    }

    private static Options ParseArgs(string[] args)
    {
        int? port = null;
        bool verbose = false;
        bool hold = false;
        string? readyFile = null;
        for (int i = 0; i < args.Length; i++)
        {
            switch (args[i])
            {
                case "--port":
                    if (i + 1 >= args.Length || !int.TryParse(args[++i], NumberStyles.None, CultureInfo.InvariantCulture, out var parsedPort) ||
                        parsedPort is < 1 or > 65535)
                    {
                        throw new ProbeException("--port must be an integer from 1 to 65535.");
                    }
                    port = parsedPort;
                    break;
                case "--verbose":
                    verbose = true;
                    break;
                case "--hold-for-shutdown":
                    hold = true;
                    break;
                case "--ready-file":
                    if (i + 1 >= args.Length || string.IsNullOrWhiteSpace(args[++i]))
                    {
                        throw new ProbeException("--ready-file requires a path.");
                    }
                    readyFile = args[i];
                    break;
                default:
                    throw new ProbeException($"Unknown argument '{args[i]}'.");
            }
        }

        if (port is null)
        {
            throw new ProbeException("--port is required.");
        }
        if (readyFile is not null && !hold)
        {
            throw new ProbeException("--ready-file is only valid with --hold-for-shutdown.");
        }

        return new Options
        {
            Port = port.Value,
            Verbose = verbose,
            HoldForShutdown = hold,
            ReadyFile = readyFile
        };
    }

    private static async Task RunProbeAsync(int port, Action<string> setPhase, CancellationToken ct)
    {
        using var main = await RawConnection.ConnectAsync(port, ct);

        RawLink flowReceiver = null!;
        RawLink flowSender = null!;
        RawLink idleReceiver = null!;
        RawLink multiSender = null!;
        RawLink multiReceiver = null!;
        uint nextClientHandle = 8;

        await Step(setPhase, "connect-sasl-open", async () =>
        {
            // ConnectAsync already negotiated SASL ANONYMOUS, the AMQP header, Open and Begin.
            return $"container={main.ServerContainerId}, max-frame-size={main.ServerMaxFrameSize}, handle-max={main.ServerHandleMax}";
        });

        await Step(setPhase, "requires-sasl", async () =>
        {
            var rejected = await RawConnection.SendDirectAmqpHeaderAsync(port, ct);
            Require(rejected, "broker accepted a direct AMQP header without SASL ANONYMOUS negotiation.");
            return "direct AMQP header without SASL was rejected";
        });

        await Step(setPhase, "valid-attach", async () =>
        {
            var receiverSpec = new AttachSpec(nextClientHandle++, "wire-flow-recv", Receiver: true, "native-smoke");
            var senderSpec = new AttachSpec(nextClientHandle++, "wire-flow-send", Receiver: false, "native-smoke");
            var links = await main.AttachManyAsync([receiverSpec, senderSpec], ct);
            flowReceiver = links[0];
            flowSender = links[1];

            Require(flowReceiver.PeerRole == false, "receiver attach must be answered by a sender-role link.");
            Require(flowSender.PeerRole == true, "sender attach must be answered by a receiver-role link.");
            Require(string.Equals(flowReceiver.PeerSourceAddress, "native-smoke", StringComparison.Ordinal),
                $"receiver source address was '{flowReceiver.PeerSourceAddress ?? "<null>"}'.");
            Require(string.Equals(flowSender.PeerTargetAddress, "native-smoke", StringComparison.Ordinal),
                $"sender target address was '{flowSender.PeerTargetAddress ?? "<null>"}'.");
            Require(flowSender.PeerMaxMessageSize == MaxMessageSize,
                $"sender attach advertised max-message-size {flowSender.PeerMaxMessageSize?.ToString(CultureInfo.InvariantCulture) ?? "<null>"}, expected {MaxMessageSize}.");
            Require(main.Links.Count(l => l.PeerHandle == flowSender.PeerHandle) == 1 &&
                flowReceiver.PeerHandle != flowSender.PeerHandle,
                "peer link handles must be unique within the session.");
            return $"handles sender={flowSender.PeerHandle} receiver={flowReceiver.PeerHandle}, max-message-size={flowSender.PeerMaxMessageSize}";
        });

        await Step(setPhase, "flow-credit-and-settle", async () =>
        {
            await main.GrantCreditAsync(flowReceiver, 1, ct);

            var body = Encoding.UTF8.GetBytes($"wire-flow-{Guid.NewGuid():N}");
            await main.SendMessageAsync(flowSender, body, fragment: false, splitTcp: false, ct);

            var delivery = await main.ReceiveDeliveryAsync(flowReceiver, ct);
            var received = ExtractSingleDataBody(delivery.MessageBytes);
            Require(received.AsSpan().SequenceEqual(body), "delivered Data body did not match the sent bytes.");
            Require(flowReceiver.DeliveredCount == 1, $"expected 1 delivery on the receiver link, observed {flowReceiver.DeliveredCount}.");
            await main.AcceptAsync(flowReceiver, delivery.DeliveryId, ct);
            await main.DrainAsync(flowReceiver, ct);
            return $"delivered bytes={body.Length}, delivery-id={delivery.DeliveryId}";
        });

        await Step(setPhase, "flow-drain-idle", async () =>
        {
            idleReceiver = await main.AttachAsync(new AttachSpec(nextClientHandle++, "wire-drain-idle", Receiver: true, "native-smoke"), ct);
            var first = await main.DrainAsync(idleReceiver, ct);
            var second = await main.DrainAsync(idleReceiver, ct);
            Require(first.LinkCredit == 0 && second.LinkCredit == 0, "drain response must carry zero link-credit.");
            Require(first.DeliveryCount == 0 && second.DeliveryCount == 0, "idle drain response must keep delivery-count at zero.");
            return $"delivery-count={first.DeliveryCount}, link-credit={first.LinkCredit}, repeated=true";
        });

        await Step(setPhase, "multiple-links", async () =>
        {
            var senderSpec = new AttachSpec(nextClientHandle++, "wire-multi-send", Receiver: false, "native-smoke");
            var receiverSpec = new AttachSpec(nextClientHandle++, "wire-multi-recv", Receiver: true, "native-smoke");
            var links = await main.AttachManyAsync([senderSpec, receiverSpec], ct);
            multiSender = links[0];
            multiReceiver = links[1];
            Require(main.Links.Select(l => l.PeerHandle).Distinct().Count() == main.Links.Count,
                "all concurrently attached links must have distinct peer handles.");
            Require(flowReceiver.DeliveredCount == 1 && idleReceiver.DeliveredCount == 0,
                "unrelated links must not receive deliveries.");

            await main.GrantCreditAsync(multiReceiver, 1, ct);
            var body = Encoding.UTF8.GetBytes($"wire-multi-{Guid.NewGuid():N}");
            await main.SendMessageAsync(multiSender, body, fragment: false, splitTcp: false, ct);
            var delivery = await main.ReceiveDeliveryAsync(multiReceiver, ct);
            Require(ExtractSingleDataBody(delivery.MessageBytes).AsSpan().SequenceEqual(body),
                "multi-link delivery body did not match.");
            await main.AcceptAsync(multiReceiver, delivery.DeliveryId, ct);
            Require(flowReceiver.DeliveredCount == 1 && idleReceiver.DeliveredCount == 0,
                "link isolation failed after delivery on the second receiver.");
            return $"links={main.Links.Count}, peer-handles={string.Join(',', main.Links.Select(l => l.PeerHandle))}";
        });

        await Step(setPhase, "fragmented-transfer", async () =>
        {
            var body = new byte[9000];
            for (int i = 0; i < body.Length; i++)
            {
                body[i] = (byte)('a' + (i % 26));
            }
            Encoding.UTF8.GetBytes("fragmented-start").CopyTo(body, 0);
            Encoding.UTF8.GetBytes("fragmented-end").CopyTo(body, body.Length - 16);

            await main.GrantCreditAsync(multiReceiver, 1, ct);
            await main.SendMessageAsync(multiSender, body, fragment: true, splitTcp: true, ct);
            var delivery = await main.ReceiveDeliveryAsync(multiReceiver, ct);
            var received = ExtractSingleDataBody(delivery.MessageBytes);
            Require(received.AsSpan().SequenceEqual(body),
                $"fragmented body changed: sent={body.Length}, received={received.Length}.");
            await main.AcceptAsync(multiReceiver, delivery.DeliveryId, ct);
            return $"body={body.Length}, delivery-id={delivery.DeliveryId}, transfer-fragmented=true, tcp-split=true";
        });

        await Step(setPhase, "error-mapping", async () =>
        {
            using var errors = await RawConnection.ConnectAsync(port, ct);
            uint handle = 8;

            await errors.ExpectAttachFailureAsync(new AttachSpec(handle++, "missing-recv", Receiver: true, "missing"), "amqp:not-found", ct);
            await errors.ExpectAttachFailureAsync(new AttachSpec(handle++, "missing-send", Receiver: false, "missing"), "amqp:not-found", ct);
            await errors.ExpectAttachFailureAsync(new AttachSpec(handle++, "disabled-recv", Receiver: true, "disabled"), "com.microsoft:entity-disabled", ct);
            await errors.ExpectAttachFailureAsync(new AttachSpec(handle++, "malformed-send", Receiver: false, ""), "amqp:invalid-field", ct);

            var recovery = await errors.AttachAsync(new AttachSpec(handle++, "after-error-send", Receiver: false, "native-smoke"), ct);
            Require(recovery.PeerRole, "recovery link after rejected attaches was not accepted.");
            await errors.DetachAsync(recovery, ct);

            var disabledSender = await errors.AttachAsync(new AttachSpec(handle++, "disabled-send", Receiver: false, "disabled"), ct);
            var body = Encoding.UTF8.GetBytes("must-not-be-accepted");
            var rejected = await errors.SendMessageExpectRejectedAsync(disabledSender, body, "com.microsoft:entity-disabled", ct);
            await errors.DetachAsync(disabledSender, ct);
            await errors.CloseGracefullyAsync(ct);
            return $"missing=amqp:not-found, disabled=com.microsoft:entity-disabled, malformed=amqp:invalid-field, rejected-id={rejected}";
        });

        await Step(setPhase, "detach", async () =>
        {
            var originalName = flowReceiver.Name;
            RawLink[] links = [flowReceiver, flowSender, idleReceiver, multiSender, multiReceiver];
            foreach (var link in links)
            {
                await main.DetachAsync(link, ct);
            }
            Require(main.ActiveLinksCount == 0, "all client links should be detached.");

            var reattached = await main.AttachAsync(new AttachSpec(nextClientHandle++, originalName, Receiver: true, "native-smoke"), ct);
            Require(reattached.PeerRole == false && reattached.Name == originalName,
                "reattaching a detached link name did not succeed.");
            await main.DetachAsync(reattached, ct);
            return $"detached={links.Length}, reused-name={originalName}";
        });

        await Step(setPhase, "shutdown-active-idle-receivers", async () =>
        {
            var sender = await main.AttachAsync(new AttachSpec(nextClientHandle++, "shutdown-send", Receiver: false, "native-smoke"), ct);
            var active = await main.AttachAsync(new AttachSpec(nextClientHandle++, "shutdown-active", Receiver: true, "native-smoke"), ct);
            var idle = await main.AttachAsync(new AttachSpec(nextClientHandle++, "shutdown-idle", Receiver: true, "native-smoke"), ct);

            await main.GrantCreditAsync(active, 1, ct);
            var body = Encoding.UTF8.GetBytes("shutdown-delivery");
            await main.SendMessageAsync(sender, body, fragment: false, splitTcp: false, ct);
            var delivery = await main.ReceiveDeliveryAsync(active, ct);
            Require(ExtractSingleDataBody(delivery.MessageBytes).AsSpan().SequenceEqual(body),
                "shutdown-phase active receiver body did not match.");
            await main.AcceptAsync(active, delivery.DeliveryId, ct);
            await main.GrantCreditAsync(active, 1, ct);

            // Close the connection while both an active (credited, waiting) and an idle
            // receiver remain attached. The server must acknowledge Close and release them.
            await main.CloseGracefullyAsync(ct, expectEof: true);
            return "active-credit=1, idle-credit=0, close=ok, eof=true";
        });

        await Step(setPhase, "abrupt-disconnect", async () =>
        {
            var abandoned = await RawConnection.ConnectAsync(port, ct);
            _ = await abandoned.AttachAsync(new AttachSpec(8, "abrupt-idle", Receiver: true, "native-smoke"), ct);
            abandoned.Abort();
            abandoned.Dispose();

            using var fresh = await RawConnection.ConnectAsync(port, ct);
            var link = await fresh.AttachAsync(new AttachSpec(8, "abrupt-idle", Receiver: true, "native-smoke"), ct);
            var drain = await fresh.DrainAsync(link, ct);
            Require(drain.DeliveryCount == 0 && drain.LinkCredit == 0,
                "fresh connection after abrupt disconnect could not attach/drain.");
            await fresh.CloseGracefullyAsync(ct, expectEof: true);
            return "abrupt socket disposed, reconnect accepted";
        });

        await Step(setPhase, "oversized-frame", async () =>
        {
            using var oversized = await RawConnection.ConnectAsync(port, ct);
            var closed = await oversized.SendOversizedFrameAndAwaitCloseAsync(ClientMaxFrameSize + 1, ct);
            Require(closed, "broker did not close the connection after an oversized frame length.");

            using var healthy = await RawConnection.ConnectAsync(port, ct);
            var link = await healthy.AttachAsync(new AttachSpec(8, "after-oversized", Receiver: true, "native-smoke"), ct);
            var drain = await healthy.DrainAsync(link, ct);
            Require(drain.DeliveryCount == 0 && drain.LinkCredit == 0,
                "listener did not remain usable after an oversized frame.");
            await healthy.CloseGracefullyAsync(ct, expectEof: true);
            return $"frame-length={ClientMaxFrameSize + 1}, connection=closed, listener=ready";
        });
    }

    private static async Task HoldForShutdownAsync(Options options, CancellationToken ct)
    {
        using var connection = await RawConnection.ConnectAsync(options.Port, ct);
        var sender = await connection.AttachAsync(new AttachSpec(8, "hold-send", Receiver: false, "native-smoke"), ct);
        var active = await connection.AttachAsync(new AttachSpec(9, "hold-active", Receiver: true, "native-smoke"), ct);
        _ = await connection.AttachAsync(new AttachSpec(10, "hold-idle", Receiver: true, "native-smoke"), ct);

        await connection.GrantCreditAsync(active, 1, ct);
        var body = Encoding.UTF8.GetBytes("hold-active-delivery");
        await connection.SendMessageAsync(sender, body, fragment: false, splitTcp: false, ct);
        var delivery = await connection.ReceiveDeliveryAsync(active, ct);
        Require(ExtractSingleDataBody(delivery.MessageBytes).AsSpan().SequenceEqual(body),
            "hold-for-shutdown active delivery did not match.");
        await connection.AcceptAsync(active, delivery.DeliveryId, ct);
        await connection.GrantCreditAsync(active, 1, ct);

        if (options.ReadyFile is not null)
        {
            await File.WriteAllTextAsync(options.ReadyFile, "ready\n", ct);
        }
        Console.WriteLine("READY active and idle receivers attached");
        Console.Out.Flush();

        // Wait for broker shutdown to close the TCP connection (optionally after a Close frame).
        await connection.WaitForServerCloseAsync(ct);
    }

    public static byte[] EncodeDescribed(ulong code, params object?[] fields)
    {
        var buffer = new AmqpBuffer();
        buffer.U8(0x00);
        WriteDescriptorCode(buffer, code);
        WriteList(buffer, fields);
        return buffer.ToArray();
    }

    public static List<object?> ExpectList(AmqpDescribed described, string context)
    {
        if (described.Value is List<object?> list)
        {
            return list;
        }
        throw new ProbeException($"{context}: expected a list body, got {Describe(described.Value)}.");
    }

    public static object? Field(AmqpDescribed described, int index)
    {
        var list = ExpectList(described, $"field {index} of {DescribeCode(described)}");
        return index < list.Count ? list[index] : null;
    }

    public static ulong CodeOf(AmqpDescribed described)
    {
        return described.Descriptor switch
        {
            ulong value => value,
            long value when value >= 0 => (ulong)value,
            _ => throw new ProbeException($"Unsupported descriptor {Describe(described.Descriptor)}.")
        };
    }

    public static uint ToUInt32(object? value, string context)
    {
        return value switch
        {
            null => throw new ProbeException($"{context}: expected an unsigned integer, got null."),
            ulong v when v <= uint.MaxValue => (uint)v,
            byte v => v,
            ushort v => v,
            uint v => v,
            long v when v is >= 0 and <= uint.MaxValue => (uint)v,
            int v when v >= 0 => (uint)v,
            _ => throw new ProbeException($"{context}: expected an unsigned integer, got {Describe(value)}.")
        };
    }

    public static ulong ToUInt64(object? value, string context)
    {
        return value switch
        {
            null => throw new ProbeException($"{context}: expected an unsigned integer, got null."),
            ulong v => v,
            byte v => v,
            ushort v => v,
            uint v => v,
            long v when v >= 0 => (ulong)v,
            int v when v >= 0 => (ulong)v,
            _ => throw new ProbeException($"{context}: expected an unsigned integer, got {Describe(value)}.")
        };
    }

    public static string Describe(object? value) => value switch
    {
        null => "null",
        bool b => b ? "true" : "false",
        string s => $"string({s.Length})",
        byte[] bytes => $"binary({bytes.Length})",
        AmqpSymbol symbol => $"symbol({symbol.Value})",
        AmqpDescribed d => $"described(0x{CodeOf(d):X})",
        AmqpMap => "map",
        List<object?> list => $"list({list.Count})",
        _ => $"{value.GetType().Name}({value})"
    };

    private static string DescribeCode(AmqpDescribed described) => $"0x{CodeOf(described):X}";

    public static void Require(bool condition, string message)
    {
        if (!condition)
        {
            throw new ProbeException(message);
        }
    }

    private static async Task Step(Action<string> setPhase, string name, Func<Task<string>> body)
    {
        setPhase(name);
        var detail = await body();
        Console.WriteLine($"PASS {name}: {detail}");
    }

    private static void WriteDescriptorCode(AmqpBuffer buffer, ulong code)
    {
        if (code == 0)
        {
            buffer.U8(0x44);
        }
        else if (code <= byte.MaxValue)
        {
            buffer.U8(0x53);
            buffer.U8((byte)code);
        }
        else
        {
            buffer.U8(0x80);
            buffer.U64(code);
        }
    }

    private static void WriteList(AmqpBuffer buffer, object?[] fields)
    {
        int count = fields.Length;
        while (count > 0 && fields[count - 1] is null)
        {
            count--;
        }
        if (count == 0)
        {
            buffer.U8(0x45);
            return;
        }

        var body = new AmqpBuffer();
        for (int i = 0; i < count; i++)
        {
            WriteValue(body, fields[i]);
        }
        byte[] bodyBytes = body.ToArray();
        if (bodyBytes.Length <= byte.MaxValue - 1 && count <= byte.MaxValue)
        {
            buffer.U8(0xc0);
            buffer.U8((byte)(bodyBytes.Length + 1));
            buffer.U8((byte)count);
        }
        else
        {
            buffer.U8(0xd0);
            buffer.U32((uint)(bodyBytes.Length + 4));
            buffer.U32((uint)count);
        }
        buffer.Write(bodyBytes);
    }

    private static void WriteValue(AmqpBuffer buffer, object? value)
    {
        switch (value)
        {
            case null:
                buffer.U8(0x40);
                break;
            case bool flag:
                buffer.U8(flag ? (byte)0x41 : (byte)0x42);
                break;
            case byte ubyte:
                buffer.U8(0x50);
                buffer.U8(ubyte);
                break;
            case ushort ushortValue:
                buffer.U8(0x60);
                buffer.U16(ushortValue);
                break;
            case uint uintValue:
                WriteUInt(buffer, uintValue);
                break;
            case ulong ulongValue:
                WriteULong(buffer, ulongValue);
                break;
            case string text:
                WriteString(buffer, text);
                break;
            case AmqpSymbol symbol:
                WriteSymbol(buffer, symbol.Value);
                break;
            case byte[] binary:
                WriteBinary(buffer, binary);
                break;
            case AmqpRaw raw:
                buffer.Write(raw.Bytes);
                break;
            default:
                throw new ProbeException($"Cannot encode AMQP value {Describe(value)}.");
        }
    }

    private static void WriteUInt(AmqpBuffer buffer, uint value)
    {
        if (value == 0)
        {
            buffer.U8(0x43);
        }
        else if (value <= byte.MaxValue)
        {
            buffer.U8(0x52);
            buffer.U8((byte)value);
        }
        else
        {
            buffer.U8(0x70);
            buffer.U32(value);
        }
    }

    private static void WriteULong(AmqpBuffer buffer, ulong value)
    {
        if (value == 0)
        {
            buffer.U8(0x44);
        }
        else if (value <= byte.MaxValue)
        {
            buffer.U8(0x53);
            buffer.U8((byte)value);
        }
        else
        {
            buffer.U8(0x80);
            buffer.U64(value);
        }
    }

    private static void WriteString(AmqpBuffer buffer, string value)
    {
        byte[] bytes = Encoding.UTF8.GetBytes(value);
        if (bytes.Length <= byte.MaxValue)
        {
            buffer.U8(0xa1);
            buffer.U8((byte)bytes.Length);
        }
        else
        {
            buffer.U8(0xb1);
            buffer.U32((uint)bytes.Length);
        }
        buffer.Write(bytes);
    }

    private static void WriteSymbol(AmqpBuffer buffer, string value)
    {
        byte[] bytes = Encoding.UTF8.GetBytes(value);
        if (bytes.Length <= byte.MaxValue)
        {
            buffer.U8(0xa3);
            buffer.U8((byte)bytes.Length);
        }
        else
        {
            buffer.U8(0xb3);
            buffer.U32((uint)bytes.Length);
        }
        buffer.Write(bytes);
    }

    private static void WriteBinary(AmqpBuffer buffer, byte[] value)
    {
        if (value.Length <= byte.MaxValue)
        {
            buffer.U8(0xa0);
            buffer.U8((byte)value.Length);
        }
        else
        {
            buffer.U8(0xb0);
            buffer.U32((uint)value.Length);
        }
        buffer.Write(value);
    }

    internal static byte[] EncodeSource(string? address) => EncodeDescribed(0x28, string.IsNullOrEmpty(address) ? [] : [address]);

    internal static byte[] EncodeTarget(string? address) => EncodeDescribed(0x29, string.IsNullOrEmpty(address) ? [] : [address]);

    internal static byte[] EncodeAccepted() => EncodeDescribed(0x24);

    internal static byte[] EncodeMessageData(byte[] body)
    {
        var buffer = new AmqpBuffer();
        buffer.U8(0x00);
        WriteDescriptorCode(buffer, 0x75);
        WriteBinary(buffer, body);
        return buffer.ToArray();
    }

    private static byte[] ExtractSingleDataBody(byte[] messageBytes)
    {
        var decoder = new AmqpDecoder(messageBytes, 0, messageBytes.Length);
        var bodies = new List<byte[]>();
        try
        {
            while (decoder.Offset < messageBytes.Length)
            {
                object? section = decoder.DecodeValue();
                if (section is not AmqpDescribed described)
                {
                    throw new ProbeException($"Message section was not described: {Describe(section)}.");
                }
                if (CodeOf(described) == 0x75)
                {
                    if (described.Value is not byte[] data)
                    {
                        throw new ProbeException($"Data section did not contain binary data: {Describe(described.Value)}.");
                    }
                    bodies.Add(data);
                }
            }
        }
        catch (AmqpDecodeException ex)
        {
            throw new ProbeException($"Could not decode delivered message ({HexPreview(messageBytes, 128)}): {ex.Message}", ex);
        }
        if (bodies.Count != 1)
        {
            throw new ProbeException($"Expected exactly one Data section, found {bodies.Count}.");
        }
        return bodies[0];
    }

    internal static string HexPreview(byte[] bytes, int max = 48)
    {
        int count = Math.Min(bytes.Length, max);
        return Convert.ToHexString(bytes.AsSpan(0, count));
    }
}

internal sealed class AmqpBuffer
{
    private readonly List<byte> _bytes = [];

    public void U8(byte value) => _bytes.Add(value);

    public void U16(ushort value)
    {
        Span<byte> bytes = stackalloc byte[2];
        BinaryPrimitives.WriteUInt16BigEndian(bytes, value);
        Write(bytes);
    }

    public void U32(uint value)
    {
        Span<byte> bytes = stackalloc byte[4];
        BinaryPrimitives.WriteUInt32BigEndian(bytes, value);
        Write(bytes);
    }

    public void U64(ulong value)
    {
        Span<byte> bytes = stackalloc byte[8];
        BinaryPrimitives.WriteUInt64BigEndian(bytes, value);
        Write(bytes);
    }

    public void Write(ReadOnlySpan<byte> bytes)
    {
        foreach (byte value in bytes)
        {
            _bytes.Add(value);
        }
    }

    public byte[] ToArray() => [.. _bytes];
}

internal sealed class AmqpDecoder(byte[] data, int offset, int end)
{
    private int _offset = offset;

    public int Offset => _offset;

    public object? DecodeValue()
    {
        byte constructor = ReadU8();
        switch (constructor)
        {
            case 0x00:
            {
                object? descriptor = DecodeValue();
                if (descriptor is not (ulong or long or AmqpSymbol))
                {
                    throw new AmqpDecodeException($"Invalid descriptor type {descriptor?.GetType().Name ?? "null"}.");
                }
                object? value = DecodeValue();
                return new AmqpDescribed(descriptor, value);
            }
            case 0x40:
                return null;
            case 0x41:
                return true;
            case 0x42:
                return false;
            case 0x43:
                return 0UL;
            case 0x44:
                return 0UL;
            case 0x45:
                return new List<object?>();
            case 0x50:
                return (ulong)ReadU8();
            case 0x51:
                return (long)(sbyte)ReadU8();
            case 0x52:
                return (ulong)ReadU8();
            case 0x53:
                return (ulong)ReadU8();
            case 0x54:
                return (long)(sbyte)ReadU8();
            case 0x55:
                return (long)(sbyte)ReadU8();
            case 0x56:
                return ReadU8() != 0;
            case 0x60:
                return (ulong)ReadU16();
            case 0x61:
                return (long)ReadI16();
            case 0x70:
                return (ulong)ReadU32();
            case 0x71:
                return (long)ReadI32();
            case 0x72:
                Skip(4);
                return 0.0f;
            case 0x73:
                return (ulong)ReadU32();
            case 0x74:
                Skip(4);
                return 0UL;
            case 0x80:
                return ReadU64();
            case 0x81:
                return (long)ReadU64();
            case 0x82:
            {
                ulong bits = ReadU64();
                return BitConverter.Int64BitsToDouble((long)bits);
            }
            case 0x83:
                return ReadU64();
            case 0x84:
                Skip(8);
                return 0UL;
            case 0x94:
                Skip(16);
                return 0UL;
            case 0x98:
                return ReadBytes(16);
            case 0xa0:
                return ReadBytes(ReadU8());
            case 0xb0:
                return ReadBytes(checked((int)ReadU32()));
            case 0xa1:
                return Encoding.UTF8.GetString(ReadBytes(ReadU8()));
            case 0xb1:
                return Encoding.UTF8.GetString(ReadBytes(checked((int)ReadU32())));
            case 0xa3:
                return new AmqpSymbol(Encoding.UTF8.GetString(ReadBytes(ReadU8())));
            case 0xb3:
                return new AmqpSymbol(Encoding.UTF8.GetString(ReadBytes(checked((int)ReadU32()))));
            case 0xc0:
                return DecodeList8();
            case 0xd0:
                return DecodeList32();
            case 0xc1:
                return DecodeMap8();
            case 0xd1:
                return DecodeMap32();
            case 0xe0:
                return DecodeArray8();
            case 0xf0:
                return DecodeArray32();
            default:
                throw new AmqpDecodeException($"Unsupported AMQP constructor 0x{constructor:X2} at offset {_offset - 1}.");
        }
    }

    private List<object?> DecodeList8()
    {
        int size = ReadU8();
        int listEnd = _offset + size;
        RequireEnd(listEnd);
        int count = ReadU8();
        return DecodeListElements(count, listEnd);
    }

    private List<object?> DecodeList32()
    {
        uint size = ReadU32();
        if (size > int.MaxValue || _offset + (int)size > end)
        {
            throw new AmqpDecodeException("List32 extends beyond frame.");
        }
        int listEnd = _offset + (int)size;
        uint count = ReadU32();
        if (count > int.MaxValue)
        {
            throw new AmqpDecodeException("List32 count is too large.");
        }
        return DecodeListElements((int)count, listEnd);
    }

    private List<object?> DecodeListElements(int count, int listEnd)
    {
        var list = new List<object?>(Math.Min(count, 64));
        for (int i = 0; i < count; i++)
        {
            list.Add(DecodeValue());
        }
        if (_offset != listEnd)
        {
            throw new AmqpDecodeException($"List size mismatch: positioned at {_offset}, expected {listEnd}.");
        }
        return list;
    }

    private AmqpMap DecodeMap8()
    {
        int size = ReadU8();
        int mapEnd = _offset + size;
        RequireEnd(mapEnd);
        int count = ReadU8();
        return DecodeMapElements(count, mapEnd);
    }

    private AmqpMap DecodeMap32()
    {
        uint size = ReadU32();
        if (size > int.MaxValue || _offset + (int)size > end)
        {
            throw new AmqpDecodeException("Map32 extends beyond frame.");
        }
        int mapEnd = _offset + (int)size;
        uint count = ReadU32();
        if (count > int.MaxValue)
        {
            throw new AmqpDecodeException("Map32 count is too large.");
        }
        return DecodeMapElements((int)count, mapEnd);
    }

    private AmqpMap DecodeMapElements(int elementCount, int mapEnd)
    {
        if (elementCount % 2 != 0)
        {
            throw new AmqpDecodeException($"AMQP map element count {elementCount} is odd.");
        }
        var map = new AmqpMap();
        for (int i = 0; i < elementCount / 2; i++)
        {
            object? key = DecodeValue();
            object? value = DecodeValue();
            map.Add(new KeyValuePair<object?, object?>(key, value));
        }
        if (_offset != mapEnd)
        {
            throw new AmqpDecodeException($"Map size mismatch: positioned at {_offset}, expected {mapEnd}.");
        }
        return map;
    }

    private List<object?> DecodeArray8()
    {
        int size = ReadU8();
        int arrayEnd = _offset + size;
        RequireEnd(arrayEnd);
        int count = ReadU8();
        return DecodeArrayElements(count, arrayEnd);
    }

    private List<object?> DecodeArray32()
    {
        uint size = ReadU32();
        if (size > int.MaxValue || _offset + (int)size > end)
        {
            throw new AmqpDecodeException("Array32 extends beyond frame.");
        }
        int arrayEnd = _offset + (int)size;
        uint count = ReadU32();
        if (count > int.MaxValue)
        {
            throw new AmqpDecodeException("Array32 count is too large.");
        }
        return DecodeArrayElements((int)count, arrayEnd);
    }

    private List<object?> DecodeArrayElements(int count, int arrayEnd)
    {
        var items = new List<object?>(Math.Min(count, 64));
        if (count == 0)
        {
            if (_offset != arrayEnd)
            {
                throw new AmqpDecodeException("Non-empty empty-array payload.");
            }
            return items;
        }
        byte constructor = ReadU8();
        if (constructor == 0x00)
        {
            _ = DecodeValue();
            constructor = ReadU8();
        }
        for (int i = 0; i < count; i++)
        {
            items.Add(DecodeArrayElement(constructor));
        }
        if (_offset != arrayEnd)
        {
            throw new AmqpDecodeException($"Array size mismatch: positioned at {_offset}, expected {arrayEnd}.");
        }
        return items;
    }

    private object? DecodeArrayElement(byte constructor)
    {
        return constructor switch
        {
            0x40 => null,
            0x41 => true,
            0x42 => false,
            0x50 => (ulong)ReadU8(),
            0x51 => (long)(sbyte)ReadU8(),
            0x52 => (ulong)ReadU8(),
            0x53 => (ulong)ReadU8(),
            0x54 => (long)(sbyte)ReadU8(),
            0x55 => (long)(sbyte)ReadU8(),
            0x56 => ReadU8() != 0,
            0x60 => (ulong)ReadU16(),
            0x61 => (long)ReadI16(),
            0x70 => (ulong)ReadU32(),
            0x71 => (long)ReadI32(),
            0x72 => SkipFloat(),
            0x73 => (ulong)ReadU32(),
            0x80 => ReadU64(),
            0x81 => (long)ReadU64(),
            0x82 => BitConverter.Int64BitsToDouble((long)ReadU64()),
            0x83 => ReadU64(),
            0x98 => ReadBytes(16),
            0xa0 => ReadBytes(ReadU8()),
            0xb0 => ReadBytes(checked((int)ReadU32())),
            0xa1 => Encoding.UTF8.GetString(ReadBytes(ReadU8())),
            0xb1 => Encoding.UTF8.GetString(ReadBytes(checked((int)ReadU32()))),
            0xa3 => new AmqpSymbol(Encoding.UTF8.GetString(ReadBytes(ReadU8()))),
            0xb3 => new AmqpSymbol(Encoding.UTF8.GetString(ReadBytes(checked((int)ReadU32())))),
            _ => throw new AmqpDecodeException($"Unsupported array element constructor 0x{constructor:X2}.")
        };
    }

    private float SkipFloat()
    {
        uint bits = ReadU32();
        return BitConverter.Int32BitsToSingle((int)bits);
    }

    private byte ReadU8()
    {
        Need(1);
        return data[_offset++];
    }

    private ushort ReadU16()
    {
        Need(2);
        ushort value = BinaryPrimitives.ReadUInt16BigEndian(data.AsSpan(_offset, 2));
        _offset += 2;
        return value;
    }

    private short ReadI16() => unchecked((short)ReadU16());

    private uint ReadU32()
    {
        Need(4);
        uint value = BinaryPrimitives.ReadUInt32BigEndian(data.AsSpan(_offset, 4));
        _offset += 4;
        return value;
    }

    private int ReadI32() => unchecked((int)ReadU32());

    private ulong ReadU64()
    {
        Need(8);
        ulong value = BinaryPrimitives.ReadUInt64BigEndian(data.AsSpan(_offset, 8));
        _offset += 8;
        return value;
    }

    private byte[] ReadBytes(int count)
    {
        if (count < 0)
        {
            throw new AmqpDecodeException("Negative byte count.");
        }
        Need(count);
        byte[] bytes = data.AsSpan(_offset, count).ToArray();
        _offset += count;
        return bytes;
    }

    private void Skip(int count)
    {
        Need(count);
        _offset += count;
    }

    private void Need(int count)
    {
        if (count < 0 || _offset + count > end)
        {
            throw new AmqpDecodeException($"Truncated AMQP value at offset {_offset} (need {count}, remaining {end - _offset}).");
        }
    }

    private void RequireEnd(int expectedEnd)
    {
        if (expectedEnd < _offset || expectedEnd > end)
        {
            throw new AmqpDecodeException($"Size extends beyond frame at offset {_offset} (end {expectedEnd}, frame end {end}).");
        }
    }
}

internal sealed record AmqpFrame(byte FrameType, ushort Channel, AmqpDescribed? Performative, byte[] Payload)
{
    public ulong Code => Performative is null ? 0UL : WireProbe.CodeOf(Performative);
}

internal sealed record AttachSpec(uint ClientHandle, string Name, bool Receiver, string Address);

internal sealed record OpenInfo(string ContainerId, int MaxFrameSize, ushort ChannelMax);

internal sealed record BeginInfo(uint RemoteChannel, uint IncomingWindow, uint OutgoingWindow, ulong HandleMax);

internal sealed record AttachInfo(string Name, uint Handle, bool Role, string? SourceAddress, string? TargetAddress, ulong? MaxMessageSize, uint InitialDeliveryCount);

internal sealed record ErrorInfo(string Condition, string? Description);

internal sealed record FlowInfo(uint Handle, uint DeliveryCount, uint LinkCredit, bool? Drain);

internal sealed record DetachInfo(uint Handle, bool Closed, ErrorInfo? Error);

internal sealed record DispositionInfo(bool Role, uint First, uint Last, bool Settled, AmqpDescribed? State);

internal sealed record Delivery(uint DeliveryId, byte[] DeliveryTag, byte[] MessageBytes);

internal sealed record SendRejected(uint DeliveryId);

internal sealed class RawLink
{
    public required string Name { get; init; }
    public required uint ClientHandle { get; init; }
    public required bool ClientRole { get; init; }
    public required string Address { get; init; }
    public required uint PeerHandle { get; init; }
    public required bool PeerRole { get; init; }
    public required string? PeerSourceAddress { get; init; }
    public required string? PeerTargetAddress { get; init; }
    public required ulong? PeerMaxMessageSize { get; init; }
    public uint DeliveredCount { get; set; }
    public uint ServerCredit { get; set; }
    public bool ServerCreditObserved { get; set; }
    public bool Detached { get; set; }
}

internal sealed class RawConnection : IDisposable
{
    private static TimeSpan OperationTimeout => WireProbe.Timeout;
    private readonly TcpClient _client;
    private readonly NetworkStream _stream;
    private readonly Action<string>? _trace;
    private readonly List<RawLink> _links = [];
    private readonly List<RawLink> _activeLinks = [];
    private bool _disposed;
    private uint _nextOutgoingTransferId;
    private uint _nextIncomingTransferId;
    private uint _nextClientDeliveryId;

    public string ServerContainerId { get; private set; } = "";
    public int ServerMaxFrameSize { get; private set; } = 4096;
    public ushort ServerChannelMax { get; private set; }
    public ulong ServerHandleMax { get; private set; }
    public uint NextIncomingTransferId => _nextIncomingTransferId;
    public uint NextOutgoingTransferId => _nextOutgoingTransferId;
    public IReadOnlyList<RawLink> Links => _links;
    public int ActiveLinksCount => _activeLinks.Count;

    private RawConnection(TcpClient client, Action<string>? trace)
    {
        _client = client;
        _stream = client.GetStream();
        _trace = trace;
    }

    public static async Task<RawConnection> ConnectAsync(int port, CancellationToken ct)
    {
        var client = new TcpClient { NoDelay = true };
        try
        {
            using var connectCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            connectCts.CancelAfter(OperationTimeout);
            try
            {
                await client.ConnectAsync(IPAddress.Loopback, port, connectCts.Token);
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                throw new ProbeException($"Timed out after {OperationTimeout.TotalSeconds:0.#}s connecting to 127.0.0.1:{port}.");
            }
            catch (SocketException ex)
            {
                throw new ProbeException($"Could not connect to 127.0.0.1:{port}: {ex.Message}", ex);
            }

            var connection = new RawConnection(client, WireProbe.Verbose ? Console.WriteLine : null);
            try
            {
                await connection.NegotiateAsync(ct);
                return connection;
            }
            catch
            {
                connection.Dispose();
                throw;
            }
        }
        catch
        {
            client.Dispose();
            throw;
        }
    }

    private async Task NegotiateAsync(CancellationToken ct)
    {
        await WriteBytesAsync(WireProbe.SaslHeader, "SASL protocol header", ct);
        byte[] saslHeader = await ReadExactAsync(8, "server SASL protocol header", ct);
        WireProbe.Require(saslHeader.AsSpan().SequenceEqual(WireProbe.SaslHeader),
            $"server SASL header mismatch: {WireProbe.HexPreview(saslHeader)}.");

        var mechanismsFrame = await ReadFrameAsync(ct);
        Require(mechanismsFrame.FrameType == 1 && mechanismsFrame.Channel == 0,
            "expected a channel-0 SASL mechanisms frame.");
        Require(mechanismsFrame.Code == 0x40, $"expected sasl-mechanisms (0x40), got {DescribeFrame(mechanismsFrame)}.");
        var mechanisms = WireProbe.Field(mechanismsFrame.Performative!, 0);
        // AMQP multiple fields may encode a single value without an array.
        WireProbe.Require(mechanisms is AmqpSymbol { Value: "ANONYMOUS" } ||
            mechanisms is List<object?> list && list.Any(item => item is AmqpSymbol { Value: "ANONYMOUS" }),
            $"server did not advertise ANONYMOUS SASL: {WireProbe.Describe(mechanisms)}.");
        TraceFrame("recv", mechanismsFrame);

        await SendFrameAsync(1, 0, 0x41, [new AmqpSymbol("ANONYMOUS")], [], splitWrites: false, ct);
        var outcomeFrame = await ReadFrameAsync(ct);
        Require(outcomeFrame.FrameType == 1 && outcomeFrame.Code == 0x44,
            $"expected sasl-outcome (0x44), got {DescribeFrame(outcomeFrame)}.");
        uint code = WireProbe.ToUInt32(WireProbe.Field(outcomeFrame.Performative!, 0), "sasl-outcome.code");
        WireProbe.Require(code == 0, $"SASL ANONYMOUS failed with code {code}.");
        TraceFrame("recv", outcomeFrame);

        await WriteBytesAsync(WireProbe.AmqpHeader, "AMQP protocol header", ct);
        byte[] amqpHeader = await ReadExactAsync(8, "server AMQP protocol header", ct);
        WireProbe.Require(amqpHeader.AsSpan().SequenceEqual(WireProbe.AmqpHeader),
            $"server AMQP header mismatch: {WireProbe.HexPreview(amqpHeader)}.");

        // Either peer can send OPEN first. Do not wait for an eager server.
        await SendFrameAsync(0, 0, 0x10,
            [
                "native-wire-" + Guid.NewGuid().ToString("N"),
                "127.0.0.1",
                (uint)WireProbe.ClientMaxFrameSize,
                (ushort)8,
                (uint)30_000
            ], [], splitWrites: false, ct);
        var serverOpenFrame = await ReadFrameAsync(ct);
        Require(serverOpenFrame.FrameType == 0 && serverOpenFrame.Channel == 0 && serverOpenFrame.Code == 0x10,
            $"expected server Open, got {DescribeFrame(serverOpenFrame)}.");
        var open = ParseOpen(serverOpenFrame.Performative!);
        ServerContainerId = open.ContainerId;
        ServerMaxFrameSize = open.MaxFrameSize;
        ServerChannelMax = open.ChannelMax;
        TraceFrame("recv", serverOpenFrame);

        await SendFrameAsync(0, 0, 0x11,
            [null, (uint)0, WireProbe.SessionWindow, WireProbe.SessionWindow, (uint)100],
            [], splitWrites: false, ct);

        AmqpFrame beginFrame;
        do
        {
            beginFrame = await ReadFrameAsync(ct);
            TraceFrame("recv", beginFrame);
            if (beginFrame.Code is 0x12 or 0x13)
            {
                throw new ProbeException($"Unexpected {DescribeFrame(beginFrame)} before server Begin.");
            }
        } while (beginFrame.Code != 0x11);
        var begin = ParseBegin(beginFrame.Performative!);
        WireProbe.Require(begin.RemoteChannel == 0,
            $"server Begin remote-channel was {begin.RemoteChannel}, expected 0.");
        WireProbe.Require(begin.IncomingWindow > 0 && begin.OutgoingWindow > 0,
            "server Begin must advertise positive windows.");
        WireProbe.Require(begin.HandleMax >= 5, $"server Begin handle-max {begin.HandleMax} is too low for the probe links.");
        ServerHandleMax = begin.HandleMax;
    }

    private static OpenInfo ParseOpen(AmqpDescribed described)
    {
        Require(WireProbe.CodeOf(described) == 0x10, $"Expected Open, got 0x{WireProbe.CodeOf(described):X}.");
        string container = WireProbe.Field(described, 0) as string ?? throw new ProbeException("Server Open is missing container-id.");
        WireProbe.Require(container.Length > 0, "Server Open container-id is empty.");
        object? maxFrameRaw = WireProbe.Field(described, 2);
        uint maxFrame = maxFrameRaw is null ? 4096u : WireProbe.ToUInt32(maxFrameRaw, "Open.max-frame-size");
        WireProbe.Require(maxFrame >= 512, $"Server Open max-frame-size {maxFrame} is below the AMQP minimum of 512.");
        object? channelMaxRaw = WireProbe.Field(described, 3);
        ushort channelMax = channelMaxRaw is null ? (ushort)0 : (ushort)Math.Min(WireProbe.ToUInt32(channelMaxRaw, "Open.channel-max"), ushort.MaxValue);
        WireProbe.Require(maxFrame <= 4 * 1024 * 1024, $"Server Open max-frame-size {maxFrame} is unreasonably large.");
        return new OpenInfo(container, (int)maxFrame, channelMax);
    }

    private static BeginInfo ParseBegin(AmqpDescribed described)
    {
        Require(WireProbe.CodeOf(described) == 0x11, $"Expected Begin, got 0x{WireProbe.CodeOf(described):X}.");
        uint remote = WireProbe.ToUInt32(WireProbe.Field(described, 0), "Begin.remote-channel");
        uint incoming = WireProbe.ToUInt32(WireProbe.Field(described, 2), "Begin.incoming-window");
        uint outgoing = WireProbe.ToUInt32(WireProbe.Field(described, 3), "Begin.outgoing-window");
        object? handleMaxRaw = WireProbe.Field(described, 4);
        ulong handleMax = handleMaxRaw is null ? 0UL : WireProbe.ToUInt64(handleMaxRaw, "Begin.handle-max");
        return new BeginInfo(remote, incoming, outgoing, handleMax);
    }

    private static AttachInfo ParseAttach(AmqpDescribed described)
    {
        Require(WireProbe.CodeOf(described) == 0x12, $"Expected Attach, got 0x{WireProbe.CodeOf(described):X}.");
        string name = WireProbe.Field(described, 0) as string ?? throw new ProbeException("Attach is missing link name.");
        uint handle = WireProbe.ToUInt32(WireProbe.Field(described, 1), "Attach.handle");
        bool role = WireProbe.Field(described, 2) as bool? ?? throw new ProbeException("Attach is missing role.");
        string? source = ParseEndpointAddress(WireProbe.Field(described, 5), 0x28);
        string? target = ParseEndpointAddress(WireProbe.Field(described, 6), 0x29);
        ulong? maxMessageSize = WireProbe.Field(described, 10) is { } maxRaw
            ? WireProbe.ToUInt64(maxRaw, "Attach.max-message-size")
            : null;
        uint initialDeliveryCount = WireProbe.Field(described, 9) is { } initialRaw
            ? WireProbe.ToUInt32(initialRaw, "Attach.initial-delivery-count")
            : 0;
        return new AttachInfo(name, handle, role, source, target, maxMessageSize, initialDeliveryCount);
    }

    private static string? ParseEndpointAddress(object? value, ulong expectedDescriptor)
    {
        if (value is null)
        {
            return null;
        }
        Require(value is AmqpDescribed, $"Endpoint must be a described type, got {WireProbe.Describe(value)}.");
        var endpoint = (AmqpDescribed)value;
        Require(WireProbe.CodeOf(endpoint) == expectedDescriptor,
            $"Endpoint descriptor 0x{WireProbe.CodeOf(endpoint):X} != expected 0x{expectedDescriptor:X}.");
        return WireProbe.Field(endpoint, 0) as string;
    }

    private static ErrorInfo? ParseError(object? value)
    {
        if (value is null)
        {
            return null;
        }
        Require(value is AmqpDescribed, $"Error must be described, got {WireProbe.Describe(value)}.");
        var error = (AmqpDescribed)value;
        Require(WireProbe.CodeOf(error) == 0x1d, $"Error descriptor 0x{WireProbe.CodeOf(error):X} != 0x1D.");
        string condition = WireProbe.Field(error, 0) switch
        {
            AmqpSymbol symbol => symbol.Value,
            string text => text,
            null => throw new ProbeException("Error is missing condition."),
            var other => throw new ProbeException($"Error condition is {WireProbe.Describe(other)}.")
        };
        string? description = WireProbe.Field(error, 1) as string;
        return new ErrorInfo(condition, description);
    }

    private static FlowInfo ParseFlow(AmqpDescribed described)
    {
        Require(WireProbe.CodeOf(described) == 0x13, $"Expected Flow, got 0x{WireProbe.CodeOf(described):X}.");
        uint handle = WireProbe.ToUInt32(WireProbe.Field(described, 4), "Flow.handle");
        uint deliveryCount = WireProbe.ToUInt32(WireProbe.Field(described, 5), "Flow.delivery-count");
        uint linkCredit = WireProbe.ToUInt32(WireProbe.Field(described, 6), "Flow.link-credit");
        bool? drain = WireProbe.Field(described, 8) as bool?;
        return new FlowInfo(handle, deliveryCount, linkCredit, drain);
    }

    private static DetachInfo ParseDetach(AmqpDescribed described)
    {
        Require(WireProbe.CodeOf(described) == 0x16, $"Expected Detach, got 0x{WireProbe.CodeOf(described):X}.");
        uint handle = WireProbe.ToUInt32(WireProbe.Field(described, 0), "Detach.handle");
        bool closed = WireProbe.Field(described, 1) as bool? ?? false;
        return new DetachInfo(handle, closed, ParseError(WireProbe.Field(described, 2)));
    }

    private static DispositionInfo ParseDisposition(AmqpDescribed described)
    {
        Require(WireProbe.CodeOf(described) == 0x15, $"Expected Disposition, got 0x{WireProbe.CodeOf(described):X}.");
        bool role = WireProbe.Field(described, 0) as bool? ?? throw new ProbeException("Disposition is missing role.");
        uint first = WireProbe.ToUInt32(WireProbe.Field(described, 1), "Disposition.first");
        object? lastRaw = WireProbe.Field(described, 2);
        uint last = lastRaw is null ? first : WireProbe.ToUInt32(lastRaw, "Disposition.last");
        bool settled = WireProbe.Field(described, 3) as bool? ?? false;
        var state = WireProbe.Field(described, 4) as AmqpDescribed;
        return new DispositionInfo(role, first, last, settled, state);
    }

    private static string DescribeFrame(AmqpFrame frame)
    {
        if (frame.Performative is null)
        {
            return $"type={frame.FrameType} ch={frame.Channel} empty";
        }
        string detail = $"type={frame.FrameType} ch={frame.Channel} code=0x{frame.Code:X} payload={frame.Payload.Length}";
        if (frame.Code is 0x17 or 0x18)
        {
            ErrorInfo? error = ParseError(WireProbe.Field(frame.Performative, 0));
            detail += $" error={FormatError(error)}";
        }
        else if (frame.Code == 0x16)
        {
            var detach = ParseDetach(frame.Performative);
            detail += $" handle={detach.Handle} closed={detach.Closed} error={FormatError(detach.Error)}";
        }
        else if (frame.Code == 0x13)
        {
            object? handle = WireProbe.Field(frame.Performative, 4);
            object? delivery = WireProbe.Field(frame.Performative, 5);
            object? credit = WireProbe.Field(frame.Performative, 6);
            object? drain = WireProbe.Field(frame.Performative, 8);
            detail += $" flow handle={handle ?? "null"} delivery={delivery ?? "null"} credit={credit ?? "null"} drain={drain ?? "null"}";
        }
        return detail;
    }

    private void TraceFrame(string direction, AmqpFrame frame)
    {
        if (_trace is null)
        {
            return;
        }
        _trace($"  {direction} {DescribeFrame(frame)}");
    }

    private void TraceCommand(string direction, ulong code, int payloadLength)
    {
        _trace?.Invoke($"  {direction} code=0x{code:X} payload={payloadLength}");
    }

    private static void Require(bool condition, string message) => WireProbe.Require(condition, message);

    private uint AllocateDeliveryId() => _nextClientDeliveryId++;

    private void ObserveFlow(AmqpFrame frame)
    {
        if (frame.Code != 0x13 || frame.Performative is null)
        {
            return;
        }
        object? handleRaw = WireProbe.Field(frame.Performative, 4);
        if (handleRaw is null)
        {
            return;
        }
        uint handle = WireProbe.ToUInt32(handleRaw, "Flow.handle");
        var link = _links.FirstOrDefault(item => !item.Detached && item.PeerHandle == handle);
        if (link is null)
        {
            return;
        }
        var flow = ParseFlow(frame.Performative);
        if (!link.ClientRole)
        {
            link.ServerCredit = flow.LinkCredit;
            link.ServerCreditObserved = true;
        }
    }

    private async Task WaitForSenderCreditAsync(RawLink link, CancellationToken ct)
    {
        while (!link.ServerCreditObserved || link.ServerCredit == 0)
        {
            var frame = await ReadFrameAsync(ct);
            TraceFrame("recv", frame);
            if (frame.Code == 0x13)
            {
                ObserveFlow(frame);
                continue;
            }
            if (frame.Code is 0x16 or 0x17 or 0x18)
            {
                throw new ProbeException($"Link '{link.Name}' ended before granting sender credit: {DescribeFrame(frame)}.");
            }
            throw new ProbeException($"Unexpected {DescribeFrame(frame)} while waiting for sender credit on '{link.Name}'.");
        }
    }

    public async Task<RawLink> AttachAsync(AttachSpec spec, CancellationToken ct)
    {
        var links = await AttachManyAsync([spec], ct);
        return links[0];
    }

    public async Task<RawLink[]> AttachManyAsync(AttachSpec[] specs, CancellationToken ct)
    {
        foreach (var spec in specs)
        {
            WireProbe.Require(spec.ClientHandle <= 100, $"client handle {spec.ClientHandle} exceeds our advertised handle-max.");
            WireProbe.Require(_links.All(l => l.ClientHandle != spec.ClientHandle || l.Detached),
                $"client handle {spec.ClientHandle} is already in use.");
            await SendFrameAsync(0, 0, 0x12, AttachFields(spec), [], splitWrites: false, ct);
        }

        var pending = specs.ToDictionary(spec => spec.Name, StringComparer.Ordinal);
        var results = new RawLink?[specs.Length];
        while (pending.Count > 0)
        {
            var frame = await ReadFrameAsync(ct);
            TraceFrame("recv", frame);
            if (frame.Code == 0x12 && frame.Performative is { } attachCommand)
            {
                var attach = ParseAttach(attachCommand);
                _trace?.Invoke($"    attach name={attach.Name} handle={attach.Handle} role={attach.Role} source={attach.SourceAddress ?? "<null>"} target={attach.TargetAddress ?? "<null>"} max={attach.MaxMessageSize?.ToString(CultureInfo.InvariantCulture) ?? "<null>"} initial={attach.InitialDeliveryCount}");
                if (!pending.ContainsKey(attach.Name))
                {
                    throw new ProbeException($"Unexpected Attach for link '{attach.Name}'.");
                }
                var spec = specs.First(item => item.Name == attach.Name);
                WireProbe.Require(attach.Role != spec.Receiver,
                    $"Attach '{attach.Name}' response role {attach.Role} did not oppose client role {spec.Receiver}.");
                WireProbe.Require(string.Equals(attach.TargetAddress, spec.Address, StringComparison.Ordinal) ||
                    string.Equals(attach.SourceAddress, spec.Address, StringComparison.Ordinal),
                    $"Attach '{attach.Name}' did not echo address '{spec.Address}' (source='{attach.SourceAddress ?? "<null>"}', target='{attach.TargetAddress ?? "<null>"}').");
                WireProbe.Require(_links.All(l => l.Detached || l.PeerHandle != attach.Handle),
                    $"Peer handle {attach.Handle} is not unique within the session.");
                WireProbe.Require(attach.MaxMessageSize == WireProbe.MaxMessageSize,
                    $"Attach '{attach.Name}' did not advertise the 256 KiB max-message-size (got {attach.MaxMessageSize?.ToString(CultureInfo.InvariantCulture) ?? "<null>"}).");
                var link = new RawLink
                {
                    Name = spec.Name,
                    ClientHandle = spec.ClientHandle,
                    ClientRole = spec.Receiver,
                    Address = spec.Address,
                    PeerHandle = attach.Handle,
                    PeerRole = attach.Role,
                    PeerSourceAddress = attach.SourceAddress,
                    PeerTargetAddress = attach.TargetAddress,
                    PeerMaxMessageSize = attach.MaxMessageSize
                };
                _links.Add(link);
                _activeLinks.Add(link);
                results[Array.FindIndex(specs, item => item.Name == spec.Name)] = link;
                pending.Remove(attach.Name);
                continue;
            }
            if (frame.Code == 0x13)
            {
                // A newly attached sender link can be granted credit by a Flow
                // that races the response to another link's Attach.
                ObserveFlow(frame);
                continue;
            }
            if (frame.Code == 0x16)
            {
                var detach = ParseDetach(frame.Performative!);
                throw new ProbeException($"Attach was rejected with Detach closed={detach.Closed}, error={FormatError(detach.Error)}.");
            }
            throw new ProbeException($"Unexpected {DescribeFrame(frame)} while awaiting Attach response.");
        }
        return results!;
    }

    private static object?[] AttachFields(AttachSpec spec) =>
    [
        spec.Name,
        spec.ClientHandle,
        spec.Receiver,
        null,
        null,
        new AmqpRaw(WireProbe.EncodeSource(spec.Address)),
        new AmqpRaw(WireProbe.EncodeTarget(spec.Address))
    ];

    public async Task ExpectAttachFailureAsync(AttachSpec spec, string expectedCondition, CancellationToken ct)
    {
        await SendFrameAsync(0, 0, 0x12, AttachFields(spec), [], splitWrites: false, ct);
        uint? peerHandle = null;
        while (true)
        {
            var frame = await ReadFrameAsync(ct);
            TraceFrame("recv", frame);
            if (frame.Code == 0x12)
            {
                var attach = ParseAttach(frame.Performative!);
                if (attach.Name == spec.Name)
                {
                    peerHandle = attach.Handle;
                    WireProbe.Require(attach.Role != spec.Receiver,
                        $"Rejected attach '{spec.Name}' still had response role {attach.Role}.");
                }
                continue;
            }
            if (frame.Code == 0x13)
            {
                ObserveFlow(frame);
                continue;
            }
            if (frame.Code == 0x16)
            {
                var detach = ParseDetach(frame.Performative!);
                if (peerHandle is not null)
                {
                    WireProbe.Require(detach.Handle == peerHandle.Value,
                        $"Rejection Detach handle {detach.Handle} did not match peer handle {peerHandle.Value} for '{spec.Name}'.");
                }
                else
                {
                    WireProbe.Require(detach.Handle == spec.ClientHandle,
                        $"Rejection Detach handle {detach.Handle} did not match client handle {spec.ClientHandle} for '{spec.Name}' without a prior Attach response.");
                }
                WireProbe.Require(detach.Closed, $"Rejected attach '{spec.Name}' Detach did not set closed=true.");
                WireProbe.Require(detach.Error is not null, $"Rejected attach '{spec.Name}' Detach had no Error.");
                WireProbe.Require(detach.Error!.Condition == expectedCondition,
                    $"Attach '{spec.Name}' rejected with '{detach.Error.Condition}', expected '{expectedCondition}' ({detach.Error.Description ?? "no description"}).");
                WireProbe.Require(!string.IsNullOrWhiteSpace(detach.Error.Description),
                    $"Attach rejection '{expectedCondition}' must include a description.");
                return;
            }
            if (frame.Code is 0x17 or 0x18)
            {
                ErrorInfo? error = frame.Performative is { } value ? ParseError(WireProbe.Field(value, 0)) : null;
                throw new ProbeException($"Attach '{spec.Name}' failed with session/connection {DescribeFrame(frame)} {FormatError(error)} instead of a link Detach.");
            }
            throw new ProbeException($"Unexpected {DescribeFrame(frame)} while awaiting attach rejection for '{spec.Name}'.");
        }
    }

    private static string FormatError(ErrorInfo? error) =>
        error is null ? "<none>" : $"{error.Condition} ({error.Description ?? "no description"})";

    public async Task DetachAsync(RawLink link, CancellationToken ct)
    {
        WireProbe.Require(!link.Detached, $"Link '{link.Name}' is already detached.");
        await SendFrameAsync(0, 0, 0x16, [link.ClientHandle, true], [], splitWrites: false, ct);
        while (true)
        {
            var frame = await ReadFrameAsync(ct);
            TraceFrame("recv", frame);
            if (frame.Code == 0x16)
            {
                var detach = ParseDetach(frame.Performative!);
                WireProbe.Require(detach.Handle == link.PeerHandle,
                    $"Detach response handle {detach.Handle} did not match link '{link.Name}' peer handle {link.PeerHandle}.");
                WireProbe.Require(detach.Closed, $"Detach response for '{link.Name}' did not set closed=true.");
                WireProbe.Require(detach.Error is null, $"Clean Detach for '{link.Name}' returned error {FormatError(detach.Error)}.");
                link.Detached = true;
                _activeLinks.Remove(link);
                return;
            }
            if (frame.Code == 0x13)
            {
                ObserveFlow(frame);
                continue;
            }
            throw new ProbeException($"Unexpected {DescribeFrame(frame)} while awaiting Detach response for '{link.Name}'.");
        }
    }

    public async Task GrantCreditAsync(RawLink link, uint credit, CancellationToken ct)
    {
        WireProbe.Require(link.ClientRole, $"GrantCredit requires a receiver link, '{link.Name}' is a sender.");
        await SendFrameAsync(0, 0, 0x13, FlowFields(link, credit, drain: false), [], splitWrites: false, ct);
    }

    public async Task<FlowInfo> DrainAsync(RawLink link, CancellationToken ct)
    {
        WireProbe.Require(link.ClientRole, $"Drain requires a receiver link, '{link.Name}' is a sender.");
        await SendFrameAsync(0, 0, 0x13, FlowFields(link, 0, drain: true), [], splitWrites: false, ct);
        while (true)
        {
            var frame = await ReadFrameAsync(ct);
            TraceFrame("recv", frame);
            if (frame.Code == 0x13)
            {
                var flow = ParseFlow(frame.Performative!);
                if (flow.Handle != link.PeerHandle)
                {
                    ObserveFlow(frame);
                    continue;
                }
                WireProbe.Require(flow.LinkCredit == 0, $"Drain response on '{link.Name}' carried link-credit={flow.LinkCredit}, expected 0.");
                WireProbe.Require(flow.DeliveryCount == link.DeliveredCount,
                    $"Drain response on '{link.Name}' carried delivery-count={flow.DeliveryCount}, expected {link.DeliveredCount}.");
                return flow;
            }
            if (frame.Code == 0x14)
            {
                throw new ProbeException($"Drain on '{link.Name}' unexpectedly delivered a message.");
            }
            if (frame.Code is 0x16 or 0x17 or 0x18)
            {
                throw new ProbeException($"Drain on '{link.Name}' ended with {DescribeFrame(frame)}.");
            }
            throw new ProbeException($"Unexpected {DescribeFrame(frame)} while awaiting Flow response for '{link.Name}'.");
        }
    }

    private object?[] FlowFields(RawLink link, uint credit, bool drain) =>
    [
        _nextIncomingTransferId,
        WireProbe.SessionWindow,
        _nextOutgoingTransferId,
        WireProbe.SessionWindow,
        link.ClientHandle,
        link.DeliveredCount,
        credit,
        null,
        drain,
        false
    ];

    public async Task SendMessageAsync(RawLink link, byte[] body, bool fragment, bool splitTcp, CancellationToken ct)
    {
        WireProbe.Require(!link.ClientRole, $"SendMessage requires a sender link, '{link.Name}' is a receiver.");
        await WaitForSenderCreditAsync(link, ct);
        uint deliveryId = AllocateDeliveryId();
        byte[] encoded = WireProbe.EncodeMessageData(body);
        byte[] tag = Guid.NewGuid().ToByteArray();

        if (!fragment)
        {
            await SendTransferFrameAsync(link, deliveryId, tag, more: false, encoded, splitTcp, ct);
            await AwaitAcceptedAsync(deliveryId, link, ct);
            return;
        }

        int maxChunk = Math.Max(128, (int)Math.Min((uint)ServerMaxFrameSize, 65536u) - 256);
        int chunkSize = Math.Max(1, Math.Min(maxChunk, encoded.Length / 3));
        WireProbe.Require(encoded.Length > chunkSize * 2, "fragmented payload did not require at least three transfer frames.");
        int offset = 0;
        int frameIndex = 0;
        int totalFrames = (encoded.Length + chunkSize - 1) / chunkSize;
        WireProbe.Require(totalFrames >= 3, $"fragmented payload split into only {totalFrames} transfer frames.");
        while (offset < encoded.Length)
        {
            int length = Math.Min(chunkSize, encoded.Length - offset);
            bool more = offset + length < encoded.Length;
            byte[] chunk = encoded.AsSpan(offset, length).ToArray();
            bool split = splitTcp && frameIndex == totalFrames - 1;
            if (frameIndex == 0)
            {
                await SendTransferFrameAsync(link, deliveryId, tag, more, chunk, split, ct);
            }
            else
            {
                await SendContinuationTransferFrameAsync(link, more, chunk, split, ct);
            }
            offset += length;
            frameIndex++;
        }
        await AwaitAcceptedAsync(deliveryId, link, ct);
    }

    public async Task<SendRejected> SendMessageExpectRejectedAsync(RawLink link, byte[] body, string expectedCondition, CancellationToken ct)
    {
        WireProbe.Require(!link.ClientRole, $"SendMessageExpectRejected requires a sender link, '{link.Name}' is a receiver.");
        await WaitForSenderCreditAsync(link, ct);
        uint deliveryId = AllocateDeliveryId();
        byte[] encoded = WireProbe.EncodeMessageData(body);
        await SendTransferFrameAsync(link, deliveryId, Guid.NewGuid().ToByteArray(), more: false, encoded, splitTcp: false, ct);

        while (true)
        {
            var frame = await ReadFrameAsync(ct);
            TraceFrame("recv", frame);
            if (frame.Code == 0x15)
            {
                var disposition = ParseDisposition(frame.Performative!);
                WireProbe.Require(disposition.First <= deliveryId && deliveryId <= disposition.Last,
                    $"Disposition [{disposition.First},{disposition.Last}] did not refer to delivery {deliveryId}.");
                WireProbe.Require(disposition.Role, "Sender-link delivery must be settled by a receiver-role disposition.");
                WireProbe.Require(disposition.State is not null, "Rejected disposition has no outcome state.");
                var stateCode = WireProbe.CodeOf(disposition.State!);
                WireProbe.Require(stateCode == 0x25, $"Expected Rejected outcome (0x25), got 0x{stateCode:X}.");
                var error = ParseError(WireProbe.Field(disposition.State!, 0));
                WireProbe.Require(error is not null, "Rejected outcome carried no error.");
                WireProbe.Require(error!.Condition == expectedCondition,
                    $"Rejected outcome condition was '{error.Condition}', expected '{expectedCondition}'.");
                WireProbe.Require(!string.IsNullOrWhiteSpace(error.Description), "Rejected outcome error must include a description.");
                return new SendRejected(deliveryId);
            }
            if (frame.Code == 0x13)
            {
                ObserveFlow(frame);
                continue;
            }
            throw new ProbeException($"Unexpected {DescribeFrame(frame)} while awaiting rejection disposition.");
        }
    }

    private async Task AwaitAcceptedAsync(uint deliveryId, RawLink link, CancellationToken ct)
    {
        while (true)
        {
            var frame = await ReadFrameAsync(ct);
            TraceFrame("recv", frame);
            if (frame.Code == 0x15)
            {
                var disposition = ParseDisposition(frame.Performative!);
                WireProbe.Require(disposition.First <= deliveryId && deliveryId <= disposition.Last,
                    $"Disposition [{disposition.First},{disposition.Last}] did not refer to delivery {deliveryId}.");
                WireProbe.Require(disposition.Role, $"Sender link '{link.Name}' was not settled by a receiver-role disposition.");
                WireProbe.Require(disposition.State is not null, "Accepted disposition has no state.");
                var code = WireProbe.CodeOf(disposition.State!);
                if (code == 0x24)
                {
                    return;
                }
                if (code == 0x25)
                {
                    var error = ParseError(WireProbe.Field(disposition.State!, 0));
                    throw new ProbeException($"Delivery {deliveryId} on '{link.Name}' was rejected: {FormatError(error)}.");
                }
                throw new ProbeException($"Delivery {deliveryId} on '{link.Name}' had unexpected outcome 0x{code:X}.");
            }
            if (frame.Code == 0x13)
            {
                ObserveFlow(frame);
                continue;
            }
            throw new ProbeException($"Unexpected {DescribeFrame(frame)} while awaiting Accepted disposition for delivery {deliveryId}.");
        }
    }

    private async Task SendTransferFrameAsync(RawLink link, uint deliveryId, byte[] tag, bool more, byte[] payload, bool splitTcp, CancellationToken ct)
    {
        object?[] fields = [link.ClientHandle, deliveryId, tag, (uint)0, false, more];
        await SendFrameAsync(0, 0, 0x14, fields, payload, splitTcp, ct);
        _nextOutgoingTransferId++;
    }

    private async Task SendContinuationTransferFrameAsync(RawLink link, bool more, byte[] payload, bool splitTcp, CancellationToken ct)
    {
        object?[] fields = [link.ClientHandle, null, null, null, null, more];
        await SendFrameAsync(0, 0, 0x14, fields, payload, splitTcp, ct);
        _nextOutgoingTransferId++;
    }

    public async Task<Delivery> ReceiveDeliveryAsync(RawLink link, CancellationToken ct)
    {
        WireProbe.Require(!link.Detached, $"Cannot receive on detached link '{link.Name}'.");
        WireProbe.Require(link.ClientRole, $"ReceiveDelivery requires a receiver link, '{link.Name}' is a sender.");
        using var buffer = new MemoryStream();
        uint? deliveryId = null;
        byte[]? tag = null;
        while (true)
        {
            var frame = await ReadFrameAsync(ct);
            TraceFrame("recv", frame);
            if (frame.Code == 0x14)
            {
                var transfer = frame.Performative!;
                uint handle = WireProbe.ToUInt32(WireProbe.Field(transfer, 0), "Transfer.handle");
                WireProbe.Require(handle == link.PeerHandle,
                    $"Transfer handle {handle} did not match link '{link.Name}' peer handle {link.PeerHandle}.");
                object? idRaw = WireProbe.Field(transfer, 1);
                object? tagRaw = WireProbe.Field(transfer, 2);
                bool more = WireProbe.Field(transfer, 5) as bool? ?? false;
                bool aborted = WireProbe.Field(transfer, 9) as bool? ?? false;
                WireProbe.Require(!aborted, "Server aborted a delivery.");
                if (deliveryId is null)
                {
                    WireProbe.Require(idRaw is not null, "First transfer frame omitted delivery-id.");
                    WireProbe.Require(tagRaw is byte[] { Length: > 0 }, "First transfer frame omitted delivery-tag.");
                    deliveryId = WireProbe.ToUInt32(idRaw, "Transfer.delivery-id");
                    tag = (byte[])tagRaw!;
                }
                else
                {
                    WireProbe.Require(idRaw is null, "Continuation transfer frame repeated delivery-id.");
                    WireProbe.Require(tagRaw is null, "Continuation transfer frame repeated delivery-tag.");
                }
                buffer.Write(frame.Payload);
                if (!more)
                {
                    link.DeliveredCount++;
                    byte[] messageBytes = buffer.ToArray();
                    if (_trace is not null && messageBytes.Length <= 512)
                    {
                        _trace($"    message-hex {Convert.ToHexString(messageBytes)}");
                    }
                    return new Delivery(deliveryId.Value, tag!, messageBytes);
                }
                continue;
            }
            if (frame.Code == 0x13)
            {
                // Record sender-link grants that arrive on the same session.
                ObserveFlow(frame);
                continue;
            }
            if (frame.Code is 0x16 or 0x17 or 0x18)
            {
                throw new ProbeException($"Link '{link.Name}' ended while awaiting delivery: {DescribeFrame(frame)}.");
            }
            throw new ProbeException($"Unexpected {DescribeFrame(frame)} while awaiting delivery on '{link.Name}'.");
        }
    }

    public async Task AcceptAsync(RawLink link, uint deliveryId, CancellationToken ct)
    {
        WireProbe.Require(link.ClientRole, $"Accept requires a receiver link, '{link.Name}' is a sender.");
        object?[] fields = [true, deliveryId, deliveryId, true, new AmqpRaw(WireProbe.EncodeAccepted())];
        await SendFrameAsync(0, 0, 0x15, fields, [], splitWrites: false, ct);
    }

    public async Task CloseGracefullyAsync(CancellationToken ct, bool expectEof = false)
    {
        await SendFrameAsync(0, 0, 0x17, [], [], splitWrites: false, ct);
        while (true)
        {
            var frame = await ReadFrameAsync(ct);
            TraceFrame("recv", frame);
            if (frame.Code == 0x17)
            {
                ErrorInfo? error = frame.Performative is null ? null : ParseError(WireProbe.Field(frame.Performative, 0));
                WireProbe.Require(error is null, $"Session End returned error {FormatError(error)}.");
                break;
            }
            if (frame.Code == 0x13)
            {
                ObserveFlow(frame);
                continue;
            }
            if (frame.Code is 0x16 or 0x14 or 0x15)
            {
                // Links may still be active when closing; their teardown frames can
                // race with End. Ignore them until the matching End arrives.
                continue;
            }
            throw new ProbeException($"Unexpected {DescribeFrame(frame)} while awaiting End response.");
        }
        await SendFrameAsync(0, 0, 0x18, [], [], splitWrites: false, ct);
        while (true)
        {
            var frame = await ReadFrameAsync(ct);
            TraceFrame("recv", frame);
            if (frame.Code == 0x18)
            {
                ErrorInfo? error = frame.Performative is null ? null : ParseError(WireProbe.Field(frame.Performative, 0));
                WireProbe.Require(error is null, $"Connection Close returned error {FormatError(error)}.");
                break;
            }
            if (frame.Code == 0x13)
            {
                ObserveFlow(frame);
                continue;
            }
            if (frame.Code is 0x16 or 0x17 or 0x14 or 0x15)
            {
                continue;
            }
            throw new ProbeException($"Unexpected {DescribeFrame(frame)} while awaiting Close response.");
        }
        if (expectEof)
        {
            await WaitForTcpEofAsync(ct);
        }
    }

    public async Task WaitForServerCloseAsync(CancellationToken ct)
    {
        while (true)
        {
            AmqpFrame frame;
            try
            {
                frame = await ReadFrameAsync(ct);
            }
            catch (ProbeException ex) when (ex.Message.Contains("closed", StringComparison.OrdinalIgnoreCase))
            {
                return;
            }
            TraceFrame("recv", frame);
            if (frame.Code == 0x18)
            {
                ErrorInfo? error = frame.Performative is null ? null : ParseError(WireProbe.Field(frame.Performative, 0));
                WireProbe.Require(error is null || error.Condition == "amqp:connection:forced",
                    $"Shutdown Close carried unexpected error {FormatError(error)}.");
                await WaitForTcpEofAsync(ct);
                return;
            }
            if (frame.Code == 0x17)
            {
                ErrorInfo? error = frame.Performative is null ? null : ParseError(WireProbe.Field(frame.Performative, 0));
                WireProbe.Require(error is null, $"Shutdown End carried error {FormatError(error)}.");
                continue;
            }
            if (frame.Code == 0x13)
            {
                ObserveFlow(frame);
                continue;
            }
            if (frame.Code == 0x16)
            {
                continue;
            }
            throw new ProbeException($"Unexpected {DescribeFrame(frame)} while waiting for broker shutdown close.");
        }
    }

    public static async Task<bool> SendDirectAmqpHeaderAsync(int port, CancellationToken ct)
    {
        using var client = new TcpClient { NoDelay = true };
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        cts.CancelAfter(OperationTimeout);
        try
        {
            await client.ConnectAsync(IPAddress.Loopback, port, cts.Token);
            using var stream = client.GetStream();
            await stream.WriteAsync(WireProbe.AmqpHeader, cts.Token);
            await stream.FlushAsync(cts.Token);

            byte[] response = new byte[8];
            int received = 0;
            while (received < response.Length)
            {
                int read = await stream.ReadAsync(response.AsMemory(received), cts.Token);
                if (read == 0)
                {
                    return true;
                }
                received += read;
            }
            if (!response.AsSpan().SequenceEqual(WireProbe.AmqpHeader))
            {
                return true;
            }

            // The server echoed the AMQP header. If it then speaks AMQP (for example
            // sending Open), it accepted the direct connection and this probe must fail.
            int trailing = await stream.ReadAsync(new byte[1], cts.Token);
            return trailing == 0;
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            throw new ProbeException("Broker did not reject or answer a direct AMQP header within the bounded timeout.");
        }
        catch (Exception ex) when (ex is IOException or SocketException)
        {
            return true;
        }
    }

    public async Task<bool> SendOversizedFrameAndAwaitCloseAsync(uint frameSize, CancellationToken ct)
    {
        Span<byte> header = stackalloc byte[4];
        BinaryPrimitives.WriteUInt32BigEndian(header, frameSize);
        await WriteBytesAsync(header.ToArray(), "oversized frame length", ct);
        try
        {
            using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            cts.CancelAfter(OperationTimeout);
            byte[] scratch = new byte[1024];
            while (true)
            {
                int read = await _stream.ReadAsync(scratch, cts.Token);
                if (read == 0)
                {
                    return true;
                }
            }
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            throw new ProbeException("Broker did not close the connection after an oversized frame length within the bounded timeout.");
        }
        catch (IOException)
        {
            return true;
        }
    }

    private async Task WaitForTcpEofAsync(CancellationToken ct)
    {
        try
        {
            using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            cts.CancelAfter(OperationTimeout);
            byte[] scratch = new byte[256];
            while (true)
            {
                int read = await _stream.ReadAsync(scratch, cts.Token);
                if (read == 0)
                {
                    return;
                }
            }
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            throw new ProbeException("Broker did not close TCP after Close within the bounded timeout.");
        }
        catch (IOException)
        {
            return;
        }
    }

    public void Abort()
    {
        try
        {
            _client.Client.LingerState = new LingerOption(true, 0);
        }
        catch
        {
        }
        Dispose();
    }

    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }
        _disposed = true;
        try
        {
            _stream.Dispose();
        }
        catch
        {
        }
        _client.Dispose();
    }

    private async Task<AmqpFrame> ReadFrameAsync(CancellationToken ct)
    {
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        cts.CancelAfter(OperationTimeout);
        try
        {
            byte[] header = await ReadExactlyCoreAsync(4, "frame header", cts.Token);
            uint size = BinaryPrimitives.ReadUInt32BigEndian(header);
            if (size is < 8 or > 4u * 1024 * 1024)
            {
                throw new ProbeException($"Server sent invalid frame size {size}.");
            }
            byte[] frame = new byte[size];
            header.CopyTo(frame, 0);
            await ReadExactlyCoreAsync(frame.AsMemory(4), "frame body", cts.Token);
            byte doff = frame[4];
            byte frameType = frame[5];
            ushort channel = BinaryPrimitives.ReadUInt16BigEndian(frame.AsSpan(6));
            int headerSize = doff * 4;
            WireProbe.Require(doff >= 2 && headerSize <= frame.Length,
                $"Server sent invalid frame header: doff={doff}, size={frame.Length}.");
            if (headerSize == frame.Length)
            {
                return new AmqpFrame(frameType, channel, null, []);
            }
            var decoder = new AmqpDecoder(frame, headerSize, frame.Length);
            object? value;
            try
            {
                value = decoder.DecodeValue();
            }
            catch (AmqpDecodeException ex)
            {
                throw new ProbeException($"Could not decode server frame ({WireProbe.HexPreview(frame)}): {ex.Message}", ex);
            }
            if (value is not AmqpDescribed described)
            {
                throw new ProbeException($"Server frame performative was not described: {WireProbe.Describe(value)}.");
            }
            byte[] payload = frame.AsSpan(decoder.Offset, frame.Length - decoder.Offset).ToArray();
            var result = new AmqpFrame(frameType, channel, described, payload);
            if (frameType == 0 && result.Code == 0x14)
            {
                _nextIncomingTransferId++;
            }
            return result;
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            throw new ProbeException($"Timed out after {OperationTimeout.TotalSeconds:0.#}s awaiting an AMQP frame.");
        }
        catch (EndOfStreamException ex)
        {
            throw new ProbeException("Broker closed the TCP connection while a frame was expected.", ex);
        }
        catch (IOException ex)
        {
            throw new ProbeException($"I/O error while reading a frame: {ex.Message}", ex);
        }
    }

    private async Task<byte[]> ReadExactAsync(int count, string what, CancellationToken ct)
    {
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        cts.CancelAfter(OperationTimeout);
        try
        {
            return await ReadExactlyCoreAsync(count, what, cts.Token);
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            throw new ProbeException($"Timed out after {OperationTimeout.TotalSeconds:0.#}s while reading {what}.");
        }
        catch (EndOfStreamException ex)
        {
            throw new ProbeException($"Broker closed the TCP connection while reading {what}.", ex);
        }
        catch (IOException ex)
        {
            throw new ProbeException($"I/O error while reading {what}: {ex.Message}", ex);
        }
    }

    private async Task<byte[]> ReadExactlyCoreAsync(int count, string what, CancellationToken ct)
    {
        if (count == 0)
        {
            return [];
        }
        byte[] bytes = new byte[count];
        int readTotal = 0;
        while (readTotal < count)
        {
            int read = await _stream.ReadAsync(bytes.AsMemory(readTotal, count - readTotal), ct);
            if (read == 0)
            {
                throw new EndOfStreamException($"EOF while reading {what} ({readTotal}/{count} bytes).");
            }
            readTotal += read;
        }
        return bytes;
    }

    private async Task ReadExactlyCoreAsync(Memory<byte> destination, string what, CancellationToken ct)
    {
        int readTotal = 0;
        while (readTotal < destination.Length)
        {
            int read = await _stream.ReadAsync(destination[readTotal..], ct);
            if (read == 0)
            {
                throw new EndOfStreamException($"EOF while reading {what} ({readTotal}/{destination.Length} bytes).");
            }
            readTotal += read;
        }
    }

    private async Task SendFrameAsync(byte frameType, ushort channel, ulong code, object?[] fields,
        byte[] payload, bool splitWrites, CancellationToken ct)
    {
        WireProbe.Require(code != 0, "Performative code must be non-zero.");
        byte[] performative = WireProbe.EncodeDescribed(code, fields);
        int total = 8 + performative.Length + payload.Length;
        byte[] frame = new byte[total];
        BinaryPrimitives.WriteUInt32BigEndian(frame.AsSpan(0), (uint)total);
        frame[4] = 2;
        frame[5] = frameType;
        BinaryPrimitives.WriteUInt16BigEndian(frame.AsSpan(6), channel);
        performative.CopyTo(frame.AsSpan(8));
        payload.CopyTo(frame.AsSpan(8 + performative.Length));
        TraceCommand("send", code, payload.Length);
        if (_trace is not null && frame.Length <= 256)
        {
            _trace($"    send-hex {Convert.ToHexString(frame)}");
        }
        await WriteBytesAsync(frame, $"AMQP frame code=0x{code:X}", ct, splitWrites);
    }

    private async Task WriteBytesAsync(byte[] bytes, string what, CancellationToken ct, bool splitWrites = false)
    {
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        cts.CancelAfter(OperationTimeout);
        try
        {
            if (!splitWrites)
            {
                await _stream.WriteAsync(bytes, cts.Token);
            }
            else
            {
                await WriteFragmentedAsync(bytes, cts.Token);
            }
            await _stream.FlushAsync(cts.Token);
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            throw new ProbeException($"Timed out after {OperationTimeout.TotalSeconds:0.#}s while writing {what}.");
        }
        catch (IOException ex)
        {
            throw new ProbeException($"I/O error while writing {what}: {ex.Message}", ex);
        }
    }

    private async Task WriteFragmentedAsync(byte[] bytes, CancellationToken ct)
    {
        int[] sizes = [3, 1, 2, Math.Max(1, bytes.Length / 2), bytes.Length];
        int offset = 0;
        foreach (int requested in sizes)
        {
            if (offset >= bytes.Length)
            {
                break;
            }
            int count = Math.Min(requested, bytes.Length - offset);
            await _stream.WriteAsync(bytes.AsMemory(offset, count), ct);
            await _stream.FlushAsync(ct);
            offset += count;
            await Task.Delay(3, ct);
        }
        if (offset < bytes.Length)
        {
            await _stream.WriteAsync(bytes.AsMemory(offset), ct);
        }
    }
}
