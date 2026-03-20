using System.Buffers;
using System.Net.Sockets;
using System.Text;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;

namespace RedisClone;

class Server
{
    private readonly TcpListener listener;
    private readonly UTF8Encoding encoding;
    private readonly RespReader respReader;
    private readonly ChannelWriter<PendingCommand> commandChannel;
    private readonly ILogger<Server> logger;
    private readonly IStreamFactory streamFactory;
    private readonly ServerConfiguration serverConfiguration;
    private readonly SessionContextFactory sessionContextFactory;

    public Server(
        TcpListener listener, 
        UTF8Encoding encoding, 
        RespReader respReader, 
        ChannelWriter<PendingCommand> commandChannel,
        ILogger<Server> logger,
        IStreamFactory streamFactory,
        ServerConfiguration serverConfiguration,
        SessionContextFactory sessionContextFactory
        )
    {
        this.listener = listener;
        this.encoding = encoding;
        this.respReader = respReader;
        this.commandChannel = commandChannel;
        this.logger = logger;
        this.streamFactory = streamFactory;
        this.serverConfiguration = serverConfiguration;
        this.sessionContextFactory = sessionContextFactory;
    }

    private async Task HandleBadClientMessage(TcpClient client, Stream stream, Exception exception)
    {
        logger.LogWarning("{Exception}", exception);
        ArrayBufferWriter<byte> writer = new();
        RespWriter.WriteSimpleError(exception.Message, encoding, writer);
        await stream.WriteAsync(writer.WrittenMemory);
        client.Close();
    }

    private async Task HandleServerError(TcpClient client, Stream stream, Exception exception)
    {
        logger.LogError("{Exception}", exception);
        ArrayBufferWriter<byte> writer = new();
        RespWriter.WriteSimpleError("Server error", encoding, writer);
        await stream.WriteAsync(writer.WrittenMemory);
        client.Close();
    }

    private async Task HandleSessionCommand(ISessionCommand sessionCommand, SessionContext session)
    {
        ArrayBufferWriter<byte> writer = new();
        await sessionCommand.ExecuteOnSession(session, writer);
        byte[] serverMessage = writer.WrittenSpan.ToArray();
        await session.RawStream.WriteAsync(serverMessage);

        logger.LogInformation("Server response: {response}", encoding.GetString(serverMessage));
    }
    private async Task HandleTransactionCommand(PendingCommand pendingCommand, SessionContext session)
    {
        ArrayBufferWriter<byte> writer = new();
        if (pendingCommand.Command is IBlockingCommand)
        {
            // Blocking commands will hang, dont allow them
            RespWriter.WriteSimpleError("ERR Cannot use blocking commands in a transaction", session.Encoding, writer);
        } else
        {
            session.AddCommandToTransaction(pendingCommand);
            RespWriter.WriteSimpleString("QUEUED", session.Encoding, writer);
        }
        await session.RawStream.WriteAsync(writer.WrittenSpan.ToArray());
        logger.LogInformation("Queueing command");
    }
    private async Task HandleCommand(PendingCommand pendingCommand, SessionContext session)
    {
        await session.CommandChannel.WriteAsync(pendingCommand);
        byte[] serverMessage = await pendingCommand.Tcs.Task;
        await session.RawStream.WriteAsync(serverMessage);

        logger.LogInformation("Server response: {response}", encoding.GetString(serverMessage));
    }

    private async Task PerformReplicationHandshake()
    {
        logger.LogInformation("Performing replication handshake...");

        TcpClient client = new();
        client.Connect(serverConfiguration.PrimaryEndPoint!);
        NetworkStream stream = client.GetStream();

        byte[] buffer = new byte[Configuration.ReplicationHandshakeBufferSize];
        ArrayBufferWriter<byte> writer = new();

        // Send PING
        RespWriter.WriteArrayHeader(1, encoding, writer);
        RespWriter.WriteBulkString("PING", encoding, writer);
        await stream.WriteAsync(writer.WrittenSpan.ToArray());
        
        int receivedBytes = await stream.ReadAsync(buffer);
        string receivedMessage = encoding.GetString(buffer[0..receivedBytes]);

        logger.LogInformation("Replication handshake: Sent PING received, '{message}'", receivedMessage);

        // Send REPLCONF listening-port
        writer.Clear();
        RespWriter.WriteArrayHeader(3, encoding, writer);
        RespWriter.WriteBulkString("REPLCONF", encoding, writer);
        RespWriter.WriteBulkString("listening-port", encoding, writer);
        RespWriter.WriteBulkString(serverConfiguration.Port.ToString(), encoding, writer);
        await stream.WriteAsync(writer.WrittenSpan.ToArray());

        receivedBytes = await stream.ReadAsync(buffer);
        receivedMessage = encoding.GetString(buffer[0..receivedBytes]);

        logger.LogInformation("Replication handshake: Sent REPLCONF listening-port {port}, received '{message}'", serverConfiguration.Port, receivedMessage);

        // Send REPLCONF capa psync2
        writer.Clear();
        RespWriter.WriteArrayHeader(3, encoding, writer);
        RespWriter.WriteBulkString("REPLCONF", encoding, writer);
        RespWriter.WriteBulkString("capa", encoding, writer);
        RespWriter.WriteBulkString("psync2", encoding, writer);
        await stream.WriteAsync(writer.WrittenSpan.ToArray());

        receivedBytes = await stream.ReadAsync(buffer);
        receivedMessage = encoding.GetString(buffer[0..receivedBytes]);

        logger.LogInformation("Replication handshake: Sent REPLCONF capa psync2, received '{message}'", receivedMessage);

        // Send PSYNC ? -1
        writer.Clear();
        RespWriter.WriteArrayHeader(3, encoding, writer);
        RespWriter.WriteBulkString("PSYNC", encoding, writer);
        RespWriter.WriteBulkString("?", encoding, writer);
        RespWriter.WriteBulkString("-1", encoding, writer);
        await stream.WriteAsync(writer.WrittenSpan.ToArray());

        receivedBytes = await stream.ReadAsync(buffer);
        receivedMessage = encoding.GetString(buffer[0..receivedBytes]);

        logger.LogInformation("Replication handshake: Sent PSYNC ? -1, received '{message}'", receivedMessage);
    }

    public async Task Run(CancellationToken cancellationToken = default)
    {
        listener.Start();
        logger.LogInformation("Server started on port {Endpoint}...", listener.LocalEndpoint);

        if (serverConfiguration.Role == ServerRole.Replica)
        {
            await PerformReplicationHandshake();
        }

        while (true)
        {
            try
            {
                TcpClient client = await listener.AcceptTcpClientAsync(cancellationToken);
                logger.LogInformation("Client connected {Endpoint}...", client.Client.RemoteEndPoint);
                // CancellationToken.None ensures in-flight clients complete even after shutdown
                _ = Task.Run(() => HandleClient(client), CancellationToken.None);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }
    }

    private async Task HandleClient(TcpClient client)
    {
        using (client)
        {
            Stream rawStream = streamFactory.CreateStream(client.GetStream());
            SimpleBufferedStream stream = new(rawStream, Configuration.RespReaderBufferedStreamSize);
            SessionContext session = sessionContextFactory(rawStream, stream, commandChannel, serverConfiguration);

            while (true)
            {   
                try
                {
                    if (session.RawStream is IDebugStream debugStream)
                    {
                        debugStream.PrintNewCapturedBytes();
                    }

                    RespValue? value = await respReader.ReadValue(session.BufferedStream);
                    
                    if (value == null)
                    {   
                        logger.LogInformation("Client disconnected");
                        break;
                    }

                    ICommand command = CommandParser.Parse(value);
                    TaskCompletionSource<byte[]> tcs = new();
                    PendingCommand pendingCommand = new(command, tcs);

                    if (pendingCommand.Command is ISessionCommand sessionCommand)
                    {
                        await HandleSessionCommand(sessionCommand, session);
                    }
                    else if (session.IsTransactionActive)
                    {
                        await HandleTransactionCommand(pendingCommand, session);
                    }
                    else
                    {
                        await HandleCommand(pendingCommand, session);
                    }

                }
                catch (IOException)
                {
                    logger.LogInformation("Client disconnected");
                    break;
                }
                catch (RespReaderException exception)
                {
                    await HandleBadClientMessage(client, session.RawStream, exception);
                    break;
                }
                catch (CommandParserException exception)
                {
                    await HandleBadClientMessage(client, session.RawStream, exception);
                    break;
                }
                catch (RespWriterException exception)
                {
                    await HandleServerError(client, session.RawStream, exception);
                    break;
                }
                catch (SessionException exception)
                {
                    ArrayBufferWriter<byte> writer = new();
                    RespWriter.WriteSimpleError(exception.Message, session.Encoding, writer);
                    await session.RawStream.WriteAsync(writer.WrittenSpan.ToArray());
                }
                catch (Exception exception)
                {
                    logger.LogCritical("Handling unspecified exception");
                    await HandleServerError(client, session.RawStream, exception);
                    break;
                }
            }
        }
    }
}