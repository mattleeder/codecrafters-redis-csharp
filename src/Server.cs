using System.Buffers;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;

namespace RedisClone;

record ServerDependencies(
    TcpListener Listener,
    UTF8Encoding Encoding,
    RespReader RespReader,
    ChannelWriter<PendingCommand> CommandChannel,
    ILogger<Server> Logger,
    IStreamFactory StreamFactory,
    ServerConfiguration ServerConfiguration,
    SessionContextFactory SessionContextFactory
);

record ReplicaServerDependencies(
    TcpClient Client,
    TcpListener Listener,
    UTF8Encoding Encoding,
    RespReader RespReader,
    ChannelWriter<PendingCommand> CommandChannel,
    ILogger<Server> Logger,
    IStreamFactory StreamFactory,
    ServerConfiguration ServerConfiguration,
    SessionContextFactory SessionContextFactory
) : ServerDependencies(
    Listener,
    Encoding,
    RespReader,
    CommandChannel,
    Logger,
    StreamFactory,
    ServerConfiguration,
    SessionContextFactory
)
{
    public static ReplicaServerDependencies FromServerDependencies(TcpClient client, ServerDependencies serverDependencies)
    {
        return new (
            client,
            serverDependencies.Listener,
            serverDependencies.Encoding,
            serverDependencies.RespReader,
            serverDependencies.CommandChannel,
            serverDependencies.Logger,
            serverDependencies.StreamFactory,
            serverDependencies.ServerConfiguration,
            serverDependencies.SessionContextFactory
        );
    }
}

static class ServerFactory
{
    public static Server Create(ServerDependencies dependencies)
    {
        return dependencies switch
        {
            ReplicaServerDependencies replica => new ReplicaServer(replica),
            _ => new PrimaryServer(dependencies)
        };
    }
}

abstract class Server
{
    protected readonly TcpListener listener;
    protected readonly UTF8Encoding encoding;
    protected readonly RespReader respReader;
    protected readonly ChannelWriter<PendingCommand> commandChannel;
    protected readonly ILogger<Server> logger;
    protected readonly IStreamFactory streamFactory;
    protected readonly ServerConfiguration serverConfiguration;
    protected readonly SessionContextFactory sessionContextFactory;

    public Server(ServerDependencies dependencies)
    {
        listener = dependencies.Listener;
        encoding = dependencies.Encoding;
        respReader = dependencies.RespReader;
        commandChannel = dependencies.CommandChannel;
        logger = dependencies.Logger;
        streamFactory = dependencies.StreamFactory;
        serverConfiguration = dependencies.ServerConfiguration;
        sessionContextFactory = dependencies.SessionContextFactory;
    }
    abstract public Task Run(CancellationToken cancellationToken = default);

    protected virtual async Task HandleBadClientMessage(TcpClient client, Stream stream, Exception exception)
    {
        logger.LogWarning("{Exception}", exception);
        ArrayBufferWriter<byte> writer = new();
        RespWriter.WriteSimpleError(exception.Message, encoding, writer);
        await stream.WriteAsync(writer.WrittenMemory);
        client.Close();
    }

    protected  virtual async Task HandleServerError(TcpClient client, Stream stream, Exception exception)
    {
        logger.LogError("{Exception}", exception);
        ArrayBufferWriter<byte> writer = new();
        RespWriter.WriteSimpleError("Server error", encoding, writer);
        await stream.WriteAsync(writer.WrittenMemory);
        client.Close();
    }

    protected  virtual async Task HandleSessionCommand(ISessionCommand sessionCommand, SessionContext session)
    {
        ArrayBufferWriter<byte> writer = new();
        await sessionCommand.ExecuteOnSession(session, writer);
        byte[] serverMessage = writer.WrittenSpan.ToArray();
        await session.RawStream.WriteAsync(serverMessage);

        logger.LogInformation("Server response: {response}", encoding.GetString(serverMessage));
    }

    protected async Task HandleCommand(PendingCommand pendingCommand, SessionContext session)
    {
        await session.CommandChannel.WriteAsync(pendingCommand);
        byte[] serverMessage = await pendingCommand.Tcs.Task;
        await session.RawStream.WriteAsync(serverMessage);

        logger.LogInformation("Server response: {response}", encoding.GetString(serverMessage));
    }

    protected async Task HandleTransactionCommand(PendingCommand pendingCommand, SessionContext session)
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
};

class PrimaryServer : Server
{
    public PrimaryServer(ServerDependencies deps) : base(deps) { }

    public override async Task Run(CancellationToken cancellationToken = default)
    {
        Task executorTask = Task.Run(() => CommandPropagator.Run(), CancellationToken.None);

        listener.Start();
        logger.LogInformation("Server started on port {Endpoint}...", listener.LocalEndpoint);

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
            SimpleBufferedStream stream = new(rawStream, Configuration.BufferedStreamSize);
            SessionContext session = sessionContextFactory(
                (IPEndPoint)client.Client.RemoteEndPoint!,
                rawStream,
                stream, 
                commandChannel, 
                serverConfiguration
                );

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
                    PendingCommand pendingCommand = new(command, tcs, value);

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

class ReplicaServer : Server
{
    private readonly TcpClient primaryConnection;
    public ReplicaServer(ReplicaServerDependencies deps) : base(deps)
    {
        primaryConnection = deps.Client;
    }

    private void ClosePrimaryConnection()
    {
        logger.LogWarning("Closing connection");
        primaryConnection.Close();
    }

    private async Task HandleServerError(Exception exception)
    {
        logger.LogError("{Exception}", exception);
    }

    private async Task PerformReplicationHandshake(Stream rawStream, SimpleBufferedStream bufferedStream)
    {
        await ReplicationHandshake.PerformHandshake(rawStream, bufferedStream, respReader, serverConfiguration, logger);
    }

    private async Task HandlePrimaryConnectionCommand(PendingCommand pendingCommand)
    {
        await commandChannel.WriteAsync(pendingCommand);
        byte[] serverMessage = await pendingCommand.Tcs.Task;
        logger.LogInformation("Server response: {response}", encoding.GetString(serverMessage));
    }

    private async Task HandleWriteCommand()
    {
        byte[] serverMessage = serverConfiguration.Encoding.GetBytes("Replica cannot process write commands");
        logger.LogInformation("Server response: {response}", encoding.GetString(serverMessage));
    }

    public override async Task Run(CancellationToken cancellationToken = default)
    {
        if (serverConfiguration.PrimaryEndPoint == null)
        {
            throw new NullReferenceException("Primary End Point should not be null");
        }

        primaryConnection.Connect(serverConfiguration.PrimaryEndPoint);
        Stream primaryRawStream = streamFactory.CreateStream(primaryConnection.GetStream());
        SimpleBufferedStream bufferedPrimaryStream = new(primaryRawStream, Configuration.BufferedStreamSize);

        logger.LogInformation("Replica server connected to {Connection}", primaryConnection.Client.RemoteEndPoint);

        await PerformReplicationHandshake(primaryRawStream, bufferedPrimaryStream);
        
        _ = Task.Run(() => HandlePrimaryConnection(primaryRawStream, bufferedPrimaryStream), CancellationToken.None);

        listener.Start();
        while (true)
        {
            try
            {
                TcpClient client = await listener.AcceptTcpClientAsync(cancellationToken);
                logger.LogInformation("Client connected {Endpoint}...", client.Client.RemoteEndPoint);
                _ = Task.Run(() => HandleClient(client), CancellationToken.None);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }
    }

    private async Task HandlePrimaryConnection(Stream rawStream, SimpleBufferedStream bufferedStream)
    {
        using (primaryConnection)
        {
            SessionContext session = sessionContextFactory(
                (IPEndPoint)primaryConnection.Client.RemoteEndPoint!,
                rawStream,
                bufferedStream, 
                commandChannel, 
                serverConfiguration
                );
                
            while (true)
            {   
                try
                {
                    if (rawStream is IDebugStream debugStream)
                    {
                        debugStream.PrintNewCapturedBytes();
                    }

                    RespValue? value = await respReader.ReadValue(bufferedStream);
                    
                    if (value == null)
                    {   
                        logger.LogInformation("Primary disconnected");
                        break;
                    }

                    ICommand command = CommandParser.Parse(value);
                    TaskCompletionSource<byte[]> tcs = new();
                    PendingCommand pendingCommand = new(command, tcs, value);
                    if (pendingCommand.Command is ISessionCommand sessionCommand)
                    {
                        await HandleSessionCommand(sessionCommand, session);
                    }
                    else
                    {
                        await HandlePrimaryConnectionCommand(pendingCommand);
                    }

                }
                catch (IOException)
                {
                    logger.LogInformation("Client disconnected");
                    break;
                }
                catch (Exception exception)
                {
                    logger.LogCritical("Handling unspecified exception");
                    await HandleServerError(exception);
                    break;
                }
            }
        }
    }

    private async Task HandleClient(TcpClient client)
    {
        using (client)
        {
            Stream rawStream = streamFactory.CreateStream(client.GetStream());
            SimpleBufferedStream stream = new(rawStream, Configuration.BufferedStreamSize);
            SessionContext session = sessionContextFactory(
                (IPEndPoint)client.Client.RemoteEndPoint!,
                rawStream,
                stream, 
                commandChannel, 
                serverConfiguration
                );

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
                    PendingCommand pendingCommand = new(command, tcs, value);

                    if (pendingCommand.Command is IWrites)
                    {
                        await HandleWriteCommand();
                    }
                    else if (pendingCommand.Command is ISessionCommand sessionCommand)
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

static class ReplicationHandshake
{
    static async public Task PerformHandshake(Stream rawStream, SimpleBufferedStream bufferedStream, RespReader respReader, ServerConfiguration serverConfiguration, ILogger logger)
    {
        Encoding encoding = serverConfiguration.Encoding;

        logger.LogInformation("Performing replication handshake...");
        ArrayBufferWriter<byte> writer = new();

        // Send PING
        RespWriter.WriteArrayHeader(1, encoding, writer);
        RespWriter.WriteBulkString("PING", encoding, writer);
        await rawStream.WriteAsync(writer.WrittenSpan.ToArray());
        
        // Expect OK
        RespValue? value = await respReader.ReadValue(bufferedStream);
        logger.LogInformation("Replication handshake: Sent PING received, '{message}'", value?.ToString());

        // Send REPLCONF listening-port
        writer.Clear();
        RespWriter.WriteArrayHeader(3, encoding, writer);
        RespWriter.WriteBulkString("REPLCONF", encoding, writer);
        RespWriter.WriteBulkString("listening-port", encoding, writer);
        RespWriter.WriteBulkString(serverConfiguration.Port.ToString(), encoding, writer);
        await rawStream.WriteAsync(writer.WrittenSpan.ToArray());

        // Expect OK
        value = await respReader.ReadValue(bufferedStream);
        logger.LogInformation("Replication handshake: Sent REPLCONF listening-port {port}, received '{message}'", serverConfiguration.Port, value?.ToString());

        // Send REPLCONF capa psync2
        writer.Clear();
        RespWriter.WriteArrayHeader(3, encoding, writer);
        RespWriter.WriteBulkString("REPLCONF", encoding, writer);
        RespWriter.WriteBulkString("capa", encoding, writer);
        RespWriter.WriteBulkString("psync2", encoding, writer);
        await rawStream.WriteAsync(writer.WrittenSpan.ToArray());

        // Expect OK
        value = await respReader.ReadValue(bufferedStream);
        logger.LogInformation("Replication handshake: Sent REPLCONF capa psync2, received '{message}'", value?.ToString());

        // Send PSYNC ? -1
        writer.Clear();
        RespWriter.WriteArrayHeader(3, encoding, writer);
        RespWriter.WriteBulkString("PSYNC", encoding, writer);
        RespWriter.WriteBulkString("?", encoding, writer);
        RespWriter.WriteBulkString("-1", encoding, writer);
        await rawStream.WriteAsync(writer.WrittenSpan.ToArray());

        // Expect +FULLRESYNC <REPL_ID> 0\r\n
        value = await respReader.ReadValue(bufferedStream);
        logger.LogInformation("Replication handshake: Sent PSYNC ? -1, received '{message}'", value?.ToString());

        // Read RDB file
        // $<length_of_file>\r\n<binary_contents_of_file>
        // @TODO: only read until EOF
        ArrayBufferWriter<byte> rdbWriter = new();
        await RDBReader.ReadRDB(bufferedStream, rdbWriter);
        string rdbString = encoding.GetString(rdbWriter.WrittenSpan.ToArray());

        logger.LogInformation("RDB string:\n{RDB String}", rdbString);
        logger.LogInformation("RDB Bytes:\n{RDB Bytes}", rdbWriter.WrittenSpan.ToArray());
        logger.LogInformation("Handshake complete!");
    }
}