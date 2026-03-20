using System.Buffers;
using System.Net.Sockets;
using System.Text;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;

namespace RedisClone;

record ServerDependencies(
    UTF8Encoding Encoding,
    RespReader RespReader,
    ChannelWriter<PendingCommand> CommandChannel,
    ILogger<Server> Logger,
    IStreamFactory StreamFactory,
    ServerConfiguration ServerConfiguration,
    SessionContextFactory SessionContextFactory
);

record PrimaryServerDependencies(
    TcpListener Listener,
    UTF8Encoding Encoding,
    RespReader RespReader,
    ChannelWriter<PendingCommand> CommandChannel,
    ILogger<Server> Logger,
    IStreamFactory StreamFactory,
    ServerConfiguration ServerConfiguration,
    SessionContextFactory SessionContextFactory
) : ServerDependencies(
    Encoding,
    RespReader,
    CommandChannel,
    Logger,
    StreamFactory,
    ServerConfiguration,
    SessionContextFactory
)
{
    public static PrimaryServerDependencies FromServerDependencies(TcpListener listener, ServerDependencies serverDependencies)
    {
        return new (
            listener,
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

record ReplicaServerDependencies(
    TcpClient Client,
    UTF8Encoding Encoding,
    RespReader RespReader,
    ChannelWriter<PendingCommand> CommandChannel,
    ILogger<Server> Logger,
    IStreamFactory StreamFactory,
    ServerConfiguration ServerConfiguration,
    SessionContextFactory SessionContextFactory
) : ServerDependencies(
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
            PrimaryServerDependencies primary => new PrimaryServer(primary),
            ReplicaServerDependencies replica => new ReplicaServer(replica),
            _ => throw new ArgumentOutOfRangeException()
        };
    }
}


abstract class Server
{
    protected readonly UTF8Encoding encoding;
    protected readonly RespReader respReader;
    protected readonly ChannelWriter<PendingCommand> commandChannel;
    protected readonly ILogger<Server> logger;
    protected readonly IStreamFactory streamFactory;
    protected readonly ServerConfiguration serverConfiguration;
    protected readonly SessionContextFactory sessionContextFactory;

    public Server(ServerDependencies dependencies)
    {
        encoding = dependencies.Encoding;
        respReader = dependencies.RespReader;
        commandChannel = dependencies.CommandChannel;
        logger = dependencies.Logger;
        streamFactory = dependencies.StreamFactory;
        serverConfiguration = dependencies.ServerConfiguration;
        sessionContextFactory = dependencies.SessionContextFactory;
    }
    abstract public Task Run(CancellationToken cancellationToken = default);
};

class PrimaryServer : Server
{
    private readonly TcpListener listener;
    public PrimaryServer(PrimaryServerDependencies deps) : base(deps)
    {
        listener = deps.Listener;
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

    override public async Task Run(CancellationToken cancellationToken = default)
    {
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

class ReplicaServer : Server
{
    private readonly TcpClient client;
    public ReplicaServer(ReplicaServerDependencies deps) : base(deps)
    {
        client = deps.Client;
    }

    private void CloseConnection()
    {
        logger.LogWarning("Closing connection");
        client.Close();
    }

    private async Task HandleServerError(Exception exception)
    {
        logger.LogError("{Exception}", exception);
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

    private async Task HandleCommand(PendingCommand pendingCommand)
    {
        await commandChannel.WriteAsync(pendingCommand);
        byte[] serverMessage = await pendingCommand.Tcs.Task;
        logger.LogInformation("Server response: {response}", encoding.GetString(serverMessage));
    }

    override public async Task Run(CancellationToken cancellationToken = default)
    {
        if (serverConfiguration.PrimaryEndPoint == null)
        {
            throw new NullReferenceException("Primary End Point should not be null");
        }

        client.Connect(serverConfiguration.PrimaryEndPoint);
        logger.LogInformation("Replica server connected to {Connection}", client.Client.RemoteEndPoint);

        await PerformReplicationHandshake();
        await HandleClient();
    }

    private async Task HandleClient()
    {
        using (client)
        {
            Stream rawStream = streamFactory.CreateStream(client.GetStream());
            SimpleBufferedStream bufferedStream = new(rawStream, Configuration.RespReaderBufferedStreamSize);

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
                    PendingCommand pendingCommand = new(command, tcs);
                    await HandleCommand(pendingCommand);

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
}

// class ServerOld
// {
//     private readonly TcpListener listener;
//     private readonly UTF8Encoding encoding;
//     private readonly RespReader respReader;
//     private readonly ChannelWriter<PendingCommand> commandChannel;
//     private readonly ILogger<Server> logger;
//     private readonly IStreamFactory streamFactory;
//     private readonly ServerConfiguration serverConfiguration;
//     private readonly SessionContextFactory sessionContextFactory;

//     public Server(
//         TcpListener listener, 
//         UTF8Encoding encoding, 
//         RespReader respReader, 
//         ChannelWriter<PendingCommand> commandChannel,
//         ILogger<Server> logger,
//         IStreamFactory streamFactory,
//         ServerConfiguration serverConfiguration,
//         SessionContextFactory sessionContextFactory
//         )
//     {
//         this.listener = listener;
//         this.encoding = encoding;
//         this.respReader = respReader;
//         this.commandChannel = commandChannel;
//         this.logger = logger;
//         this.streamFactory = streamFactory;
//         this.serverConfiguration = serverConfiguration;
//         this.sessionContextFactory = sessionContextFactory;
//     }


//     private async Task HandleTransactionCommand(PendingCommand pendingCommand, SessionContext session)
//     {
//         ArrayBufferWriter<byte> writer = new();
//         if (pendingCommand.Command is IBlockingCommand)
//         {
//             // Blocking commands will hang, dont allow them
//             RespWriter.WriteSimpleError("ERR Cannot use blocking commands in a transaction", session.Encoding, writer);
//         } else
//         {
//             session.AddCommandToTransaction(pendingCommand);
//             RespWriter.WriteSimpleString("QUEUED", session.Encoding, writer);
//         }
//         await session.RawStream.WriteAsync(writer.WrittenSpan.ToArray());
//         logger.LogInformation("Queueing command");
//     }
//     private async Task HandleCommand(PendingCommand pendingCommand, SessionContext session)
//     {
//         await session.CommandChannel.WriteAsync(pendingCommand);
//         byte[] serverMessage = await pendingCommand.Tcs.Task;
//         await session.RawStream.WriteAsync(serverMessage);

//         logger.LogInformation("Server response: {response}", encoding.GetString(serverMessage));
//     }

//     private async Task PerformReplicationHandshake()
//     {
//         logger.LogInformation("Performing replication handshake...");

//         TcpClient client = new();
//         client.Connect(serverConfiguration.PrimaryEndPoint!);
//         NetworkStream stream = client.GetStream();

//         byte[] buffer = new byte[Configuration.ReplicationHandshakeBufferSize];
//         ArrayBufferWriter<byte> writer = new();

//         // Send PING
//         RespWriter.WriteArrayHeader(1, encoding, writer);
//         RespWriter.WriteBulkString("PING", encoding, writer);
//         await stream.WriteAsync(writer.WrittenSpan.ToArray());
        
//         int receivedBytes = await stream.ReadAsync(buffer);
//         string receivedMessage = encoding.GetString(buffer[0..receivedBytes]);

//         logger.LogInformation("Replication handshake: Sent PING received, '{message}'", receivedMessage);

//         // Send REPLCONF listening-port
//         writer.Clear();
//         RespWriter.WriteArrayHeader(3, encoding, writer);
//         RespWriter.WriteBulkString("REPLCONF", encoding, writer);
//         RespWriter.WriteBulkString("listening-port", encoding, writer);
//         RespWriter.WriteBulkString(serverConfiguration.Port.ToString(), encoding, writer);
//         await stream.WriteAsync(writer.WrittenSpan.ToArray());

//         receivedBytes = await stream.ReadAsync(buffer);
//         receivedMessage = encoding.GetString(buffer[0..receivedBytes]);

//         logger.LogInformation("Replication handshake: Sent REPLCONF listening-port {port}, received '{message}'", serverConfiguration.Port, receivedMessage);

//         // Send REPLCONF capa psync2
//         writer.Clear();
//         RespWriter.WriteArrayHeader(3, encoding, writer);
//         RespWriter.WriteBulkString("REPLCONF", encoding, writer);
//         RespWriter.WriteBulkString("capa", encoding, writer);
//         RespWriter.WriteBulkString("psync2", encoding, writer);
//         await stream.WriteAsync(writer.WrittenSpan.ToArray());

//         receivedBytes = await stream.ReadAsync(buffer);
//         receivedMessage = encoding.GetString(buffer[0..receivedBytes]);

//         logger.LogInformation("Replication handshake: Sent REPLCONF capa psync2, received '{message}'", receivedMessage);

//         // Send PSYNC ? -1
//         writer.Clear();
//         RespWriter.WriteArrayHeader(3, encoding, writer);
//         RespWriter.WriteBulkString("PSYNC", encoding, writer);
//         RespWriter.WriteBulkString("?", encoding, writer);
//         RespWriter.WriteBulkString("-1", encoding, writer);
//         await stream.WriteAsync(writer.WrittenSpan.ToArray());

//         receivedBytes = await stream.ReadAsync(buffer);
//         receivedMessage = encoding.GetString(buffer[0..receivedBytes]);

//         logger.LogInformation("Replication handshake: Sent PSYNC ? -1, received '{message}'", receivedMessage);
//     }

//     public async Task Run(CancellationToken cancellationToken = default)
//     {
//         listener.Start();
//         logger.LogInformation("Server started on port {Endpoint}...", listener.LocalEndpoint);

//         if (serverConfiguration.Role == ServerRole.Replica)
//         {
//             await PerformReplicationHandshake();
//         }

//         while (true)
//         {
//             try
//             {
//                 TcpClient client = await listener.AcceptTcpClientAsync(cancellationToken);
//                 logger.LogInformation("Client connected {Endpoint}...", client.Client.RemoteEndPoint);
//                 // CancellationToken.None ensures in-flight clients complete even after shutdown
//                 _ = Task.Run(() => HandleClient(client), CancellationToken.None);
//             }
//             catch (OperationCanceledException)
//             {
//                 break;
//             }
//         }
//     }

//     private async Task HandleClient(TcpClient client)
//     {
//         using (client)
//         {
//             Stream rawStream = streamFactory.CreateStream(client.GetStream());
//             SimpleBufferedStream stream = new(rawStream, Configuration.RespReaderBufferedStreamSize);
//             SessionContext session = sessionContextFactory(rawStream, stream, commandChannel, serverConfiguration);

//             while (true)
//             {   
//                 try
//                 {
//                     if (session.RawStream is IDebugStream debugStream)
//                     {
//                         debugStream.PrintNewCapturedBytes();
//                     }

//                     RespValue? value = await respReader.ReadValue(session.BufferedStream);
                    
//                     if (value == null)
//                     {   
//                         logger.LogInformation("Client disconnected");
//                         break;
//                     }

//                     ICommand command = CommandParser.Parse(value);
//                     TaskCompletionSource<byte[]> tcs = new();
//                     PendingCommand pendingCommand = new(command, tcs);

//                     if (pendingCommand.Command is ISessionCommand sessionCommand)
//                     {
//                         await HandleSessionCommand(sessionCommand, session);
//                     }
//                     else if (session.IsTransactionActive)
//                     {
//                         await HandleTransactionCommand(pendingCommand, session);
//                     }
//                     else
//                     {
//                         await HandleCommand(pendingCommand, session);
//                     }

//                 }
//                 catch (IOException)
//                 {
//                     logger.LogInformation("Client disconnected");
//                     break;
//                 }
//                 catch (RespReaderException exception)
//                 {
//                     await HandleBadClientMessage(client, session.RawStream, exception);
//                     break;
//                 }
//                 catch (CommandParserException exception)
//                 {
//                     await HandleBadClientMessage(client, session.RawStream, exception);
//                     break;
//                 }
//                 catch (RespWriterException exception)
//                 {
//                     await HandleServerError(client, session.RawStream, exception);
//                     break;
//                 }
//                 catch (SessionException exception)
//                 {
//                     ArrayBufferWriter<byte> writer = new();
//                     RespWriter.WriteSimpleError(exception.Message, session.Encoding, writer);
//                     await session.RawStream.WriteAsync(writer.WrittenSpan.ToArray());
//                 }
//                 catch (Exception exception)
//                 {
//                     logger.LogCritical("Handling unspecified exception");
//                     await HandleServerError(client, session.RawStream, exception);
//                     break;
//                 }
//             }
//         }
//     }
// }