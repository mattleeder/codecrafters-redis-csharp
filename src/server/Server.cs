using System.Buffers;
using System.Net.Sockets;
using System.Text;
using Microsoft.Extensions.Logging;

namespace RedisClone;

static class ServerFactory
{
    public static Server Create(DIContainer diContainer)
    {
        return diContainer.GetService<ServerDependencies>() switch
        {
            ReplicaServerDependencies replica => new ReplicaServer(replica),
            PrimaryServerDependencies primary => new PrimaryServer(primary),
            _ => throw new ArgumentOutOfRangeException()
        };
    }
}

abstract class Server : IDisposable
{
    protected readonly TcpListener listener;
    protected readonly Encoding encoding;
    protected readonly RespReader respReader;
    protected readonly RespWriter respWriter;
    protected readonly ResponseWriterFactory responseWriterFactory;
    protected readonly ILoggerFactory loggerFactory;
    protected readonly IStreamFactory streamFactory;
    protected readonly ServerConfiguration serverConfiguration;
    protected readonly CommandExecutor commandExecutor;
    protected readonly SessionContextFactory sessionContextFactory;
    protected readonly ILogger<Server> logger;

    protected virtual async Task HandleBadClientMessage(TcpClient client, Stream stream, Exception exception)
    {
        logger.LogWarning(exception, "Bad client message");
        ArrayBufferWriter<byte> writer = new();
        respWriter.WriteSimpleError(exception.Message, writer);
        await stream.WriteAsync(writer.WrittenMemory);
        client.Close();
    }

    protected virtual async Task HandleServerError(TcpClient client, Stream stream, Exception exception)
    {
        logger.LogError(exception, "Server error");
        ArrayBufferWriter<byte> writer = new();
        respWriter.WriteSimpleError("Server error", writer);
        await stream.WriteAsync(writer.WrittenMemory);
        client.Close();
    }

    protected virtual async Task HandleSessionCommand(ISessionCommand sessionCommand, SessionContext session)
    {
        ResponseWriter writer = session.ResponseWriter;
        await sessionCommand.ExecuteOnSession(session);
        await session.UnderlyingStream.WriteAsync(writer.WrittenMemory());

        logger.LogInformation("Server response: {response}", encoding.GetString(writer.WrittenSpan()));
        writer.Clear();
    }

    protected async Task HandleCommand(PendingCommand pendingCommand, SessionContext session)
    {
        await session.CommandExecutor.WriteCommandAsync(pendingCommand);
        byte[] serverMessage = await pendingCommand.Tcs.Task;
        await session.UnderlyingStream.WriteAsync(serverMessage);

        logger.LogInformation("Server response: {response}", encoding.GetString(serverMessage.ToArray()));
    }

    protected async Task HandleTransactionCommand(PendingCommand pendingCommand, SessionContext session)
    {
        ResponseWriter writer = session.ResponseWriter;
        if (pendingCommand.Command is IBlockingCommand)
        {
            // Blocking commands will hang, dont allow them
            writer.WriteSimpleError("ERR Cannot use blocking commands in a transaction");
        } else
        {
            session.AddCommandToTransaction(pendingCommand);
            writer.WriteSimpleString("QUEUED");
        }
        await session.UnderlyingStream.WriteAsync(writer.WrittenMemory());
        writer.Clear();
        logger.LogInformation("Queueing command");
    }

    protected async Task ListenForClients(CancellationToken cancellationToken)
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

    protected async Task RunClientLoop(TcpClient client, SessionContext session, Func<PendingCommand, SessionContext, Task> routeCommand)
    {
        using (client)
        {
            while (true)
            {   
                try
                {
                    if (session.UnderlyingStream is IDebugStream debugStream)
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

                    await routeCommand(pendingCommand, session);

                }
                catch (IOException)
                {
                    logger.LogInformation("Client disconnected");
                    break;
                }
                catch (RespReaderException exception)
                {
                    await HandleBadClientMessage(client, session.UnderlyingStream, exception);
                    break;
                }
                catch (CommandParserException exception)
                {
                    await HandleBadClientMessage(client, session.UnderlyingStream, exception);
                    break;
                }
                catch (RespWriterException exception)
                {
                    await HandleServerError(client, session.UnderlyingStream, exception);
                    break;
                }
                catch (SessionException exception)
                {
                    ArrayBufferWriter<byte> writer = new();
                    respWriter.WriteSimpleError(exception.Message, writer);
                    await session.UnderlyingStream.WriteAsync(writer.WrittenMemory);
                }
                catch (Exception exception)
                {
                    logger.LogCritical("Handling unspecified exception");
                    await HandleServerError(client, session.UnderlyingStream, exception);
                    break;
                }
            }
        }
    }

    protected abstract Task HandleClient(TcpClient client);

    public Server(ServerDependencies dependencies)
    {
        listener = dependencies.Listener;
        encoding = dependencies.Encoding;
        respReader = dependencies.RespReader;
        respWriter = dependencies.RespWriter;
        responseWriterFactory = dependencies.ResponseWriterFactory;
        loggerFactory = dependencies.LoggerFactory;
        streamFactory = dependencies.StreamFactory;
        serverConfiguration = dependencies.ServerConfiguration;
        commandExecutor = dependencies.CommandExecutor;
        sessionContextFactory = dependencies.SessionContextFactory;

        logger = loggerFactory.CreateLogger<Server>();
    }
    public abstract Task Run(CancellationToken cancellationToken = default);

    public virtual void Dispose()
    {
        listener?.Dispose();
        // @TODO: should signal executor and propagator to stop
    }
}