using System.Buffers;
using System.Net.Sockets;
using System.Text;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;

namespace RedisClone;

class Server
{
    private readonly TcpListener server;
    private readonly UTF8Encoding encoding;
    private readonly RespReader respReader;
    private readonly ChannelWriter<PendingCommand> commandChannel;
    private readonly ILogger<Server> logger;
    private readonly IStreamFactory streamFactory;
    private readonly Func<Stream, SimpleBufferedStream, ChannelWriter<PendingCommand>, SessionContext> sessionContextFactory;

    public Server(
        TcpListener listener, 
        UTF8Encoding encoding, 
        RespReader respReader, 
        ChannelWriter<PendingCommand> commandChannel,
        ILogger<Server> logger,
        IStreamFactory streamFactory,
        Func<Stream, SimpleBufferedStream, ChannelWriter<PendingCommand>, SessionContext> sessionContextFactory
        )
    {
        this.server = listener;
        this.encoding = encoding;
        this.respReader = respReader;
        this.commandChannel = commandChannel;
        this.logger = logger;
        this.streamFactory = streamFactory;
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

    public async Task Run(CancellationToken cancellationToken = default)
    {
        server.Start();
        logger.LogInformation("Server started on port {Endpoint}...", server.LocalEndpoint);

        while (true)
        {
            try
            {
                TcpClient client = await server.AcceptTcpClientAsync(cancellationToken);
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
            SessionContext session = sessionContextFactory(rawStream, stream, commandChannel);

            while (true)
            {   
                try
                {
                    if (Configuration.Debug )
                    {
#pragma warning disable CS0162 // Unreachable code detected
                        ((DebugNetworkStream)session.RawStream).PrintNewCapturedBytes();
#pragma warning restore CS0162 // Unreachable code detected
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
                        logger.LogInformation("Found session command");
                        await sessionCommand.EditSession(session);

                        await session.CommandChannel.WriteAsync(pendingCommand);

                        byte[] serverMessage = await pendingCommand.Tcs.Task;
                        await session.RawStream.WriteAsync(serverMessage);

                        logger.LogInformation("Server response: {response}", encoding.GetString(serverMessage));
                    }
                    else if (session.IsTransactionActive)
                    {
                        logger.LogInformation("Queueing Command");
                        session.AddCommandToTransaction(pendingCommand);

                        ArrayBufferWriter<byte> writer = new();
                        RespWriter.WriteSimpleString("QUEUED", session.Encoding, writer);
                        await session.RawStream.WriteAsync(writer.WrittenSpan.ToArray());
                    }
                    else
                    {
                        logger.LogInformation("Executing Command");
                        await session.CommandChannel.WriteAsync(pendingCommand);

                        byte[] serverMessage = await pendingCommand.Tcs.Task;
                        await session.RawStream.WriteAsync(serverMessage);

                        logger.LogInformation("Server response: {response}", encoding.GetString(serverMessage));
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
                // catch (SessionException exception)
                // {
                //     // @TODO: do not hard code Encoding.UTF8
                //     ArrayBufferWriter<byte> writer = new();
                //     RespWriter.WriteSimpleError(exception.Message, Encoding.UTF8, writer);
                //     await session.RawStream.WriteAsync(writer.WrittenSpan.ToArray());
                // }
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