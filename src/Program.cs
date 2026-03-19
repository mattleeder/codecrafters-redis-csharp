using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading.Channels;

using Microsoft.Extensions.Logging;

namespace RedisClone;

public static class Configuration
{
    public const int Port = 6379;
    public const bool Debug = false;
    public const int DebugNetworkStreamBufferSize = 1024;
    public const int RespReaderBufferedStreamSize = 8192;
    public const int MaxCommandArgs = 1024;
    public const int ClearTimerResolutionMs = 50;
}
class Program
{
    static async Task Main()
    {
        // BenchmarkRunner.Run<DatabaseBenchmark>();

        using ILoggerFactory loggerFactory = LoggerFactory.Create(builder => 
            builder.AddConsole()
                .SetMinimumLevel(LogLevel.Debug));

        ILogger<Program> programLogger = loggerFactory.CreateLogger<Program>();
        ILogger<Server> serverLogger = loggerFactory.CreateLogger<Server>();
        ILogger executorLogger = loggerFactory.CreateLogger("executor");

        IStreamFactory streamFactory = Configuration.Debug
            ? new DebugStreamFactory(loggerFactory.CreateLogger<DebugNetworkStream>())
            : new PassthroughStreamFactory();

        TcpListener listener = new(IPAddress.Any, Configuration.Port);
        UTF8Encoding encoding = new(false);
        RespReader respReader = new(encoding);
        RedisDatabase database = new();
        RedisContext context = new(database, encoding);
        Func<Stream, SimpleBufferedStream, ChannelWriter<PendingCommand>, SessionContext> sessionContextFactory = SessionContext.Factory(encoding);
        
        UnboundedChannelOptions channelOptions = new()
        {
            SingleReader = true
        };

        Channel<PendingCommand> channel = Channel.CreateUnbounded<PendingCommand>(channelOptions);

        CancellationTokenSource cts = new();
        Console.CancelKeyPress += (_, e) =>
        {
            programLogger.LogInformation("Ctrl-C received, shutting down...");
            e.Cancel = true;
            cts.Cancel();
            channel.Writer.Complete();
            listener.Stop();
        };

        Task executorTask = Task.Run(() => CommandExecutor.RunLoop(context, channel.Reader, executorLogger));

        // Log crash
        _ = executorTask.ContinueWith((antecedent) => executorLogger.LogCritical("Executor crashed: {Exception}", antecedent.Exception),
            TaskContinuationOptions.OnlyOnFaulted);

        Server server = new(listener, encoding, respReader, channel.Writer, serverLogger, streamFactory, sessionContextFactory);
        try
        {
            await server.Run(cts.Token);
        }
        catch (OperationCanceledException)
        {
            serverLogger.LogInformation("Server shutting down...");
        }

        await executorTask;
    }
}