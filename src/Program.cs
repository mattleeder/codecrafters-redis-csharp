using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading.Channels;
using System.CommandLine;
using System.CommandLine.Parsing;

using Microsoft.Extensions.Logging;

namespace RedisClone;

public class Configuration
{
    public const int Port = 6379;
    public const bool Debug = false;
    public const int DebugNetworkStreamBufferSize = 1024;
    public const int ReplicationHandshakeBufferSize = 1024;
    public const int RespReaderBufferedStreamSize = 8192;
    public const int MaxCommandArgs = 1024;
    public const int ClearTimerResolutionMs = 50;
    public ServerConfiguration ServerConfiguration;

    public Configuration(ServerConfiguration serverConfiguration)
    {
        ServerConfiguration = serverConfiguration;
    }
}
public enum ServerRole
{
    Primary,
    Replica
}
public class ServerConfiguration
{
    public int Port { get; set; } = Configuration.Port;
    public ServerRole Role { get; set; } = ServerRole.Primary;
    public IPEndPoint? PrimaryEndPoint { get; set; }
    public string? ReplicationId { get; set; }
    public long ReplicationOffset = 0;
    public Encoding Encoding { get; } = Encoding.UTF8;

    public string RoleString() {
        return Role switch
            {
                ServerRole.Primary => "master", // codecrafters expects master/slave @TODO: change when possible
                ServerRole.Replica => "slave",
                _ => throw new ArgumentOutOfRangeException()
            };
    }
}
class Program
{
    public static string GenerateRandomString(int length)
    {
        const string chars = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
        var random = new Random();
        var result = new char[length];

        for (int i = 0; i < length; i++)
        {
            result[i] = chars[random.Next(chars.Length)];
        }

        return new string(result);
    }
    static async Task<int> Main(string[] args)
    {
        // BenchmarkRunner.Run<DatabaseBenchmark>();
        ServerConfiguration serverConfiguration = new();
        Configuration configuration = new(serverConfiguration);

        Option<int?> port = new("--port")
        {
            Description = "The port to use for the endpoint. Defaults to 6379",
            Arity = ArgumentArity.ExactlyOne
        };

        Option<string> replicaOf = new("--replicaof")
        {
            Description = "The host and port of the primary server to replicate.",
            HelpName = "<PRIMARY_HOST> <PRIMARY_PORT>",
            Arity = ArgumentArity.ExactlyOne
        };

        RootCommand rootCommand = new("Redis clone");
        rootCommand.Options.Add(port);
        rootCommand.Options.Add(replicaOf);

        ParseResult parseResult = rootCommand.Parse(args);

        foreach (ParseError parseError in parseResult.Errors)
        {
            Console.Error.WriteLine(parseError.Message);
            return 1;
        }

        if (parseResult.GetValue(port) is int parsedPort)
        {
            serverConfiguration.Port = parsedPort;
        }

        if (parseResult.GetValue(replicaOf) is string parsedReplicaOf)
        {
            string[] splitReplicaOf = parsedReplicaOf.Split(' ');
            string host = splitReplicaOf[0];
            if (!int.TryParse(splitReplicaOf[1], out parsedPort))
            {
                Console.Error.WriteLine("Invalid port for --replicaof");
                return 1;
            }

            IPAddress[] addresses = Dns.GetHostAddresses(host);
            if (addresses.Length == 0)
            {
                Console.Error.WriteLine($"Could not resolve host: {host}");
                return 1;
            }

            IPEndPoint endPoint = new(addresses[0], parsedPort);
            serverConfiguration.Role = ServerRole.Replica;
            serverConfiguration.PrimaryEndPoint = endPoint;
        } else
        {
            serverConfiguration.ReplicationId = GenerateRandomString(40);
        }

        using ILoggerFactory loggerFactory = LoggerFactory.Create(builder => 
            builder.AddConsole()
                .SetMinimumLevel(LogLevel.Debug));

        ILogger<Program> programLogger = loggerFactory.CreateLogger<Program>();
        ILogger<Server> serverLogger = loggerFactory.CreateLogger<Server>();
        ILogger executorLogger = loggerFactory.CreateLogger("executor");
        ILogger propagatorLogger = loggerFactory.CreateLogger("propagator");

        CommandPropagator.Initialise(propagatorLogger);

        IStreamFactory streamFactory = Configuration.Debug
            ? new DebugStreamFactory(loggerFactory.CreateLogger<DebugNetworkStream>())
            : new PassthroughStreamFactory();


        UTF8Encoding encoding = new(false);
        RespReader respReader = new(encoding);
        RedisDatabase database = new();
        RedisContext context = new(database, encoding);
        SessionContextFactory sessionContextFactory = SessionContext.Factory(encoding);
        
        UnboundedChannelOptions channelOptions = new()
        {
            SingleReader = true
        };

        Channel<PendingCommand> channel = Channel.CreateUnbounded<PendingCommand>(channelOptions);

        CancellationTokenSource cts = new();
        TcpListener listener = new(IPAddress.Any, configuration.ServerConfiguration.Port);

        TcpClient? replicaClient = null;
        if (serverConfiguration.Role == ServerRole.Replica)
        {
            replicaClient = new();
        }

        Console.CancelKeyPress += (_, e) =>
        {
            programLogger.LogInformation("Ctrl-C received, shutting down...");
            e.Cancel = true;
            cts.Cancel();
            channel.Writer.Complete();
            listener.Stop();
            replicaClient?.Close();
        };

        Task executorTask = Task.Run(() => CommandExecutor.RunLoop(context, channel.Reader, executorLogger));

        // Log crash
        _ = executorTask.ContinueWith((antecedent) => executorLogger.LogCritical("Executor crashed: {Exception}", antecedent.Exception),
            TaskContinuationOptions.OnlyOnFaulted);

        ServerDependencies sharedDependencies = new(
            listener,
            encoding,
            respReader,
            channel.Writer,
            serverLogger,
            streamFactory,
            configuration.ServerConfiguration,
            sessionContextFactory
        );

        ServerDependencies serverDependencies;
        switch (configuration.ServerConfiguration.Role)
        {
            case ServerRole.Primary:
                serverDependencies = sharedDependencies;
                break;
            case ServerRole.Replica:
                if (replicaClient == null)
                {
                    throw new NullReferenceException("replicaClient should not be null");
                }
                serverDependencies = ReplicaServerDependencies.FromServerDependencies(replicaClient, sharedDependencies);
                break;
            default:
                throw new ArgumentOutOfRangeException();
        }

        Server server = ServerFactory.Create(serverDependencies);

        try
        {
            await server.Run(cts.Token);
        }
        catch (OperationCanceledException)
        {
            serverLogger.LogInformation("Server shutting down...");
        }

        await executorTask;
        return 0;
    }
}