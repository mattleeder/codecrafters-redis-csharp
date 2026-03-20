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
    public ServerConfiguration serverConfiguration;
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
        Configuration configuration = new();
        ServerConfiguration serverConfiguration = new();

        configuration.serverConfiguration = serverConfiguration;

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

            Console.WriteLine("Setting role to replica");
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

        IStreamFactory streamFactory = Configuration.Debug
            ? new DebugStreamFactory(loggerFactory.CreateLogger<DebugNetworkStream>())
            : new PassthroughStreamFactory();

        switch (serverConfiguration.Role)
        {
            
        }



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

        TcpClient? replicaClient = null;
        TcpListener? primaryListener = null;
        CancellationTokenSource cts = new();
        if (serverConfiguration.Role == ServerRole.Replica)
        {
            if (serverConfiguration.PrimaryEndPoint == null)
            {
                throw new NullReferenceException("Primary End Point should not be null");
            }
            replicaClient = new(serverConfiguration.PrimaryEndPoint!);
            Console.CancelKeyPress += (_, e) =>
            {
                programLogger.LogInformation("Ctrl-C received, shutting down...");
                e.Cancel = true;
                cts.Cancel();
                channel.Writer.Complete();
                replicaClient.Close();
            };
        }
        else
        {
            primaryListener = new(IPAddress.Any, configuration.serverConfiguration.Port);
            Console.CancelKeyPress += (_, e) =>
            {
                programLogger.LogInformation("Ctrl-C received, shutting down...");
                e.Cancel = true;
                cts.Cancel();
                channel.Writer.Complete();
                primaryListener.Stop();
            };
        }



        Task executorTask = Task.Run(() => CommandExecutor.RunLoop(context, channel.Reader, executorLogger));

        // Log crash
        _ = executorTask.ContinueWith((antecedent) => executorLogger.LogCritical("Executor crashed: {Exception}", antecedent.Exception),
            TaskContinuationOptions.OnlyOnFaulted);

        ServerDependencies sharedDependencies = new(
            encoding,
            respReader,
            channel.Writer,
            serverLogger,
            streamFactory,
            configuration.serverConfiguration,
            sessionContextFactory
        );

        ServerDependencies serverDependencies;
        switch (configuration.serverConfiguration.Role)
        {
            case ServerRole.Primary:
                if (primaryListener == null)
                {
                    throw new NullReferenceException("primaryListener should not be null");
                }
                serverDependencies = PrimaryServerDependencies.FromServerDependencies(primaryListener, sharedDependencies);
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