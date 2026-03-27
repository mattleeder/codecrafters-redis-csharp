using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading.Channels;
using System.CommandLine;
using System.CommandLine.Parsing;

using Microsoft.Extensions.Logging;

namespace RedisClone;

static class CompileTimeConfiguration
{
    public const int Port = 6379;
    public const bool Debug = false;
    public const int DebugNetworkStreamBufferSize = 1024;
    public const int ReplicationHandshakeBufferSize = 1024;
    public const int BufferedStreamSize = 8192;
    public const int MaxCommandArgs = 1024;
    // @TODO: must use this in SimpleBuffered stream and RespReader to avoid reading lots of data
    public const int MaxReadBytes = 1024 * 1024 * 512; // 512 MB 
    public const int MaxArrayElements = 1024 * 1024;
    public const int MaxSimpleReadBytes = 1024 * 8; // 8 KB
    // We parse integers as long, long max value is 9223372036854775807, which is 19 digits + 1 for the sign
    public const int MaxIntegerBytes = 20;
    public const int ClearTimerResolutionMs = 50;
}

class RuntimeConfiguration
{
    public ServerConfiguration ServerConfiguration;

    public RuntimeConfiguration(ServerConfiguration serverConfiguration)
    {
        ServerConfiguration = serverConfiguration;
    }
}

sealed class CommandDefinition
{
    public RootCommand RootCommand { get; }
    public Option<int?> Port { get; }
    public Option<string> ReplicaOf { get; }

    public CommandDefinition(
        RootCommand rootCommand,
        Option<int?> port,
        Option<string> replicaOf)
    {
        RootCommand = rootCommand;
        Port = port;
        ReplicaOf = replicaOf;
    }
}

record CommandChannels(Channel<PendingCommand> Executor, Channel<PendingCommand> Propagator);

class Program
{
    private static CommandDefinition BuildCommandDefinition()
    {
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
        
        return new(rootCommand, port, replicaOf);
    }
    private static RuntimeConfiguration? ParseArguments(string[] args)
    {
        ServerConfiguration serverConfiguration = new();
        CommandDefinition commandDefinition = BuildCommandDefinition();
        ParseResult parseResult = commandDefinition.RootCommand.Parse(args);

        foreach (ParseError parseError in parseResult.Errors)
        {
            Console.Error.WriteLine(parseError.Message);
            return null;
        }

        if (parseResult.GetValue(commandDefinition.Port) is int parsedPort)
        {
            serverConfiguration.Port = parsedPort;
        }

        if (parseResult.GetValue(commandDefinition.ReplicaOf) is string parsedReplicaOf)
        {
            string[] splitReplicaOf = parsedReplicaOf.Split(' ');
            string host = splitReplicaOf[0];
            if (!int.TryParse(splitReplicaOf[1], out parsedPort))
            {
                Console.Error.WriteLine("Invalid port for --replicaof");
                return null;
            }

            IPAddress[] addresses = Dns.GetHostAddresses(host);
            if (addresses.Length == 0)
            {
                Console.Error.WriteLine($"Could not resolve host: {host}");
                return null;
            }

            IPEndPoint endPoint = new(addresses[0], parsedPort);
            serverConfiguration.Role = ServerRole.Replica;
            serverConfiguration.PrimaryEndPoint = endPoint;
            serverConfiguration.ReplicationId = null;
        }

        return new(serverConfiguration);
    }

    private static CommandChannels CreateChannels()
    {
        // Propagator channel
        // Only read by itself
        // Only written to by Command Executor
        // To uphold this invariant commandPropagator.QueueCommandForPropagation(pendingCommand);
        // should only ever be called by the command executor
        UnboundedChannelOptions propagatorChannelOptions = new()
        {
            SingleReader = true,
            SingleWriter = true
        };
        Channel<PendingCommand> propagatorChannel = Channel.CreateUnbounded<PendingCommand>(propagatorChannelOptions);

        // Executor channel
        UnboundedChannelOptions executorChannelOptions = new()
        {
            SingleReader = true
        };
        Channel<PendingCommand> executorChannel = Channel.CreateUnbounded<PendingCommand>(executorChannelOptions);

        return new(executorChannel, propagatorChannel);
    }

    private static void RegisterShutdownHandler(
        CancellationTokenSource cts,
        ServerDependencies serverDependencies,
        ILogger<Program> logger
        )
    {
        // Handle Cancel Key
        Console.CancelKeyPress += (_, e) =>
        {
            logger.LogInformation("Ctrl-C received, shutting down...");
            e.Cancel = true;
            cts.Cancel();
            serverDependencies.CommandExecutor.GetChannelWriter().Complete();
            serverDependencies.Listener.Stop();
            if (serverDependencies is ReplicaServerDependencies replica)
                replica.Client.Close();
        };
    }

    private static async Task RunServer(Server server, CancellationTokenSource cts, ILogger<Program> logger)
    {
        try
        {
            await server.Run(cts.Token);
        }
        catch (OperationCanceledException)
        {
            logger.LogInformation("Server shutting down...");
        }
    }

    private static DIContainer CreateDIContainer(RuntimeConfiguration configuration)
    {
        DIContainerBuilder containerBuilder = new(new(), new());

        // Core singletons (lazy factories)
        containerBuilder.AddFactory<ILoggerFactory>(_ => 
            LoggerFactory.Create(builder => builder.AddConsole().SetMinimumLevel(LogLevel.Debug))
        );

        containerBuilder.AddFactory<Encoding>(_ => new UTF8Encoding(encoderShouldEmitUTF8Identifier: false));
        
        containerBuilder.AddFactory<RedisDatabase>(_ => new RedisDatabase());
        
        // Resp reader is fine to be a singleton as the only state is encoding
        containerBuilder.AddFactory<RespReader>(c => 
            new RespReader(c.GetService<Encoding>())
        );

        containerBuilder.AddFactory<RespWriter>(c =>
        {
            var encoding = c.GetService<Encoding>();
            return new(encoding);
        });

        containerBuilder.AddFactory<ResponseWriterFactory>(c =>
        {
            var respWriter = c.GetService<RespWriter>();
            return () =>
            {
                return new(respWriter);
            };
        });


        containerBuilder.AddFactory<DatabaseContext>(c => 
            new DatabaseContext(
                c.GetService<RedisDatabase>(),
                c.GetService<Encoding>()
            )
        );

        containerBuilder.AddFactory<SessionContextFactory>(c =>
        {
            var responseWriterFactory = c.GetService<ResponseWriterFactory>();
            return SessionContextBuilder.GetSessionContextFactory(responseWriterFactory);
        });

        // TCP Listener depends on configuration
        containerBuilder.AddFactory<TcpListener>(_ => 
            new TcpListener(IPAddress.Any, configuration.ServerConfiguration.Port)
        );

        // Channels for executor and propagator
        containerBuilder.AddFactory<CommandChannels>(_ =>
            CreateChannels()
        );

        containerBuilder.AddFactory<CommandPropagator>(c =>
        {
            var (Executor, Propagator) = c.GetService<CommandChannels>();
            var responseWriterFactory = c.GetService<ResponseWriterFactory>();
            var responseWriter = responseWriterFactory();
            return new CommandPropagator(responseWriter, Propagator, c.GetService<ILoggerFactory>());
        });

        containerBuilder.AddFactory<CommandExecutor>(c =>
        {
            var (Executor, Propagator) = c.GetService<CommandChannels>();
            var responseWriterFactory = c.GetService<ResponseWriterFactory>();
            var responseWriter = responseWriterFactory();
            return new CommandExecutor(
                responseWriter,
                c.GetService<DatabaseContext>(),
                Executor,
                c.GetService<CommandPropagator>(),
                c.GetService<ILoggerFactory>()
            );
        });

        // ServerDependencies depends on many services, built lazily       
        containerBuilder.AddFactory<ServerDependencies>(c => {
            var config = configuration;
            var loggerFactory = c.GetService<ILoggerFactory>();
            var responseWriterFactory = c.GetService<ResponseWriterFactory>();
            // IStreamFactory is the one runtime decision
            IStreamFactory streamFactory = CompileTimeConfiguration.Debug
                ? new DebugStreamFactory(loggerFactory.CreateLogger<DebugNetworkStream>())
                : new PassthroughStreamFactory();

            if (config.ServerConfiguration.Role == ServerRole.Primary)
                return new PrimaryServerDependencies(
                    c.GetService<TcpListener>(),
                    c.GetService<Encoding>(),
                    c.GetService<RespReader>(),
                    c.GetService<RespWriter>(),
                    responseWriterFactory,
                    c.GetService<ILoggerFactory>(),
                    streamFactory,
                    config.ServerConfiguration,
                    c.GetService<CommandExecutor>(),
                    c.GetService<CommandPropagator>(),
                    c.GetService<SessionContextFactory>()
                );
            else
                return new ReplicaServerDependencies(
                    new TcpClient(),
                    c.GetService<TcpListener>(),
                    c.GetService<Encoding>(),
                    c.GetService<RespReader>(),
                    c.GetService<RespWriter>(),
                    responseWriterFactory,
                    c.GetService<ILoggerFactory>(),
                    streamFactory,
                    config.ServerConfiguration,
                    c.GetService<CommandExecutor>(),
                    c.GetService<SessionContextFactory>()
                );
        });


        containerBuilder.AddFactory<Server>(c => ServerFactory.Create(c));

        containerBuilder.SetRun(async container =>
        {
            var server = container.GetService<Server>();
            var logger = container.GetService<ILoggerFactory>().CreateLogger<Program>();
            var serverDependencies = container.GetService<ServerDependencies>();

            // @TODO: must clean up cts usage and effect
            // CTRL-C must cause executor to close the queue
            // drain the remaining commands, propagate them
            // and only once they are all propagated can the server shut down
            CancellationTokenSource cts = new();
            RegisterShutdownHandler(cts, serverDependencies, logger);
            await RunServer(server, cts, logger);
        });

        return containerBuilder.Build();
    }
    public static async Task<int> Main(string[] args)
    {
        // BenchmarkRunner.Run<DatabaseBenchmark>();
        RuntimeConfiguration? configuration = ParseArguments(args);
        if (configuration == null)
        {
            return 1;
        }
        DIContainer diContainer = CreateDIContainer(configuration);
        await diContainer.Run();
        return 0;
    }
}