using System.Buffers;
using System.Collections.Concurrent;
using System.Net;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;

namespace RedisClone;

class CommandPropagator
{
    private readonly ResponseWriter writer;
    private readonly Channel<PendingCommand> channel;
    private readonly ChannelWriter<PendingCommand> channelWriter;
    private readonly ChannelReader<PendingCommand> channelReader;
    private readonly ILogger<CommandPropagator> logger;

    // @TODO: What happens when a replica handshakes, then a propagation happens
    // then the replica is added to propagation list
    // Should handshakes go through the CommandExecutor?
    private readonly ConcurrentDictionary<IPEndPoint, Stream> replicaConnections = new();

    private ReadOnlyMemory<byte> SerialiseCommand(PendingCommand command)
    {
        // @TODO: avoid hard coded encoding
        writer.WriteValue(command.RespCommand);
        return writer.Flush();
    }
    private async Task PropagateCommand(PendingCommand command)
    {
        ReadOnlyMemory<byte> serialisedCommand = SerialiseCommand(command);
        logger.LogInformation("Propagating {Command}", command);
        foreach (var (endpoint, stream) in replicaConnections)
        {
            try
            {
                // @TODO: should we await? This will block other connections from getting
                // commands. Maybe we should have 1 propagator per connection
                await stream.WriteAsync(serialisedCommand);
            }
            catch (IOException)
            {
                replicaConnections.TryRemove(endpoint, out _);
                logger.LogInformation("Replica {Endpoint} disconnected, removing", endpoint);
            }
        }
    }

    public CommandPropagator(ResponseWriter responseWriter, Channel<PendingCommand> channel, ILoggerFactory loggerFactory)
    {
        this.writer = responseWriter;
        this.channel = channel;
        this.channelReader = channel.Reader;
        this.channelWriter = channel.Writer;
        this.logger = loggerFactory.CreateLogger<CommandPropagator>();
    }

    public void AddReplica(IPEndPoint ipEndPoint, Stream stream)
    {
        logger.LogInformation("Replica {Endpoint} added", ipEndPoint);
        replicaConnections[ipEndPoint] = stream;
    }

    public void RemoveReplica(IPEndPoint ipEndPoint)
    {
        logger.LogInformation("Replica {Endpoint} removed", ipEndPoint);
        replicaConnections.TryRemove(ipEndPoint, out _);
    }

    public async Task QueueCommandForPropagation(PendingCommand command)
    {
        // Should only be called by command executor
        logger.LogInformation("Queued {Command}", command);
        await channelWriter.WriteAsync(command);
    }

    public async Task Run()
    {
        while (true)
        {
            await channelReader.WaitToReadAsync();
            while (channelReader.TryRead(out PendingCommand? command) && command is not null)
            {
                await PropagateCommand(command);
            }
        }
    }
}