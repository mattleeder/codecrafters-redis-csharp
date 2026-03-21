using System.Buffers;
using System.Collections.Concurrent;
using System.Net;
using System.Text;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;

namespace RedisClone;

static class CommandPropagator
{
    private static ILogger logger = null!;
    private static readonly UnboundedChannelOptions channelOptions = new()
    {
        SingleReader = true,
        SingleWriter = true,
    };
    private static readonly Channel<PendingCommand> channel = Channel.CreateUnbounded<PendingCommand>(channelOptions);
    private static readonly ChannelWriter<PendingCommand> channelWriter = channel.Writer;
    private static readonly ChannelReader<PendingCommand> channelReader = channel.Reader;

    // @TODO: What happens when a replica handshakes, then a propagation happens
    // then the replica is added to propagation list
    // Should handshakes go through the CommandExecutor?
    private static readonly ConcurrentDictionary<IPEndPoint, Stream> replicaConnections = new();

    private static byte[] SerialiseCommand(PendingCommand command)
    {
        // @TODO: avoid hard coded encoding
        ArrayBufferWriter<byte> writer = new();
        RespWriter.WriteValue(command.RespCommand, Encoding.UTF8, writer);
        return writer.WrittenSpan.ToArray();
    }
    private static async Task PropagateCommand(PendingCommand command)
    {
        byte[] serialisedCommand = SerialiseCommand(command);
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

    public static void Initialise(ILogger logger)
    {
        CommandPropagator.logger = logger;
    }

    public static void AddReplica(IPEndPoint iPEndPoint, Stream stream)
    {
        logger.LogInformation("Replica {Endpoint} added", iPEndPoint);
        replicaConnections[iPEndPoint] = stream;
    }

    public static void RemoveReplica(IPEndPoint iPEndPoint)
    {
        logger.LogInformation("Replica {Endpoint} removed", iPEndPoint);
        replicaConnections.TryRemove(iPEndPoint, out _);
    }

    public static void QueueCommandForPropagation(PendingCommand command)
    {
        logger.LogInformation("Queued {Command}", command);
        channelWriter.TryWrite(command);
    }

    public static async Task Run()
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