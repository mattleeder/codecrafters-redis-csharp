using System.Threading.Channels;
using Microsoft.Extensions.Logging;

namespace RedisClone;

class CommandPropagator
{
    private readonly PropgationInfo propgationInfo;
    private readonly CommandExecutor commandExecutor;
    private readonly Channel<ReadOnlyMemory<byte>> channel;
    private readonly ChannelWriter<ReadOnlyMemory<byte>> channelWriter;
    private readonly ChannelReader<ReadOnlyMemory<byte>> channelReader;
    private readonly ILogger<CommandPropagator> logger;

    // @TODO: What happens when a replica handshakes, then a propagation happens
    // then the replica is added to propagation list
    // Should handshakes go through the CommandExecutor?
    private async Task PropagateCommand(ReadOnlyMemory<byte> serialisedCommand)
    {
        try
        {
            logger.LogInformation("Sending to {Endpoint}", propgationInfo.IPEndPoint);
            await propgationInfo.Stream.WriteAsync(serialisedCommand);
        }
        catch (IOException)
        {
            _ = commandExecutor.ToggleReplica(propgationInfo);
            logger.LogInformation("Replica {Endpoint} disconnected, removing", propgationInfo.IPEndPoint);
        }
    }

    public CommandPropagator(
        PropgationInfo propgationInfo,
        CommandExecutor commandExecutor,
        Channel<ReadOnlyMemory<byte>> channel, 
        ILoggerFactory loggerFactory)
    {
        this.propgationInfo = propgationInfo;
        this.commandExecutor = commandExecutor;
        this.channel = channel;
        this.channelReader = channel.Reader;
        this.channelWriter = channel.Writer;
        this.logger = loggerFactory.CreateLogger<CommandPropagator>();
    }
    
    public async Task QueueCommandForPropagation(ReadOnlyMemory<byte> serialisedCommand)
    {
        // Should only be called by command executor
        logger.LogInformation("Queued {Serialised Command}", serialisedCommand);
        await channelWriter.WriteAsync(serialisedCommand);
    }

    public void CompleteWriting()
    {
        channelWriter.Complete();
    }

    public async Task Run()
    {
        while (true)
        {
            // Wait for commands to arrive in the channel
            await channelReader.WaitToReadAsync();

            // If the executor has closed the channel log that we are draining commands
            if (channelReader.Completion.IsCompleted)
            {
                logger.LogInformation("Command propagator draining remaining commands...");
            }

            while (channelReader.TryRead(out ReadOnlyMemory<byte> command))
            {
                await PropagateCommand(command);
            }

            if (channelReader.Completion.IsCompleted)
            {
                logger.LogInformation("Command propagator exiting...");
                break;
            }
        }
    }
}