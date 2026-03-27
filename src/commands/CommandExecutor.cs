using System.Threading.Channels;
using Microsoft.Extensions.Logging;

namespace RedisClone;

// @TODO: Consider using some kind of pool for the TCS result
// this will help avoid unneccesary copies
class PendingCommand
{
    public ICommand Command { get; }
    public TaskCompletionSource<byte[]> Tcs { get; }
    public RespValue RespCommand { get; }
    public PendingCommand(
        ICommand command, 
        TaskCompletionSource<byte[]> tcs, 
        RespValue respCommand)
    {
        Command = command;
        Tcs = tcs;
        RespCommand = respCommand;
    }
}

class BlockedClient 
{
    private static long _nextId = 0;
    // @TODO: Does this need to be thread safe?
    public long Id { get; } = Interlocked.Increment(ref _nextId);
    public PendingCommand PendingCommand { get; }
    public Task TimerTask { get; }
    public DateTimeOffset ExpiryTimeUtc { get; }    
    public BlockedClient (
        PendingCommand pendingCommand, 
        Task timerTask, 
        DateTimeOffset expiryTimeUtc
        )
    {
        PendingCommand = pendingCommand;
        TimerTask = timerTask;
        ExpiryTimeUtc = expiryTimeUtc;
    }
}

class CommandExecutorException : Exception
{
    public CommandExecutorException(string message) : base(message) {}
}

class CommandExecutor
{
    // Shared dictionary - Only accessed from the executor loop -- not thread safe
    private readonly Dictionary<string, DualQueue<BlockedClient>> blockedClients = new();
    private readonly ResponseWriter writer;
    private readonly DatabaseContext context;
    private readonly ChannelWriter<PendingCommand> channelWriter;
    private readonly ChannelReader<PendingCommand> channelReader;
    private readonly CommandPropagator commandPropagator;
    private readonly ILogger<CommandExecutor> logger;
    private async Task HandleCommand(PendingCommand pendingCommand)
    {
        // Tasks might block on multiple keys and so will be added to multiple queues
        // check if the task has already been handled first
        if (pendingCommand.Tcs.Task.IsCompleted) {
            return;
        }

        if (pendingCommand.Command is IBlockingCommand blockingCommand && blockingCommand.IsBlocked(context))
        {
            QueueBlockedCommand(pendingCommand);
            return;
        }

        await Execute(pendingCommand);

        // Wake all possible commands
        // Woken commands will wake other commands if they can
        if (pendingCommand.Command is IWakesBlockedCommands wakingCommand)
        {
            Queue<string> keysToWake = new();
            foreach (string key in wakingCommand.WakingKeys)
            {
                keysToWake.Enqueue(key);
            }

            while (keysToWake.TryDequeue(out string? key))
            {
                await WakeBlockedCommands(key, keysToWake);
            }
        }
    }

    private async Task Execute(PendingCommand pendingCommand)
    {
        if (pendingCommand.Command is not IExecutableCommand executableCommand)
        {
            throw new InvalidOperationException($"{pendingCommand.Command.GetType().Name} is a session command and must not be dispatched to the executor");
        }
        try
        {
            executableCommand.Execute(context, writer);
            pendingCommand.Tcs.TrySetResult(writer.Flush());
        }
        finally
        {
            writer.Clear();
        }

        // @TODO: should we await?
        // this could slow the executor down unneccessarily
        if (pendingCommand.Command is IWrites)
        {
            await commandPropagator.QueueCommandForPropagation(pendingCommand);
        }
    }

    private void QueueBlockedCommand(PendingCommand pendingCommand)
    {
        // This function is only called when pendingCommand.Command is IBlockingCommand
        IBlockingCommand blockingCommand = (pendingCommand.Command as IBlockingCommand)!;

        TimeSpan delay =  TimeSpan.FromMilliseconds(blockingCommand.WaitTimeMs);
        DateTimeOffset expiry = DateTimeOffset.UtcNow + delay;

        Task timerTask = Task.Delay(delay);
        foreach (string key in blockingCommand.BlockingKeys)
        {
            if(!blockedClients.TryGetValue(key, out DualQueue<BlockedClient>? blockedQueue))
            {
                blockedQueue = new(new ByExpiryTime());
                blockedClients[key] = blockedQueue;
            }

            blockedQueue.Add(new BlockedClient(pendingCommand, timerTask, expiry));
        }
    }

    private void ClearExpiredTimers()
    {
        List<string> keysToRemove = new();
        foreach (var (key, queue) in blockedClients)
        {
            while (true)
            {
                // Queue is empty, schedule removal of key from blockedClients
                if (!queue.TryPeekNextByExpiry(out BlockedClient? blockedClient))
                {
                    keysToRemove.Add(key);
                    break;
                }

                // Blocked client has not expired yet, as queue is monotonic
                // there are no further removals needed from this queue
                if (!blockedClient.TimerTask.IsCompleted)
                {
                    break;
                }

                // BlockedClient has expired, call OnExpiry and try set result
                // A BlockedClient can sit in multiple queues and will be lazily
                // cleared after expiry or completion so check to see
                // if the task has already completed first
                if (!blockedClient.PendingCommand.Tcs.Task.IsCompleted)
                {
                    IBlockingCommand blockingCommand = (blockedClient.PendingCommand.Command as IBlockingCommand)!;
                    blockingCommand.OnExpiry(context, writer);
                    blockedClient.PendingCommand.Tcs.TrySetResult(writer.Flush());
                }

                // Remove blockedClient from queue and continue
                queue.TryPopNextByExpiry(out _);
            }
        }

        foreach (var key in keysToRemove)
        {
            blockedClients.Remove(key);
        }
    }

    private async Task WakeBlockedCommands(string blockedKey, Queue<string> keysToWake)
    {
        // Execute all blocked commands possible

        // If no queue return
        if(!blockedClients.TryGetValue(blockedKey, out DualQueue<BlockedClient>? blockedQueue))
        {
            return;
        }

        // Consume blocked commands
        while (blockedQueue.TryPeekNextByInsertion(out BlockedClient? blockedClient))
        {
            // If command still blocked stop consuming
            if (((IBlockingCommand)blockedClient.PendingCommand.Command).IsBlocked(context))
            {
                return;
            }

            // Command is not blocked and timer has not expired
            // Execute command and remove client from queue
            // Note that the client will remain in other queues
            // and will be lazily cleaned up
            await Execute(blockedClient.PendingCommand);
            blockedQueue.TryPopNextByInsertion(out _);

            if (blockedClient.PendingCommand.Command is IWakesBlockedCommands wakingCommand)
            {
                foreach (string key in wakingCommand.WakingKeys)
                {
                    keysToWake.Enqueue(key);
                }
            }
        }

        // Queue is empty if we get here
        blockedClients.Remove(blockedKey);
    }

    public CommandExecutor(
        ResponseWriter responseWriter,
        DatabaseContext context, 
        Channel<PendingCommand> channel, 
        CommandPropagator commandPropagator, 
        ILoggerFactory loggerFactory)
    {
        this.writer = responseWriter;
        this.context = context;
        this.channelReader = channel.Reader;
        this.channelWriter = channel.Writer;
        this.commandPropagator = commandPropagator;
        this.logger = loggerFactory.CreateLogger<CommandExecutor>();
    }

    public async Task WriteCommandAsync(PendingCommand pendingCommand)
    {
        await channelWriter.WriteAsync(pendingCommand);
    }

    public ChannelWriter<PendingCommand> GetChannelWriter()
    {
        return channelWriter;
    }

    public async Task Run()
    {
        while (true)
        {
            using CancellationTokenSource cts = new(TimeSpan.FromMilliseconds(CompileTimeConfiguration.ClearTimerResolutionMs));

            try
            {
                // Wait for commands to arrive in the channel
                await channelReader.WaitToReadAsync(cts.Token);
            }
            // If a command has not arrived in Configuration.ClearTimerResolutionMs
            // then clear expired timers and loop
            catch (OperationCanceledException)
            {
                ClearExpiredTimers();
                continue;
            }

            // Clear timers after every successful channel read
            ClearExpiredTimers();

            // If a canellation has been requested, log that we are draining commands
            if (channelReader.Completion.IsCompleted)
            {
                logger.LogInformation("Draining remaining commands...");
            }

            // Handle all commands in channel
            // On a cancellation request, this will drain all remaining commands from the channel
            while (channelReader.TryRead(out PendingCommand? pendingCommand) && pendingCommand is not null)
            {
                await HandleCommand(pendingCommand);
            }

            if (channelReader.Completion.IsCompleted)
            {
                logger.LogInformation("RunLoop exiting...");
                break;
            }
        }
    }
}