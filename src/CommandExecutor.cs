using System.Buffers;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;

namespace RedisClone;

record PendingCommand(ICommand Command, TaskCompletionSource<byte[]> Tcs, RespValue RespCommand);
record BlockedClient(PendingCommand PendingCommand, Task TimerTask);

class CommandExecutorException : Exception
{
    public CommandExecutorException(string message) : base(message) {}
}

static class CommandExecutor
{
    // Shared dictionary
    private static readonly Dictionary<string, Queue<BlockedClient>> blockedClients = new();
    public static async Task RunLoop(RedisContext context, ChannelReader<PendingCommand> channelReader, ILogger logger)
    {
        while (true)
        {
            using CancellationTokenSource cts = new(TimeSpan.FromMilliseconds(Configuration.ClearTimerResolutionMs));
            
            // Read pending commands from channel
            try
            {
                await channelReader.WaitToReadAsync(cts.Token);
                if (channelReader.Completion.IsCompleted)
                {
                    logger.LogInformation("Draining remaining commands...");
                    while (channelReader.TryRead(out PendingCommand? pendingCommand) && pendingCommand is not null)
                    {
                        HandleCommand(pendingCommand, context);
                    }
                    logger.LogInformation("RunLoop exiting...");
                    break;
                }
            }
            // If a command has not arrived in Configuration.ClearTimerResolutionMs
            // then clear expired timers and loop
            catch (OperationCanceledException)
            {
                ClearExpiredTimers(context);
                continue;
            }

            // Clear timers after every successful channel read
            ClearExpiredTimers(context);

            // Handle all commands in channel
            while (channelReader.TryRead(out PendingCommand? pendingCommand) && pendingCommand is not null)
            {
                HandleCommand(pendingCommand, context);
            }
        }
    }

    private static void HandleCommand(PendingCommand pendingCommand, RedisContext context)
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

        Execute(pendingCommand, context);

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
                WakeBlockedCommands(key, context, keysToWake);
            }
        }
    }

    private static void Execute(PendingCommand pendingCommand, RedisContext context)
    {
        if (pendingCommand.Command is ISessionCommand sessionCommand)
        {
            throw new InvalidOperationException($"{sessionCommand.GetType().Name} is a session command and must not be dispatched to the executor");
        }
        ArrayBufferWriter<byte> writer = new();
        pendingCommand.Command.Execute(context, writer);
        pendingCommand.Tcs.TrySetResult(writer.WrittenSpan.ToArray());

        // @TODO: propagate on success
        if (pendingCommand.Command is IWrites)
        {
            CommandPropagator.QueueCommandForPropagation(pendingCommand);
        }
    }

    private static void QueueBlockedCommand(PendingCommand pendingCommand)
    {
        // This function is only called when pendingCommand.Command is IBlockingCommand
        IBlockingCommand blockingCommand = (pendingCommand.Command as IBlockingCommand)!;

        Task timerTask = Task.Delay(blockingCommand.WaitTimeMs);
        foreach (string key in blockingCommand.BlockingKeys)
        {
            if(!blockedClients.TryGetValue(key, out Queue<BlockedClient>? blockedQueue))
            {
                blockedQueue = new();
                blockedClients[key] = blockedQueue;
            }

            blockedQueue.Enqueue(new BlockedClient(pendingCommand, timerTask));
        }
    }

    private static void ClearExpiredTimers(RedisContext context)
    {
        List<string> keysToRemove = new();
        // @TODO: this could get very heavy if there are lots of blocked clients
        // Find a way for expired timers to make themselves known
        foreach (var (key, queue) in blockedClients)
        {
            // Remove all expired entries regardless of position
            int count = queue.Count;
            for (int i = 0; i < count; i++)
            {
                BlockedClient blockedClient = queue.Dequeue();
                if (blockedClient.TimerTask.IsCompleted)
                {
                    ArrayBufferWriter<byte> writer = new();
                    IBlockingCommand blockingCommand = (blockedClient.PendingCommand.Command as IBlockingCommand)!;
                    blockingCommand.OnExpiry(context, writer);
                    blockedClient.PendingCommand.Tcs.TrySetResult(writer.WrittenSpan.ToArray());
                }
                else
                {
                    queue.Enqueue(blockedClient); // put it back
                }
            }

            // Remove queue if empty
            if (queue.Count == 0)
            {
                keysToRemove.Add(key);
            }
        }

        foreach (var key in keysToRemove)
        {
            blockedClients.Remove(key);
        }
    }

    private static void WakeBlockedCommands(string blockedKey, RedisContext context, Queue<string> keysToWake)
    {
        // Execute all blocked commands possible

        // If no queue return
        if(!blockedClients.TryGetValue(blockedKey, out Queue<BlockedClient>? blockedQueue))
        {
            return;
        }

        // Consume blocked commands
        while (blockedQueue.TryPeek(out BlockedClient? blockedClient))
        {
            // If command still blocked stop consuming
            if (((IBlockingCommand)blockedClient.PendingCommand.Command).IsBlocked(context))
            {
                return;
            }

            // Command is not blocked and timer has not expired
            Execute(blockedClient.PendingCommand, context);
            blockedQueue.Dequeue();

            if (blockedClient.PendingCommand.Command is IWakesBlockedCommands wakingCommand)
            {
                foreach (string key in wakingCommand.WakingKeys)
                {
                    keysToWake.Enqueue(key);
                }
            }
        }

        // Remove queue if empty
        if (blockedQueue.Count == 0)
        {
            blockedClients.Remove(blockedKey);
        }

    }
}