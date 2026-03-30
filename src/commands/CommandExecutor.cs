using System.Net;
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

class PendingWait
{
    public int NumReplicas { get; }
    public long TargetOffset { get; }
    public PendingCommand PendingCommand { get; }
    public Task TimerTask { get; }
    public PendingWait(
        int numReplicas,
        long targetOffset ,
        PendingCommand pendingCommand, 
        Task timerTask)
    {
        NumReplicas = numReplicas;
        TargetOffset = targetOffset;
        PendingCommand = pendingCommand;
        TimerTask = timerTask;
    }
}

class BiggestLongFirst : IComparer<long>
{
    public int Compare(long x, long y)
    {
        return -1 * x.CompareTo(y);
    }
}

class CommandExecutorException : Exception
{
    public CommandExecutorException(string message) : base(message) {}
}

delegate CommandPropagator CommandPropagatorFactory(
    PropgationInfo propgationInfo,
    CommandExecutor commandExecutor
);

record PropgationInfo (IPEndPoint IPEndPoint, Stream Stream);

class CommandExecutor
{
    // Shared dictionary - Only accessed from the executor loop -- not thread safe
    public long ReplicationOffset { get; private set; }
    public string ReplicationID { get; private set; }
    public Dictionary<IPEndPoint, long> ReplicaOffsets { get; } = new();
    // @TODO: feels like there should be a better data structure for waitingClients
    private readonly List<PendingWait> waitingClients = new();
    private readonly Dictionary<string, DualQueue<BlockedClient>> blockedClients = new();
    private readonly LinkedList<CommandPropagator> commandPropagators = new();
    private readonly Dictionary<IPEndPoint, LinkedListNode<CommandPropagator>> commandPropagatorNodeMap = new();
    private readonly ChannelWriter<PropgationInfo> pendingReplicaChangeWriter;
    private readonly ChannelReader<PropgationInfo> pendingReplicaChangeReader;
    private readonly CommandPropagatorFactory propagatorFactory;
    private readonly ResponseWriter writer;
    private readonly DatabaseContext context;
    private readonly ChannelWriter<PendingCommand> channelWriter;
    private readonly ChannelReader<PendingCommand> channelReader;
    private readonly ILogger<CommandExecutor> logger;

    private async Task HandleCommand(PendingCommand pendingCommand)
    {
        // Tasks might block on multiple keys and so will be added to multiple queues
        // check if the task has already been handled first
        if (pendingCommand.Tcs.Task.IsCompleted) {
            return;
        }

        if (pendingCommand.Command is IExecutorCommand executorCommand)
        {
            bool autoResolve = await executorCommand.ExecuteOnExecutor(this, writer, pendingCommand);
            if (autoResolve)
            {
                pendingCommand.Tcs.TrySetResult(writer.Flush());
            }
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

    private async Task PropagateCommand(ReadOnlyMemory<byte> serialisedCommand)
    {
        foreach (CommandPropagator commandPropagator in commandPropagators)
        {
            await commandPropagator.QueueCommandForPropagation(serialisedCommand);
        }
    }

    private async Task Execute(PendingCommand pendingCommand)
    {
        bool caughtError = true;

        if (pendingCommand.Command is not IExecutableCommand executableCommand)
        {
            throw new InvalidOperationException($"{pendingCommand.Command.GetType().Name} is a session command and must not be dispatched to the executor");
        }
        try
        {
            executableCommand.Execute(context, writer);
            pendingCommand.Tcs.TrySetResult(writer.Flush());
            caughtError = false;
        }
        finally
        {
            writer.Clear();
        }

        // @TODO: should we await?
        // this could slow the executor down unneccessarily
        if (!caughtError && pendingCommand.Command is IWrites)
        {
            ReadOnlyMemory<byte> serialisedCommand = SerialiseCommand(pendingCommand);
            logger.LogInformation("Propagating: '{Command}'", pendingCommand.RespCommand.ToString());
            ReplicationOffset += serialisedCommand.Length;
            await PropagateCommand(serialisedCommand);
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

    private void ClearBlockedClients()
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

    private void ClearWaitingClients()
    {
        for (int i = waitingClients.Count - 1; i >= 0; i--)
        {
            PendingWait current = waitingClients[i];
            if (current.TimerTask.IsCompleted)
            {
                // @TODO: we calculate this in CheckWaitingClients
                // could we cache this somewhere?
                int count = CountAcknowledged(current.TargetOffset);
                writer.WriteInteger(count);
                current.PendingCommand.Tcs.TrySetResult(writer.Flush());
                waitingClients.RemoveAt(i);
            }
        }
    }

    private void ClearExpiredTimers()
    {
        ClearBlockedClients();
        ClearWaitingClients();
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

    private ReadOnlyMemory<byte> SerialiseCommand(PendingCommand command)
    {
        writer.WriteValue(command.RespCommand);
        return writer.Flush();
    }

    private bool TryRemovePropagator(IPEndPoint ipEndPoint)
    {
        if (commandPropagatorNodeMap.TryGetValue(ipEndPoint, out LinkedListNode<CommandPropagator>? commandPropagatorNode))
        {
            // Remove propagator
            logger.LogInformation("Removing {IPEndPoint} from propagation", ipEndPoint);
            commandPropagators.Remove(commandPropagatorNode);
            commandPropagatorNodeMap.Remove(ipEndPoint);
            ReplicaOffsets.Remove(ipEndPoint);
            return true;
        }
        return false;
    }

    private void HandlePendingReplicaChanges()
    {
        // @TODO: Theoretically the command executor could be stalled by constantly queuing replicas
        while (pendingReplicaChangeReader.TryRead(out PropgationInfo? propgationInfo))
        {
            if (!TryRemovePropagator(propgationInfo.IPEndPoint))
            {
                AddPropagator(propgationInfo);
            }
        }
    }

    public CommandExecutor(
        string replicationID,
        long replicationOffset,
        ResponseWriter responseWriter,
        DatabaseContext context,
        Channel<PropgationInfo> replicaChannel,
        Channel<PendingCommand> commandChannel, 
        CommandPropagatorFactory propagatorFactory, 
        ILoggerFactory loggerFactory)
    {
        this.ReplicationID = replicationID;
        this.ReplicationOffset = replicationOffset;
        this.writer = responseWriter;
        this.context = context;
        this.pendingReplicaChangeWriter = replicaChannel.Writer;
        this.pendingReplicaChangeReader = replicaChannel.Reader;
        this.channelReader = commandChannel.Reader;
        this.channelWriter = commandChannel.Writer;
        this.propagatorFactory = propagatorFactory;
        this.logger = loggerFactory.CreateLogger<CommandExecutor>();
    }

    public void AddPropagator(PropgationInfo propgationInfo)
    {
        // @TODO: this being public is a bit of a sharp edge
        // This should only be called from the executor, external calls should
        // be made using IExecutorCommand and queuing this command for the executor to call
        logger.LogInformation("Adding {IPEndPoint} to propagation", propgationInfo.IPEndPoint);
        CommandPropagator newPropagator =  propagatorFactory(propgationInfo, this);
        LinkedListNode<CommandPropagator> newNode = commandPropagators.AddLast(newPropagator);
        commandPropagatorNodeMap[propgationInfo.IPEndPoint] = newNode;

        ReplicaOffsets[propgationInfo.IPEndPoint] = ReplicationOffset;

        Task propagatorTask = Task.Run(() => newPropagator.Run(), CancellationToken.None);
        _ = propagatorTask.ContinueWith(t => logger.LogCritical("Propagator crashed: {Exception}", t.Exception),
            TaskContinuationOptions.OnlyOnFaulted);
    }

    public async Task WriteCommandAsync(PendingCommand pendingCommand)
    {
        await channelWriter.WriteAsync(pendingCommand);
    }

    public ChannelWriter<PendingCommand> GetChannelWriter()
    {
        return channelWriter;
    }

    public async Task ToggleReplica(PropgationInfo propgationInfo)
    {
        await pendingReplicaChangeWriter.WriteAsync(propgationInfo);
    }

    public void AddPendingWait(PendingWait pendingWait)
    {
        waitingClients.Add(pendingWait);
    }

    public int CountAcknowledged(long targetOffset)
    {
        int count = 0;
        foreach (var (key, val) in ReplicaOffsets)
        {
            if (val >= targetOffset)
            {
                count++;
            }
        }
        return count;
    }

    public void CheckWaitingClients()
    {
        logger.LogInformation("Checking waiting clients");
        for (int i = waitingClients.Count - 1; i >= 0; i--)
        {
            PendingWait current = waitingClients[i];
            int count = CountAcknowledged(current.TargetOffset);

            if (count >= current.NumReplicas || current.TimerTask.IsCompleted)
            {
                writer.WriteInteger(count);
                current.PendingCommand.Tcs.TrySetResult(writer.Flush());
                waitingClients.RemoveAt(i);
            }
        }
    }

    public async Task SendGetAckToAllReplicas()
    {
        writer.WriteValue(RespCommands.ReplconfGetAck);
        ReadOnlyMemory<byte> serialised = writer.Flush();
        foreach (CommandPropagator propagator in commandPropagators)
        {
            await propagator.QueueCommandForPropagation(serialised);
        }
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
                logger.LogInformation("Command executor draining remaining commands...");
            }

            // Handle all commands in channel
            // On a cancellation request, this will drain all remaining commands from the channel
            while (channelReader.TryRead(out PendingCommand? pendingCommand) && pendingCommand is not null)
            {
                // @TODO: revisit this
                // Add or remove replicas first
                HandlePendingReplicaChanges();
                await HandleCommand(pendingCommand);
            }

            // 

            if (channelReader.Completion.IsCompleted)
            {
                logger.LogInformation("Command executor exiting...");
                // Let the propagators know that they can drain and shutdown
                foreach (CommandPropagator commandPropagator in commandPropagators)
                {
                    commandPropagator.CompleteWriting();
                }
                break;
            }
        }
    }
}