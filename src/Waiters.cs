namespace RedisClone;

class WaiterInfo
{
    private readonly Task timerTask;
    private readonly Task waitTask;
    private readonly TaskCompletionSource<bool> waitTaskSource;

    public WaiterInfo(DateTimeOffset expiryTime)
    {
        timerTask = Task.Delay(expiryTime.Subtract(DateTime.Now));
        waitTaskSource = new();
        waitTask = waitTaskSource.Task;
    }

    public void CompleteTask()
    {
        waitTaskSource.TrySetResult(true);
    }

    public async Task<bool> WaitForCompletion()
    {
        var completedTask = await Task.WhenAny(waitTask, timerTask);
        if (completedTask == waitTask)
        {
            Console.WriteLine("Wait Task Completed");
            return true;
        } else
        {
            Console.WriteLine("Delay Task Completed");
            return false;
        }
    }
}

class Waiters
{
    private readonly Dictionary<string, Queue<WaiterInfo>> waiters;

    public Waiters() => waiters = new();

    public void Enqueue(string key, WaiterInfo data)
    {
        if (!waiters.TryGetValue(key, out var waiterQueue))
        {
            waiterQueue = new Queue<WaiterInfo>();
            waiters[key] = waiterQueue;
        }
        waiterQueue.Enqueue(data);
    }

    public async Task Trigger(string key)
    {
        bool gotQueue = waiters.TryGetValue(key, out Queue<WaiterInfo>? waiterQueue);
        if (gotQueue)
        {
            WaiterInfo data = waiterQueue.Dequeue();
            data.CompleteTask();
        }
    }
}