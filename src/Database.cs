// In-memory key-value database
using System.Text;
using System.Runtime.Caching;

namespace RedisClone;

class RedisContext
{
    public RedisDatabase Database { get; }
    public Encoding Encoding { get; }

    public RedisContext(RedisDatabase database, Encoding encoding)
    {
        Database = database;
        Encoding = encoding;
    }
}

class RedisDatabase
{
    private readonly MemoryCache store;
    private readonly Waiters waiters;

    public RedisDatabase()
    {
        store = MemoryCache.Default;
        waiters = new();
    }

    public async void Set(string key, string value, DateTimeOffset expiryTime)
    {
        store.Set(key, value, expiryTime);
        waiters.Trigger(key);
    }

    public bool TryGet(string key, out string? value)
    {
        value = store.Get(key) as string;
        return value != null;
    }

    public int RPush(string key, List<string> newValues)
    {
        // return length of updated/stored list, -1 if value exists but is not list
        CacheItem? cacheItem = store.GetCacheItem(key);
        if (cacheItem != null)
        {
            // Is value a list
            if (cacheItem.Value.GetType() != typeof(List<string>))
            {
                return -1;
            }
            ((List<string>)cacheItem.Value).AddRange(newValues);
            return ((List<string>)cacheItem.Value).Count;
        }
        store.Set(key, newValues, DateTimeOffset.MaxValue);
        waiters.Trigger(key);
        return newValues.Count;
    }

    public int LPush(string key, List<string> newValues)
    {
        // return length of updated/stored list, -1 if value exists but is not list
        CacheItem? cacheItem = store.GetCacheItem(key);
        newValues.Reverse();
        if (cacheItem != null)
        {
            // Is value a list
            if (cacheItem.Value.GetType() != typeof(List<string>))
            {
                return -1;
            }
            ((List<string>)cacheItem.Value).InsertRange(0, newValues);
            return ((List<string>)cacheItem.Value).Count;
        }
        store.Set(key, newValues, DateTimeOffset.MaxValue);
        waiters.Trigger(key);
        return newValues.Count;
    }

    public List<string> LRange(string key, int start, int stop)
    {
        if (store.Get(key) is not List<string> values)
        {
            return new();
        }

        // Convert negative indexes to positive
        // If negatives are out of range, convert to 0
        // e.g. If start is -5 but Count is 3, 3-5 < 0, so convert to 0
        if (start < 0)
        {
            start = Math.Max(values.Count + start, 0);
        }

        if (stop < 0)
        {
            stop = Math.Max(values.Count + stop, 0);
        }

        if(start > stop)
        {
            return new();
        }

        // Stop is inclusive
        int end = Math.Min(stop + 1, values.Count);

        return values[start..end];        
    }

    public int Length(string key)
    {
        if (store.Get(key) is not List<string> values)
        {
            return 0;
        }
        
        return values.Count;
    }

    public List<string> LPop(string key, int count = 1)
    {
        if (store.Get(key) is not List<string> values)
        {
            return new();
        }
        
        List<string> poppedValues = values[0..count];
        values.RemoveRange(0, count);
        return poppedValues;
    }

    public async Task<List<string>> BlopAsync(string key, int waitTimeMs)
    {
        WaiterInfo waiterInfo = new(DateTimeOffset.Now.AddMilliseconds(waitTimeMs));
        bool shouldLpop = await waiterInfo.WaitForCompletion();
        if (!shouldLpop)
        {
            return LPop(key, 1);
        }

        return new List<string>();
    }
}