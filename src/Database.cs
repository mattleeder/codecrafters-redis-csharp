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

    public RedisDatabase() => store = MemoryCache.Default;

    public void Set(string key, string value, DateTimeOffset expiryTime)
    {
        store.Set(key, value, expiryTime);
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
        return newValues.Count;
    }
}