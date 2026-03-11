// In-memory key-value database
using System.Collections.Concurrent;
using System.Text;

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
    private readonly ConcurrentDictionary<string, string> store;

    public RedisDatabase() => store = new();

    public void Set(string key, string value)
    {
        store[key] = value;
    }

    public bool TryGet(string key, out string? value)
    {
        return store.TryGetValue(key, out value);
    }
}