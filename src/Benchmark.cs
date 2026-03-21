using BenchmarkDotNet.Attributes;
using System.Buffers;
using System.Runtime.Caching;
using System.Text;

namespace RedisClone;

[MemoryDiagnoser] // shows allocations
public class WriteBulkStringBenchmark
{
    private readonly UTF8Encoding encoding = new(false);
    private readonly ArrayBufferWriter<byte> writer = new();
    private const string TestValue = "hello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test string";

    [IterationSetup]
    public void Setup()
    {
        writer.Clear();
    }

    [Benchmark(Baseline = true)]
    public void DoublePass()
    {
        int byteCount = encoding.GetByteCount(TestValue);
        encoding.GetBytes($"${byteCount}\r\n", writer);
        encoding.GetBytes(TestValue, writer);
        encoding.GetBytes("\r\n", writer);
    }

    [Benchmark]
    public void ArrayPool()
    {
        int maxByteCount = encoding.GetMaxByteCount(TestValue.Length);
        byte[] rented = ArrayPool<byte>.Shared.Rent(maxByteCount);
        try
        {
            int actualByteCount = encoding.GetBytes(TestValue, rented);
            encoding.GetBytes($"${actualByteCount}\r\n", writer);
            writer.Write(rented.AsSpan(0, actualByteCount));
            encoding.GetBytes("\r\n", writer);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }

    [Benchmark]
    public void SinglePass()
    {
        byte[] data = encoding.GetBytes(TestValue);
        encoding.GetBytes($"${data.Length}\r\n", writer);
        writer.Write(data);
        encoding.GetBytes("\r\n", writer);
    }
}

// [MemoryDiagnoser] // shows allocations
// public class RespReaderBenchmark
// {
//     private readonly UTF8Encoding encoding = new(false);
//     private MemoryStream inputStream;
//     private SimpleBufferedStream stream;
//     private const string TestValue = "+hello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test stringhello world this is a test string\r\n";

//     private RespReader newRespReader;
//     private OldRespReader oldRespReader;

//     [IterationSetup]
//     public void Setup()
//     {
//         newRespReader = new(encoding);
//         oldRespReader = new(encoding);
//         inputStream = new(encoding.GetBytes(TestValue));
//         stream = new(inputStream, Configuration.RespReaderBufferedStreamSize);
//     }

//     [Benchmark(Baseline = true)]
//     public void NewReader()
//     {
//         newRespReader.ReadValue(stream).GetAwaiter().GetResult();
//     }

//     [Benchmark]
//     public void OldReader()
//     {
//         oldRespReader.ReadValue(stream).GetAwaiter().GetResult();
//     }
// }

[MemoryDiagnoser] // shows allocations
public class DatabaseBenchmark
{
    private RedisDatabase? newDatabase;
    private OldRedisDatabase? oldDatabase;

    [IterationSetup]
    public void Setup()
    {
        oldDatabase = new();
        newDatabase = new();
        
        oldDatabase.Set("string_key", "hello world", DateTimeOffset.MaxValue);
        newDatabase.Set("string_key", "hello world", DateTimeOffset.MaxValue);
        
        oldDatabase.RPush("list_key", new List<string> { "a", "b", "c" });
        newDatabase.RPush("list_key", new List<string> { "a", "b", "c" });
    }

    [Benchmark(Baseline = true)]
    public void OldRPush() => oldDatabase!.RPush("list_key2", new List<string> { "a", "b", "c" });

    [Benchmark]
    public void NewRPush() => newDatabase!.RPush("list_key2", new List<string> { "a", "b", "c" });
}

class OldRedisDatabase
{
    private readonly MemoryCache store;

    public OldRedisDatabase()
    {
        store = new MemoryCache("redis-clone");
    }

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

        if (start > stop)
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

        count = Math.Min(count, values.Count);
        List<string> poppedValues = values[0..count];
        values.RemoveRange(0, count);
        return poppedValues;
    }
    
}