using System.Diagnostics.CodeAnalysis;

namespace RedisClone;

class RedisDatabaseException : Exception
{
    public RedisDatabaseException(string message) : base(message) {}
}
class RedisDatabase
{
    // This is not thread safe but as we are using a single threaded command executor
    // this is fine. We must make sure that the command executor is the only thing to ever
    // touch the database
    private readonly Dictionary<string, DatabaseEntry> store;

    private bool TryGetEntry(string key, [NotNullWhen(true)] out DatabaseEntry? entry)
    {
        // If key doesnt exist, returns false
        // If key expired, removes key then returns false
        // If key exists returns true
        if (!store.TryGetValue(key, out entry))
        {   
            return false;
        }

        // null means never expires
        // technically we dont have to check for HasValue as
        // null <= DateTimeOffset.UtcNow returns false
        // but explicit checking is much clearer
        if (entry.ExpiryTime.HasValue && entry.ExpiryTime.Value <= DateTimeOffset.UtcNow)
        {
            store.Remove(key);
            entry = null;
            return false;
        }

        return true;
    }

    private static RedisStreamId ResolveId(long? ms, long? seq, RedisStreamId lastId)
    {
        long resolvedMs = ms ?? DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        long resolvedSeq = seq ?? (resolvedMs == lastId.MillisecondsTime ? lastId.SequenceNumber + 1 : 0);
        return new(resolvedMs, resolvedSeq);
    }
    private enum SearchBound { First, Last }
    private enum SearchInclusive { Inclusive, Exclusive }
    private static int BinarySearch(List<RedisStreamEntry> values, RedisStreamId target, SearchBound searchBound, SearchInclusive inclusive)
    {
        Func<int, bool> condition = (inclusive, searchBound) switch
        {
            (SearchInclusive.Inclusive, SearchBound.First) => mid => values[mid].Id >= target,
            (SearchInclusive.Inclusive, SearchBound.Last) => mid => values[mid].Id <= target,
            (SearchInclusive.Exclusive, SearchBound.First) => mid => values[mid].Id > target,
            (SearchInclusive.Exclusive, SearchBound.Last) => mid => values[mid].Id < target,
            _ => throw new ArgumentException("Invalid search parameters")
        };

        int lo = 0, hi = values.Count - 1, result = -1;
        while (lo <= hi)
        {
            int mid = lo + (hi - lo) / 2;
            if (condition(mid)) 
            { 
                result = mid;
                if (searchBound == SearchBound.First) hi = mid - 1;
                else lo = mid + 1;
            }
            else 
            {
                if (searchBound == SearchBound.First) lo = mid + 1;
                else hi = mid - 1;
            }
        }
        return result;
    }

    private static int FindXRangeStart(List<RedisStreamEntry> values, RedisStreamId? start)
    {
        // Find smallest index >= targetId
        if (start == null)
        {
            return 0;
        }

        return BinarySearch(values, start.Value, SearchBound.First, SearchInclusive.Inclusive);
    }

    private static int FindXRangeEnd(List<RedisStreamEntry> values, RedisStreamId? end)
    {
        // Find largest index <= targetId
        if (end == null)
        {
            return values.Count - 1;
        }

        return BinarySearch(values, end.Value, SearchBound.Last, SearchInclusive.Inclusive);
    }

    private static int FindXReadStart(List<RedisStreamEntry> values, RedisStreamId? start)
    {
        // Find smallest index > targetId
        if (start == null)
        {
            return 0;
        }

        return BinarySearch(values, start.Value, SearchBound.First, SearchInclusive.Exclusive);
    }

    private IReadOnlyList<RedisStreamEntry>? XReadSingleStream(string key, RedisStreamId start)
    {
        if (!TryGetStream(key, out RedisStream? stream))
        {
            return null;
        }

        int startIndex = FindXReadStart(stream.Values, start);

        if (startIndex == -1)
        {
            // Could not find
            return Array.Empty<RedisStreamEntry>();
        }

        // Inclusive range
        return stream.Values[startIndex..stream.Values.Count];
    }

    public RedisDatabase()
    {
        store = new();
    }

    public void Set(string key, string value, DateTimeOffset? expiryTime)
    {
        store[key] = new DatabaseEntry(new RedisString(value), expiryTime);
    }

    public bool TryGet(string key, [NotNullWhen(true)] out RedisValue? value)
    {
        if (!TryGetEntry(key, out DatabaseEntry? entry))
        {
            value = null;
            return false;
        }

        value = entry.Value;
        return true;
    }

    public bool TryGetString(string key, [NotNullWhen(true)] out RedisString? value)
    {
        if (!TryGet(key, out RedisValue? redisValue) || redisValue is not RedisString redisString)
        {
            value = null;
            return false;
        }

        value = redisString;
        return true;
    }

    public bool TryGetStream(string key, [NotNullWhen(true)] out RedisStream? value)
    {
        if (!TryGet(key, out RedisValue? redisValue) || redisValue is not RedisStream redisStream)
        {
            value = null;
            return false;
        }

        value = redisStream;
        return true;
    }

    public int RPush(string key, List<string> newValues)
    {
        // return length of updated/stored list, -1 if value exists but is not list
        if (!TryGetEntry(key, out DatabaseEntry? entry)) {
            store[key] = new DatabaseEntry(new RedisList(newValues), null);
            return newValues.Count;
        }

        if (entry.Value is not RedisList list)
        {
            return -1;
        }

        list.Values.AddRange(newValues);
        return list.Values.Count;
    }

    public int LPush(string key, List<string> newValues)
    {
        // return length of updated/stored list, -1 if value exists but is not list

        // @TODO: is there a better way than .Reverse()?
        // @TODO: is this better than Enumerable.Reverse(newValues).ToList()
        List<string> reversedValues = new(newValues.Count); // Avoid mutating caller list
        for (int i = newValues.Count - 1; i >=0; i--)
        {
            reversedValues.Add(newValues[i]);
        }
        if (!TryGetEntry(key, out DatabaseEntry? entry))
        {
            store[key] = new DatabaseEntry(new RedisList(reversedValues), null);
            return reversedValues.Count;
        }

        if (entry.Value is not RedisList list)
        {
            return -1;
        }

        list.Values.InsertRange(0, reversedValues);
        return list.Values.Count;
    }

    public IReadOnlyList<string> LRange(string key, int start, int stop)
    {
        if (!TryGetEntry(key, out DatabaseEntry? dbEntry))
        {
            return Array.Empty<string>();
        }

        if (dbEntry.Value is not RedisList list)
        {
            return Array.Empty<string>();
        }

        // Convert negative indexes to positive
        // If negatives are out of range, convert to 0
        // e.g. If start is -5 but Count is 3, 3-5 < 0, so convert to 0
        if (start < 0)
        {
            start = Math.Max(list.Values.Count + start, 0);
        }

        if (stop < 0)
        {
            stop = Math.Max(list.Values.Count + stop, 0);
        }

        if (start > stop)
        {
            return Array.Empty<string>();
        }

        // Stop is inclusive
        int end = Math.Min(stop + 1, list.Values.Count);

        return list.Values[start..end];        
    }

    public int ListLength(string key)
    {
        if (!TryGetEntry(key, out DatabaseEntry? entry) || entry.Value is not RedisList list)
        {
            return 0;
        }
        
        return list.Values.Count;
    }

    public IReadOnlyList<string> LPop(string key, int count = 1)
    {
        if (!TryGetEntry(key, out DatabaseEntry? entry) || entry.Value is not RedisList list)
        {
            return Array.Empty<string>();
        }

        count = Math.Min(count, list.Values.Count);
        List<string> poppedValues = list.Values[0..count];
        list.Values.RemoveRange(0, count);
        return poppedValues;
    }

    public string Type(string key)
    {
        if (!TryGetEntry(key, out DatabaseEntry? entry))
        {
            return "none";
        }

        return entry.Value switch
        {
            RedisString => "string",
            RedisList => "list",
            RedisSet => "set",
            RedisHash => "hash",
            RedisSortedSet => "zset",
            RedisVectorSet => "vectorset",
            RedisStream => "stream",
            _ => throw new CommandExecutorException("Unknown type")
        };
    }

    public XAddResult XAdd(string key, long? millisecondsTime, long? sequenceNumber, string[] fieldValuePairs)
    {
        List<RedisStreamEntry> streamList;

        RedisStreamId lastId;

        if (!TryGetEntry(key, out DatabaseEntry? entry))
        {
            lastId = new(0, 0);
            streamList = new(); // Compiler complains if this is not assigned here, alternative is List<RedisStreamEntry>? streamList = null!;
            // Postpone assigning stream in store until after ID passes validation
        }
        else if (entry.Value is RedisStream redisStream)
        {
            streamList = redisStream.Values;
            lastId = streamList.Count > 0 ? streamList[^1].Id : new(0, 0);
        }
        else
        {
            return new XAddNullBulk();
        }

        RedisStreamId newId = ResolveId(millisecondsTime, sequenceNumber, lastId);

        if (newId <= new RedisStreamId(0, 0))
        {
            return new XAddError("ERR The ID specified in XADD must be greater than 0-0");
        }

        if (newId <= lastId)
        {
            return new XAddError("ERR The ID specified in XADD is equal or smaller than the target stream top item");
        }

        // Entry didnt exist so add one to the store
        if (entry == null)
        {   
            store[key] = new DatabaseEntry(new RedisStream(streamList), null);
        }

        RedisStreamEntry streamEntry = new(newId, new());
        for (int i = 0; i < fieldValuePairs.Length; i += 2)
            streamEntry.ValuePairs[fieldValuePairs[i]] = fieldValuePairs[i + 1];

        streamList.Add(streamEntry);
        return new XAddSuccess(newId.AsString());
    }



    public IReadOnlyList<RedisStreamEntry>? XRange(string key, RedisStreamId? start, RedisStreamId? end)
    {
        if (!TryGetStream(key, out RedisStream? stream))
        {
            return null;
        }

        int startIndex = FindXRangeStart(stream.Values, start);
        int endIndex = FindXRangeEnd(stream.Values, end);

        // If startIndex == -1 then endIndex should also == -1
        // but this will short circuit anyway
        if (startIndex == -1 || endIndex == -1)
        {
            // Could not find
            return Array.Empty<RedisStreamEntry>();
        }

        // Inclusive range
        return stream.Values[startIndex..(endIndex + 1)];
    }

    public RedisStreamId? GetStreamTop(string key)
    {
        if (!TryGetStream(key, out RedisStream? stream) || stream.Values.Count == 0)
            return null;
        return stream.Values[^1].Id;
    }

    public IReadOnlyList<RedisStreamEntry>?[] XRead(string[] keys, RedisStreamId[] starts)
    {
        return keys.Zip(starts, (key, start) => XReadSingleStream(key, start)).ToArray();
    }

    public IncrResult Incr(string key)
    {
        if (!TryGetEntry(key, out DatabaseEntry? entry))
        {
            Set(key, "1", null);
            return new IncrSuccess(1);
        }

        if (entry.Value is not RedisString value)
        {
            return new IncrNotString();
        }

        if(!long.TryParse(value.Value, out long parsedLong))
        {
            return new IncrParseFailed();
        }

        parsedLong++;
        Set(key, parsedLong.ToString(), entry.ExpiryTime);
        return new IncrSuccess(parsedLong);
    }
    
}