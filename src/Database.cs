// In-memory key-value database
using System.Text;
using System.Diagnostics.CodeAnalysis;
using System.Diagnostics;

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
abstract record RedisValue;
record RedisString(string Value) : RedisValue;
record RedisList(List<string> Values) : RedisValue;
record RedisSet(HashSet<string> Values) : RedisValue;
record RedisHash(OrderedDictionary<string, string> ValuePairs) : RedisValue;
record RedisSortedSet(SortedSet<string> Values) : RedisValue;
record RedisVectorEntry(float[] Vector);
record RedisVectorSet(SortedSet<string> Values, int Dimensionality) : RedisValue;

readonly record struct RedisStreamId(long MillisecondsTime, long SequenceNumber) : IComparable<RedisStreamId>
{
    public string AsString() => $"{MillisecondsTime}-{SequenceNumber}";

    public int CompareTo(RedisStreamId other)
    {
        int msCompare = MillisecondsTime.CompareTo(other.MillisecondsTime);
        return msCompare != 0 ? msCompare : SequenceNumber.CompareTo(other.SequenceNumber);
    }

    public static bool operator < (RedisStreamId a, RedisStreamId b) => a.CompareTo(b) < 0;
    public static bool operator > (RedisStreamId a, RedisStreamId b) => a.CompareTo(b) > 0;
    public static bool operator <= (RedisStreamId a, RedisStreamId b) => a.CompareTo(b) <= 0;
    public static bool operator >= (RedisStreamId a, RedisStreamId b) => a.CompareTo(b) >= 0;
}
record RedisStreamEntry(RedisStreamId Id, Dictionary<string, string> ValuePairs);
record RedisStream(List<RedisStreamEntry> Values) : RedisValue;
// Geospatial index
// Bitmap
// Bitfield
// JSON

abstract record XAddResult;
record XAddSuccess(string Id) : XAddResult;
record XAddNullBulk : XAddResult;
record XAddError(string Message) : XAddResult;

abstract record XReadTopResult;
record XReadTopSuccess(RedisStreamEntry StreamEntry) : XReadTopResult;
record XReadTopEmpty : XReadTopResult;
record XReadTopNotStream : XReadTopResult;


record DatabaseEntry(RedisValue Value, DateTimeOffset ExpiryTime);
class RedisDatabaseException : Exception
{
    public RedisDatabaseException(string message) : base(message) {}
}
class RedisDatabase
{
    private readonly Dictionary<string, DatabaseEntry> store;

    public RedisDatabase()
    {
        store = new();
    }

    public void Set(string key, string value, DateTimeOffset expiryTime)
    {
        store[key] = new DatabaseEntry(new RedisString(value), expiryTime);
    }

    private bool TryGetEntry(string key, [NotNullWhen(true)] out DatabaseEntry? entry)
    {
        // If key doesnt exist, returns false
        // If key expired, removes key then returns false
        // If key exists returns true
        if (!store.TryGetValue(key, out entry))
        {   
            return false;
        }

        if (entry.ExpiryTime <= DateTimeOffset.Now)
        {
            store.Remove(key);
            entry = null;
            return false;
        }

        return true;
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
            store[key] = new DatabaseEntry(new RedisList(newValues), DateTimeOffset.MaxValue);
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
        var reversedValues = Enumerable.Reverse(newValues).ToList(); // Avoid mutating caller list
        if (!TryGetEntry(key, out DatabaseEntry? entry))
        {
            store[key] = new DatabaseEntry(new RedisList(reversedValues), DateTimeOffset.MaxValue);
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

    public int Length(string key)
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
            store[key] = new DatabaseEntry(new RedisStream(streamList), DateTimeOffset.MaxValue);
        }

        RedisStreamEntry streamEntry = new(newId, new());
        for (int i = 0; i < fieldValuePairs.Length; i += 2)
            streamEntry.ValuePairs[fieldValuePairs[i]] = fieldValuePairs[i + 1];

        streamList.Add(streamEntry);
        return new XAddSuccess(newId.AsString());
    }

    private static RedisStreamId ResolveId(long? ms, long? seq, RedisStreamId lastId)
    {
        long resolvedMs = ms ?? DateTimeOffset.Now.ToUnixTimeMilliseconds();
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

    public long Incr(string key)
    {
        if (!TryGetEntry(key, out DatabaseEntry? entry))
        {
            Set(key, "1", DateTimeOffset.MaxValue);
            return 1;
        }

        if (entry.Value is not RedisString value)
        {
            throw new RedisDatabaseException ("ERR value is not an integer or out of range");
        }

        if(!long.TryParse(value.Value, out long parsedLong))
        {
            throw new RedisDatabaseException ("ERR value is not an integer or out of range");
        }

        parsedLong++;
        Set(key, parsedLong.ToString(), entry.ExpiryTime);
        return parsedLong;
    }
    
}