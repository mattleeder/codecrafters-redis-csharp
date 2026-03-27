namespace RedisClone;

// Some records hold mutable references which is unusual for records
// but we are never checking if records are equal so this has no real impact
// be aware if checking for equality as the records will compare reference types
// using reference equality, not by comparing their values
// This would affect
//  RedisList
//  RedisHash
//  RedisStream
//  RedisStreamEntry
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

abstract record IncrResult;
record IncrSuccess(long Value) : IncrResult;
record IncrNotString : IncrResult;
record IncrParseFailed : IncrResult;


record DatabaseEntry(RedisValue Value, DateTimeOffset? ExpiryTime);