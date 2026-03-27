using System.Numerics;
using System.Text;

namespace RedisClone;

abstract record RespValue
{
    public long BytesRead { get; init; }
}
record RespSimpleString(string Value) : RespValue;
record RespSimpleError(string Value) : RespValue;
record RespInteger(long Value) : RespValue;
record RespBulkString(string? Value) : RespValue;
record RespArray(IReadOnlyList<RespValue>? Elements) : RespValue
{
    public override string ToString()
    {
        if (Elements == null)
        {
            return "RespArray[null]";
        }
        StringBuilder stringBuilder = new();
        stringBuilder.Append($"RespArray[{Elements.Count}]");
        foreach (RespValue value in Elements)
        {
            stringBuilder.Append(value.ToString());
        }
        return stringBuilder.ToString();
    }
}
record RespNull : RespValue;
record RespBoolean(bool Value) : RespValue;
record RespDouble(double Value) : RespValue;
record RespBigNumber(BigInteger Value) : RespValue;
record RespBulkError(string Value) : RespValue;
record RespVerbatimString(string Encoding, string Value) : RespValue;