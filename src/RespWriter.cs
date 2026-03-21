using System.Buffers;
using System.Numerics;
using System.Text;

namespace RedisClone;

class RespWriterException : Exception
{
    public RespWriterException(string message) : base(message) {}
}

// @TODO: Renting from ArrayPool<byte> might provide performance improvements, current benchmark suggests not tho
// @TODO: RespWriter could write directly to stream
// @TODO: Static is fine for now the below are arguments for switching to instanced
// Could use a constructor to pass encoding
// Could have reusable buffers
static class RespWriter
{
    public static void WriteSimpleString(string value, Encoding encoding, ArrayBufferWriter<byte> writer)
    {
        encoding.GetBytes("+", writer);
        encoding.GetBytes(value, writer);
        encoding.GetBytes("\r\n", writer);
    }

    public static void WriteSimpleError(string value, Encoding encoding, ArrayBufferWriter<byte> writer)
    {
        // -Error message\r\n
        encoding.GetBytes("-", writer);
        encoding.GetBytes(value, writer);
        encoding.GetBytes("\r\n", writer);
    }

    public static void WriteInteger(long value, Encoding encoding, ArrayBufferWriter<byte> writer)
    {
        // :[<+|->]<value>\r\n
        encoding.GetBytes(":", writer);
        encoding.GetBytes(value.ToString(), writer);
        encoding.GetBytes("\r\n", writer);
    }

    public static void WriteBulkString(string? value, Encoding encoding, ArrayBufferWriter<byte> writer)
    {
        // $<length-of-data>\r\n<data>\r\n
        if (value == null)
        {
            encoding.GetBytes("$-1\r\n", writer);
            return;
        }

        int byteCount = encoding.GetByteCount(value);

        encoding.GetBytes($"${byteCount}\r\n", writer);
        encoding.GetBytes(value, writer);
        encoding.GetBytes("\r\n", writer);
    }

    public static void WriteArrayHeader(int numElements, Encoding encoding, ArrayBufferWriter<byte> writer)
    {
        // pass -1 elements for null aray
        // *<number-of-elements>\r\n<element-1>...<element-n>
        encoding.GetBytes(numElements == -1 ? "*-1\r\n" : $"*{numElements}\r\n", writer);
    }

    public static void WriteNull(Encoding encoding, ArrayBufferWriter<byte> writer)
    {
        // _\r\n;
        encoding.GetBytes("_\r\n", writer);
    }

    public static void WriteBoolean(bool value, Encoding encoding, ArrayBufferWriter<byte> writer)
    {
        // #<t|f>\r\n
        if (value)
        {
            encoding.GetBytes("#t\r\n", writer);
        } else
        {
            encoding.GetBytes("#f\r\n", writer);
        }
    }

    public static void WriteDouble(double value, Encoding encoding, ArrayBufferWriter<byte> writer)
    {
        // ,[<+|->]<integral>[.<fractional>][<E|e>[sign]<exponent>]\r\n
        throw new NotImplementedException("RespWriter.WriteDouble is not implemented.");
    }

    public static void WriteBigNumber(BigInteger value, Encoding encoding, ArrayBufferWriter<byte> writer)
    {
        // ([+|-]<number>\r\n
        encoding.GetBytes($"({value}\r\n", writer);
    }

    public static void WriteBulkError(string value, Encoding encoding, ArrayBufferWriter<byte> writer)
    {
        // !<length>\r\n<error>\r\n
        encoding.GetBytes($"!{value.Length}\r\n{value}\r\n", writer);
    }

    public static void WriteVerbatimString(string value, string valueType, Encoding encoding, ArrayBufferWriter<byte> writer)
    {
        // =<length>\r\n<encoding>:<data>\r\n
        string respTypeString = $"{valueType}:";
        int typeDataByteCount = encoding.GetByteCount(respTypeString);
        // We have added 1 byte with :
        if (typeDataByteCount != 4)
        {
            throw new RespWriterException("Verbatim String valueType Length must be exactly 3 bytes.");
        }

        int dataByteCount = encoding.GetByteCount(value);
        int length = typeDataByteCount + dataByteCount;

        encoding.GetBytes($"={length}\r\n", writer);
        encoding.GetBytes(respTypeString, writer);
        encoding.GetBytes(value, writer);
        encoding.GetBytes("\r\n", writer);
    }

    public static void WriteMap()
    {
        // %<number-of-entries>\r\n<key-1><value-1>...<key-n><value-n>
        throw new NotImplementedException("RespWriter.WriteMap is not implemented.");
    }

    public static void WriteAttribute()
    {
        throw new NotImplementedException("RespWriter.WriteAttribute is not implemented.");
    }

    public static void WriteSet()
    {
        // ~<number-of-elements>\r\n<element-1>...<element-n>
        throw new NotImplementedException("RespWriter.WriteSet is not implemented.");
    }

    public static void WritePush()
    {
        // ><number-of-elements>\r\n<element-1>...<element-n>
        throw new NotImplementedException("RespWriter.WritePush is not implemented.");
    }

    public static void WriteValue(RespValue value, Encoding encoding, ArrayBufferWriter<byte> writer)
    {
        switch (value)
        {
            case RespSimpleString respSimpleString:
                WriteSimpleString(respSimpleString.Value, encoding, writer);
                break;

            case RespSimpleError respSimpleError:
                WriteSimpleError(respSimpleError.Value, encoding, writer);
                break;

            case RespInteger respInteger:
                WriteInteger(respInteger.Value, encoding, writer);
                break;

            case RespBulkString respBulkString:
                WriteBulkString(respBulkString.Value, encoding, writer);
                break;

            case RespArray respArray:
                if (respArray.Elements == null)
                {
                    WriteArrayHeader(-1, encoding, writer);
                    break;
                }
                WriteArrayHeader(respArray.Elements.Count, encoding, writer);
                foreach(RespValue element in respArray.Elements)
                {
                    WriteValue(element, encoding, writer);
                }
                break;

            case RespNull:
                WriteNull(encoding, writer);
                break;

            case RespBoolean respBoolean:
                WriteBoolean(respBoolean.Value, encoding, writer);
                break;

            case RespDouble respDouble:
                WriteDouble(respDouble.Value, encoding, writer);
                break;

            case RespBigNumber respBigNumber:
                WriteBigNumber(respBigNumber.Value, encoding, writer);
                break;

            case RespBulkError respBulkError:
                WriteBulkError(respBulkError.Value, encoding, writer);
                break;

            case RespVerbatimString respVerbatimString:
                WriteVerbatimString(respVerbatimString.Value, respVerbatimString.Encoding, encoding, writer);
                break;

            default:
                throw new ArgumentOutOfRangeException();
        }
    }

}