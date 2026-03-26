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
class RespWriter
{
    private readonly Encoding encoding;
    public RespWriter(Encoding encoding)
    {
        this.encoding = encoding;
    }

    public void WriteRDB(byte[] rdbFile, IBufferWriter<byte> writer)
    {
        // $<length_of_file>\r\n<binary_contents_of_file>
        encoding.GetBytes($"${rdbFile.Length}\r\n", writer);
        writer.Write(rdbFile);
    }

    public void WriteSimpleString(string value, IBufferWriter<byte> writer)
    {
        encoding.GetBytes("+", writer);
        encoding.GetBytes(value, writer);
        encoding.GetBytes("\r\n", writer);
    }

    public void WriteSimpleError(string value, IBufferWriter<byte> writer)
    {
        // -Error message\r\n
        encoding.GetBytes("-", writer);
        encoding.GetBytes(value, writer);
        encoding.GetBytes("\r\n", writer);
    }

    public void WriteInteger(long value, IBufferWriter<byte> writer)
    {
        // :[<+|->]<value>\r\n
        encoding.GetBytes(":", writer);
        encoding.GetBytes(value.ToString(), writer);
        encoding.GetBytes("\r\n", writer);
    }

    public void WriteBulkString(string? value, IBufferWriter<byte> writer)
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

    public void WriteArrayHeader(int numElements, IBufferWriter<byte> writer)
    {
        // pass -1 elements for null aray
        // *<number-of-elements>\r\n<element-1>...<element-n>
        encoding.GetBytes(numElements == -1 ? "*-1\r\n" : $"*{numElements}\r\n", writer);
    }

    public void WriteNull(IBufferWriter<byte> writer)
    {
        // _\r\n;
        encoding.GetBytes("_\r\n", writer);
    }

    public void WriteBoolean(bool value, IBufferWriter<byte> writer)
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

    public void WriteDouble(double value, IBufferWriter<byte> writer)
    {
        // ,[<+|->]<integral>[.<fractional>][<E|e>[sign]<exponent>]\r\n
        throw new NotImplementedException("RespWriter.WriteDouble is not implemented.");
    }

    public void WriteBigNumber(BigInteger value, IBufferWriter<byte> writer)
    {
        // ([+|-]<number>\r\n
        encoding.GetBytes($"({value}\r\n", writer);
    }

    public void WriteBulkError(string value, IBufferWriter<byte> writer)
    {
        // !<length>\r\n<error>\r\n
        encoding.GetBytes($"!{value.Length}\r\n{value}\r\n", writer);
    }

    public void WriteVerbatimString(string value, string valueType, IBufferWriter<byte> writer)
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

    public void WriteMap()
    {
        // %<number-of-entries>\r\n<key-1><value-1>...<key-n><value-n>
        throw new NotImplementedException("RespWriter.WriteMap is not implemented.");
    }

    public void WriteAttribute()
    {
        throw new NotImplementedException("RespWriter.WriteAttribute is not implemented.");
    }

    public void WriteSet()
    {
        // ~<number-of-elements>\r\n<element-1>...<element-n>
        throw new NotImplementedException("RespWriter.WriteSet is not implemented.");
    }

    public void WritePush()
    {
        // ><number-of-elements>\r\n<element-1>...<element-n>
        throw new NotImplementedException("RespWriter.WritePush is not implemented.");
    }

    public void WriteValue(RespValue value, IBufferWriter<byte> writer)
    {
        switch (value)
        {
            case RespSimpleString respSimpleString:
                WriteSimpleString(respSimpleString.Value, writer);
                break;

            case RespSimpleError respSimpleError:
                WriteSimpleError(respSimpleError.Value, writer);
                break;

            case RespInteger respInteger:
                WriteInteger(respInteger.Value, writer);
                break;

            case RespBulkString respBulkString:
                WriteBulkString(respBulkString.Value, writer);
                break;

            case RespArray respArray:
                if (respArray.Elements == null)
                {
                    WriteArrayHeader(-1, writer);
                    break;
                }
                WriteArrayHeader(respArray.Elements.Count, writer);
                foreach(RespValue element in respArray.Elements)
                {
                    WriteValue(element, writer);
                }
                break;

            case RespNull:
                WriteNull(writer);
                break;

            case RespBoolean respBoolean:
                WriteBoolean(respBoolean.Value, writer);
                break;

            case RespDouble respDouble:
                WriteDouble(respDouble.Value, writer);
                break;

            case RespBigNumber respBigNumber:
                WriteBigNumber(respBigNumber.Value, writer);
                break;

            case RespBulkError respBulkError:
                WriteBulkError(respBulkError.Value, writer);
                break;

            case RespVerbatimString respVerbatimString:
                WriteVerbatimString(respVerbatimString.Value, respVerbatimString.Encoding, writer);
                break;

            default:
                throw new ArgumentOutOfRangeException();
        }
    }

}