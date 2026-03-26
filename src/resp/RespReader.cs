using System.Buffers;
using System.Numerics;
using System.Text;

namespace RedisClone;

class RespReaderException : Exception
{
    public RespReaderException(string message) : base(message) {}
}


class RespReader
{
    private readonly Encoding encoding;

    static private async Task ReadUntilCRLFStrict(SimpleBufferedStream stream, IBufferWriter<byte> writer, int maxBytes)
    {
        // Do not allow \r or \n by themselves
        bool readSuccess = await stream.ReadUntilCRLFStrict(writer, maxBytes);

        if (!readSuccess)
        {
            throw new RespReaderException("Could not find CRLF terminator or contained standalone CR or LF");
        }
    }

    static private async Task ReadNBytes(SimpleBufferedStream stream, int numBytes, IBufferWriter<byte> writer)
    {
        bool readSuccess = await stream.ReadNBytes(numBytes, writer);
        if (!readSuccess)
        {
            throw new RespReaderException($"Failed to read {numBytes} from stream");
        }
    }

    private async Task<string> ReadStringUntilCRLFStrict(SimpleBufferedStream stream, int maxBytes)
    {
        ArrayBufferWriter<byte> writer = new();
        await ReadUntilCRLFStrict(stream, writer, maxBytes);
        return encoding.GetString(writer.WrittenSpan);
    }
    private async Task<RespSimpleString> ReadSimpleString(SimpleBufferedStream stream)
    {
        string value = await ReadStringUntilCRLFStrict(stream, CompileTimeConfiguration.MaxSimpleReadBytes);
        return new(value);
    }

    private async Task<RespSimpleError> ReadSimpleError(SimpleBufferedStream stream)
    {
        string value = await ReadStringUntilCRLFStrict(stream, CompileTimeConfiguration.MaxSimpleReadBytes);
        return new(value);
    }

    private async Task<RespInteger> ReadInteger(SimpleBufferedStream stream)
    {
        string numAsString = await ReadStringUntilCRLFStrict(stream, CompileTimeConfiguration.MaxIntegerBytes);
        if (!long.TryParse(numAsString, out var value)) 
        {
            throw new RespReaderException($"Invalid integer: {numAsString}");
        }
        return new(value);
    }

    private async Task<RespBulkString> ReadBulkString(SimpleBufferedStream stream)
    {
        RespInteger length = await ReadInteger(stream);
        ArrayBufferWriter<byte> writer = new();

        if (length.Value > int.MaxValue - 2)
        {
            throw new RespReaderException("Overflow for bulk string length");
        }

        if (length.Value + 2 > CompileTimeConfiguration.MaxReadBytes)
        {
            throw new RespReaderException($"Bulk string length {length.Value + 2} greater than allowed value {CompileTimeConfiguration.MaxReadBytes}");
        }

        await ReadNBytes(stream, (int)length.Value + 2, writer); // + 2 for \r\n
        if (writer.WrittenSpan[^2] != '\r' || writer.WrittenSpan[^1] != '\n')
        {
            throw new RespReaderException("Expected CRLF after Bulk String");
        }
        string value = encoding.GetString(writer.WrittenSpan[0..^2]);
        return new(value);
    }

    private async Task<RespArray> ReadArray(SimpleBufferedStream stream)
    {
        List<RespValue> value = new();
        RespInteger numElements = await ReadInteger(stream);

        if (numElements.Value > CompileTimeConfiguration.MaxArrayElements)
        {
            throw new RespReaderException($"Array element count {numElements.Value} greater than allowed value {CompileTimeConfiguration.MaxArrayElements}");
        }

        for (int i = 0; i < numElements.Value; i++)
        {
            RespValue respValue = await ReadValue(stream) ?? throw new RespReaderException("Unexpected EOF.");
            value.Add(respValue);
        }

        return new(value);
    }
    
    private async Task<RespNull> ReadNull(SimpleBufferedStream stream)
    {
        // _\r\n
        ArrayBufferWriter<byte> writer = new();
        await ReadNBytes(stream, 2, writer); // Prefix byte already consumed
        if (writer.WrittenSpan[0] != '\r' || writer.WrittenSpan[1] != '\n') 
        {
            throw new RespReaderException("Null should only contain _\\r\\n.");
        }
        return new();
    }

    private async Task<RespBoolean> ReadBoolean(SimpleBufferedStream stream)
    {
        // #<t|f>\r\n
        string booleanString = await ReadStringUntilCRLFStrict(stream, 3);
        bool value;
        if (booleanString == "t")
        {
            value = true;
        }
        else if (booleanString == "f") 
        {
            value = false;
        }
        else 
        {
            throw new RespReaderException($"Invalid boolean: {booleanString}");
        }
        return new(value);
    }
    
    public RespReader(Encoding textEncoding)
    {
        encoding = textEncoding;
    }

    public async Task<RespValue?> ReadValue(SimpleBufferedStream stream)
    {
        int prefixInt = await stream.ReadByteAsync();
        char prefix = (char)prefixInt;

        // End of stream
        if (prefixInt == -1)
        {
            return null;
        }

        return prefix switch
        {
            '+' => await ReadSimpleString(stream),
            '-' => await ReadSimpleError(stream),
            ':' => await ReadInteger(stream),
            '$' => await ReadBulkString(stream),
            '*' => await ReadArray(stream),
            '_' => await ReadNull(stream),
            '#' => await ReadBoolean(stream),
            // ',' => ReadDouble(stream),
            // '(' => ReadBigNumber(stream),
            // '!' => ReadBulkError(stream),
            // '=' => ReadVerbatimString(stream),
            // '%' => ReadMap(stream),
            // '|' => ReadAttribute(stream),
            // '~' => ReadSet(stream),
            // '>' => ReadPush(stream),
            _ => throw new RespReaderException($"Unexpected prefixInt: {prefixInt}({(char)prefixInt})")
        };
    }
}