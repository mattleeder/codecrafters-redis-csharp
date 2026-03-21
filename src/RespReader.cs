using System.Buffers;
using System.Numerics;
using System.Text;

namespace RedisClone;

abstract class RespValue
{
    public override abstract string ToString();
}

class RespSimpleString : RespValue
{
    public string Value { get; }

    public RespSimpleString(string value)
    {
        Value = value;
    }

    public override string ToString()
    {
        return Value;
    }
}

class RespSimpleError : RespValue
{
    public string Value { get; }

    public RespSimpleError(string value)
    {
        Value = value;
    }

    public override string ToString()
    {
        return Value;
    }
}

class RespInteger : RespValue
{
    public long Value { get; }

    public RespInteger(long value)
    {
        Value = value;
    }

    public override string ToString()
    {
        return Value.ToString();
    }
}

class RespBulkString : RespValue
{
    public string? Value { get; }

    public RespBulkString(string? value)
    {
        Value = value;
    }

    public override string ToString()
    {
        return Value ?? "null";
    }
}

class RespArray : RespValue
{
    public IReadOnlyList<RespValue>? Elements { get; }

    public RespArray(List<RespValue> elements)
    {
        Elements = elements.AsReadOnly();
    }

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

class RespNull : RespValue
{
    // Nothing to store
    public override string ToString()
    {
        return "RespNull";
    }
}

class RespBoolean : RespValue
{
    public bool Value { get; }

    public RespBoolean(bool value)
    {
        Value = value;
    }

    public override string ToString()
    {
        return Value.ToString();
    }
}

class RespDouble : RespValue
{
    public double Value { get; }

    public RespDouble(double value)
    {
        Value = value;
    }

    public override string ToString()
    {
        return Value.ToString();
    }
}

class RespBigNumber : RespValue
{
    public BigInteger Value { get; }

    public RespBigNumber(BigInteger value)
    {
        Value = value;
    }

    public override string ToString()
    {
        return Value.ToString();
    }
}

class RespBulkError : RespValue
{
    public string Value { get; }

    public RespBulkError(string value)
    {
        Value = value;
    }

    public override string ToString()
    {
        return Value;
    }
}

class RespVerbatimString : RespValue
{
    public string Encoding { get; }
    public string Value { get; }

    public RespVerbatimString(string encoding, string value)
    {
        Encoding = encoding;
        Value = value;
    }

    public override string ToString()
    {
        return $"{Encoding}:{Value}";
    }
}

class RespReaderException : Exception
{
    public RespReaderException(string message) : base(message) {}
}

class RespReader
{
    private readonly Encoding encoding;

    public RespReader(Encoding textEncoding)
    {
        encoding = textEncoding;
    }

    static private async Task ReadUntilCRLFStrict(SimpleBufferedStream stream, IBufferWriter<byte> writer)
    {
        // Do not allow \r or \n by themselves
        bool readSuccess = await stream.ReadUntilCRLFStrict(writer);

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

    private async Task<string> ReadStringUntilCRLFStrict(SimpleBufferedStream stream)
    {
        ArrayBufferWriter<byte> writer = new();
        await ReadUntilCRLFStrict(stream, writer);
        return encoding.GetString(writer.WrittenSpan);
    }
    private async Task<RespSimpleString> ReadSimpleString(SimpleBufferedStream stream)
    {
        string value = await ReadStringUntilCRLFStrict(stream);
        return new(value);
    }

    private async Task<RespSimpleError> ReadSimpleError(SimpleBufferedStream stream)
    {
        string value = await ReadStringUntilCRLFStrict(stream);
        return new(value);
    }

    private async Task<RespInteger> ReadInteger(SimpleBufferedStream stream)
    {
        string numAsString = await ReadStringUntilCRLFStrict(stream);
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
        string booleanString = await ReadStringUntilCRLFStrict(stream);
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