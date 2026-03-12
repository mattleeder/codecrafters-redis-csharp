using System.Net;
using System.Net.Sockets;
using System.Text;

namespace RedisClone;

public static class Configuration
{
    public const int Port = 6379;
    public const bool Debug = true;
    public const int DebugNetworkStreamBufferSize = 1024;
    public const int RespReaderBufferedStreamSize = 8192;

    public const int MaxCommandArgs = 1024;
}
class Program
{
    static async Task Main()
    {
        TcpListener listener = new(IPAddress.Any, Configuration.Port);
        UTF8Encoding encoding = new(false);
        RespReader respReader = new(encoding);
        RedisDatabase database = new();
        RedisContext context = new(database, encoding);

        Server server = new(listener, encoding, respReader, context);
        await server.Run();
    }
}