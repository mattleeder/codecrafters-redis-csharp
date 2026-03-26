using System.Net.Sockets;
using System.Text;
using Microsoft.Extensions.Logging;

namespace RedisClone;
public enum ServerRole
{
    Primary,
    Replica
}

record ServerDependencies(
    TcpListener Listener,
    Encoding Encoding,
    RespReader RespReader,
    RespWriter RespWriter,
    ResponseWriterFactory ResponseWriterFactory,
    ILoggerFactory LoggerFactory,
    IStreamFactory StreamFactory,
    ServerConfiguration ServerConfiguration,
    CommandExecutor CommandExecutor,
    SessionContextFactory SessionContextFactory
);

record PrimaryServerDependencies(
    TcpListener Listener,
    Encoding Encoding,
    RespReader RespReader,
    RespWriter RespWriter,
    ResponseWriterFactory ResponseWriterFactory,
    ILoggerFactory LoggerFactory,
    IStreamFactory StreamFactory,
    ServerConfiguration ServerConfiguration,
    CommandExecutor CommandExecutor,
    CommandPropagator CommandPropagator,
    SessionContextFactory SessionContextFactory
) : ServerDependencies(
    Listener,
    Encoding,
    RespReader,
    RespWriter,
    ResponseWriterFactory,
    LoggerFactory,
    StreamFactory,
    ServerConfiguration,
    CommandExecutor,
    SessionContextFactory
);

record ReplicaServerDependencies(
    TcpClient Client,
    TcpListener Listener,
    Encoding Encoding,
    RespReader RespReader,
    RespWriter RespWriter,
    ResponseWriterFactory ResponseWriterFactory,
    ILoggerFactory LoggerFactory,
    IStreamFactory StreamFactory,
    ServerConfiguration ServerConfiguration,
    CommandExecutor CommandExecutor,
    SessionContextFactory SessionContextFactory
) : ServerDependencies(
    Listener,
    Encoding,
    RespReader,
    RespWriter,
    ResponseWriterFactory,
    LoggerFactory,
    StreamFactory,
    ServerConfiguration,
    CommandExecutor,
    SessionContextFactory
);