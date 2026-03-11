using System.Net.Sockets;
using System.Text;

namespace RedisClone;

class Server
{
    private readonly TcpListener server;
    private readonly UTF8Encoding encoding;
    private readonly RespReader respReader;
    private readonly Boolean debugMode;

    public Server(TcpListener listener, UTF8Encoding encoding, RespReader respReader, Boolean debugMode)
    {
        this.server = listener;
        this.encoding = encoding;
        this.respReader = respReader;
        this.debugMode = debugMode;
    }

    private async Task HandleBadClientMessage(TcpClient client, Stream stream, Exception exception)
    {
        Console.WriteLine(exception.Message);
        byte[] serverMessage = encoding.GetBytes(exception.Message);
        await stream.WriteAsync(serverMessage);
        client.Close();
    }

    public async Task Run()
    {
        server.Start();
        Console.WriteLine("Server started on port " + server.LocalEndpoint + "...");

        while (true)
        {
            TcpClient client = await server.AcceptTcpClientAsync();
            Console.WriteLine("Client connected: " + client.Client.RemoteEndPoint);

            _ = Task.Run(() => HandleClient(client));
        }
    }

    private bool IsDataAvailable(Stream stream)
    {
        // @TODO: this is gross
        bool isAvailable = (debugMode && ((DebugNetworkStream)stream).DataAvailable)
                        || !debugMode && ((NetworkStream)stream).DataAvailable;

        Console.WriteLine($"IsDataAvailable: ${isAvailable}");
        return isAvailable;
    }

    private async Task HandleClient(TcpClient client)
    {
        using (client)
        {
            Stream rawStream = debugMode 
            ? new DebugNetworkStream(client.GetStream())
            : client.GetStream();

            SimpleBufferedStream stream = new(rawStream, Configuration.RespReaderBufferedStreamSize);

            while (true)
            {   
                try
                {
                    if (debugMode)
                    {
                        ((DebugNetworkStream)rawStream).PrintNewCapturedBytes();
                    }

                    RespValue? value = await respReader.ReadValue(stream);
                    
                    if (value == null)
                        continue;

                    ICommand command = CommandParser.Parse(value);
                    string serverMessage = command.Execute();

                    Console.WriteLine("Server response: " + serverMessage);

                    byte[] serverMessageBytes = encoding.GetBytes(serverMessage);
                    await rawStream.WriteAsync(serverMessageBytes);

                }
                catch (IOException)
                {
                    Console.WriteLine("Client disconnected.");
                }
                catch (RespReaderException exception)
                {
                    await HandleBadClientMessage(client, rawStream, exception);
                }
                catch (CommandParserException exception)
                {
                    await HandleBadClientMessage(client, rawStream, exception);
                }
            }
        }
    }
}