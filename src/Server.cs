using System.Net.Sockets;
using System.Text;

namespace RedisClone;

class Server
{
    private readonly TcpListener server;
    private readonly UTF8Encoding encoding;
    private readonly RespReader respReader;
    private readonly RedisContext context;

    public Server(TcpListener listener, UTF8Encoding encoding, RespReader respReader, RedisContext context)
    {
        this.server = listener;
        this.encoding = encoding;
        this.respReader = respReader;
        this.context = context;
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

    private async Task HandleClient(TcpClient client)
    {
        using (client)
        {
            Stream rawStream = Configuration.Debug 
            ? new DebugNetworkStream(client.GetStream())
            : client.GetStream();

            SimpleBufferedStream stream = new(rawStream, Configuration.RespReaderBufferedStreamSize);

            while (true)
            {   
                try
                {
                    if (Configuration.Debug )
                    {
                        ((DebugNetworkStream)rawStream).PrintNewCapturedBytes();
                    }

                    RespValue? value = await respReader.ReadValue(stream);
                    
                    if (value == null)
                    {   
                        Console.WriteLine("Client disconnected.");
                        break;
                    }

                    ICommand command = CommandParser.Parse(value);
                    string serverMessage = command.Execute(context);

                    Console.WriteLine("Server response: " + serverMessage);

                    byte[] serverMessageBytes = encoding.GetBytes(serverMessage);
                    await rawStream.WriteAsync(serverMessageBytes);

                }
                catch (IOException)
                {
                    Console.WriteLine("Client disconnected.");
                    break;
                }
                catch (RespReaderException exception)
                {
                    await HandleBadClientMessage(client, rawStream, exception);
                    break;
                }
                catch (CommandParserException exception)
                {
                    await HandleBadClientMessage(client, rawStream, exception);
                    break;
                }
            }
        }
    }
}