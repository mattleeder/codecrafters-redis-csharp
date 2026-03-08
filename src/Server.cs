using System.Net;
using System.Net.Sockets;
using System.Text;

public static class Configuration
{
    public const int PORT = 6379;
}
class Server(TcpListener listener, UTF8Encoding encoding)
{
    readonly TcpListener server = listener;
    readonly UTF8Encoding encoding = encoding;

    public async Task Run()
    {
        server.Start();
        Console.WriteLine("Server started on port 6379...");

        while (true)
        {
            TcpClient client = await server.AcceptTcpClientAsync();
            Console.WriteLine("Client connected: " + client.Client.RemoteEndPoint);

            _ = HandleClient(client); // run client handler
        }
    }

    private async Task HandleClient(TcpClient client)
    {
        using (client)
        {
            NetworkStream stream = client.GetStream();

            try
            {
                byte[] buffer = new byte[1024];
                int bytesRead;

                while ((bytesRead = await stream.ReadAsync(buffer)) > 0)
                {
                    string clientMessage = encoding.GetString(buffer, 0, bytesRead);
                    Console.WriteLine("Client sent: " + clientMessage);

                    byte[] serverMessage = Encoding.ASCII.GetBytes("+PONG\r\n");
                    await stream.WriteAsync(serverMessage);
                }
            }
            catch (IOException)
            {
                Console.WriteLine("Client disconnected.");
            }
        }
    }

    static async Task Main(string[] args)
    {
        TcpListener listener = new(IPAddress.Any, Configuration.PORT);
        UTF8Encoding encoding = new(false);

        Server server = new(listener, encoding);
        await server.Run();
    }
}