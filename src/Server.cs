using System.Net;
using System.Net.Sockets;
using System.Text;

// You can use print statements as follows for debugging, they'll be visible when running tests.
Console.WriteLine("Logs from your program will appear here!");

// Uncomment the code below to pass the first stage
TcpListener server = new(IPAddress.Any, 6379);
server.Start();
Console.WriteLine("Server started on port 6379...");
UTF8Encoding encoding = new(false);

while (true)
{
    using TcpClient client = await server.AcceptTcpClientAsync();
    Console.WriteLine("Client connected: " + client.Client.RemoteEndPoint);

    NetworkStream stream = client.GetStream();

    try
    {
        byte[] buffer = new byte[1024];
        int bytesRead;

        while ((bytesRead = stream.Read(buffer, 0, buffer.Length)) > 0)
        {
            string clientMessage = encoding.GetString(buffer, 0, bytesRead);
            Console.WriteLine("Client sent: " + clientMessage);

            byte[] serverMessage = encoding.GetBytes("+PONG\r\n");
            stream.Write(serverMessage, 0, serverMessage.Length);
        }
    }
    catch (IOException)
    {
        Console.WriteLine("Client disconnected.");
    }
    finally
    {
        client.Close();
    }

}