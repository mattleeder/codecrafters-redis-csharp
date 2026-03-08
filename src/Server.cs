using System.Net;
using System.Net.Sockets;
using System.Text;

// You can use print statements as follows for debugging, they'll be visible when running tests.
Console.WriteLine("Logs from your program will appear here!");

// Uncomment the code below to pass the first stage
TcpListener server = new(IPAddress.Any, 6379);
server.Start();
Console.WriteLine("Server started on port 6379...");

while (true)
{
    using TcpClient handler = await server.AcceptTcpClientAsync();
    Console.WriteLine("Client connected: " + handler.Client.RemoteEndPoint);

    var stream = handler.GetStream();

    byte[] buffer = new byte[1024];
    int bytesRead = stream.Read(buffer, 0, buffer.Length);

    string clientMessage = Encoding.UTF8.GetString(buffer, 0, bytesRead);
    Console.WriteLine("Client sent: " + clientMessage);

    byte[] serverMessage = Encoding.UTF8.GetBytes("+PONG\r\n");
    stream.Write(serverMessage, 0, serverMessage.Length);

    handler.Close(); // close after ping
}