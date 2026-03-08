param(
    [string]$HostIP = "127.0.0.1",
    [int]$Port = 6379
)

try {
    $client = New-Object System.Net.Sockets.TcpClient($HostIP, $Port)
    $stream = $client.GetStream()
    $reader = New-Object System.IO.StreamReader($stream)
    $writer = New-Object System.IO.StreamWriter($stream)
    $writer.AutoFlush = $true

    Write-Host "Connected to $HostIP on port $Port"

    # Send a PING
    $writer.WriteLine("PING")

    # Wait a short moment to ensure the server can respond
    Start-Sleep -Milliseconds 100

    # Read all available lines from the server
    while ($stream.DataAvailable -or $reader.Peek() -ne -1) {
        $message = $reader.ReadLine()
        Write-Host "Server says: $message"
    }

    $client.Close()
}
catch {
    Write-Host "Failed to connect: $_"
}