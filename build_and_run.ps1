Set-Location $PSScriptRoot
dotnet build --configuration Release --output "$env:TEMP\codecrafters-build-redis-csharp" codecrafters-redis.csproj
& "$env:TEMP\codecrafters-build-redis-csharp\codecrafters-redis.exe" $args