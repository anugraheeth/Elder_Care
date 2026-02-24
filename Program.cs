using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using System.Collections.Concurrent;
using System.IdentityModel.Tokens.Jwt;
using Microsoft.IdentityModel.Tokens;
using System.Security.Claims;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddCors(options =>
{
    options.AddDefaultPolicy(policy =>
    {
        policy.AllowAnyOrigin()
              .AllowAnyHeader()
              .AllowAnyMethod();
    });
});

var app = builder.Build();

app.UseCors();
app.UseWebSockets();

// latest frame for each elder (Base64 JPEG)
ConcurrentDictionary<int, string> latestFrames = new();

// Count of active HTTP stream listeners for each elder
ConcurrentDictionary<int, int> streamListeners = new();

// --- Simplified Authentication ---
var secretKey = builder.Configuration["SecretKey"];

app.Map("/ws/video", async context =>
{
    var key = context.Request.Query["key"].ToString();
    var elderIdStr = context.Request.Query["elderId"].ToString();

    if (key != secretKey || string.IsNullOrEmpty(elderIdStr))
    {
        context.Response.StatusCode = 401;
        await context.Response.WriteAsync("Unauthorized: Invalid Key or Elder ID");
        return;
    }

    if (!int.TryParse(elderIdStr, out int elderId))
    {
        context.Response.StatusCode = 400;
        await context.Response.WriteAsync("Invalid Elder ID format");
        return;
    }

    if (!context.WebSockets.IsWebSocketRequest)
    {
        context.Response.StatusCode = 400;
        return;
    }

    using var socket = await context.WebSockets.AcceptWebSocketAsync();
    Console.WriteLine($"Elder {elderId} connected for video (Auth: Simple Key)");

    var buffer = new byte[1024 * 1024]; // 1MB buffer for frames
    bool clientStreaming = false;

    // Task to periodically check if we need to start/stop the remote stream
    var listenerCheckTask = Task.Run(async () => {
        while (socket.State == WebSocketState.Open)
        {
            try {
                if (streamListeners.TryGetValue(elderId, out int count) && count > 0)
                {
                    if (!clientStreaming)
                    {
                        var startMsg = JsonSerializer.Serialize(new { command = "START_STREAM" });
                        await socket.SendAsync(Encoding.UTF8.GetBytes(startMsg), WebSocketMessageType.Text, true, CancellationToken.None);
                        clientStreaming = true;
                        Console.WriteLine($"Signaled Elder {elderId} to START streaming");
                    }
                }
                else
                {
                    if (clientStreaming)
                    {
                        var stopMsg = JsonSerializer.Serialize(new { command = "STOP_STREAM" });
                        await socket.SendAsync(Encoding.UTF8.GetBytes(stopMsg), WebSocketMessageType.Text, true, CancellationToken.None);
                        clientStreaming = false;
                        Console.WriteLine($"Signaled Elder {elderId} to STOP streaming");
                    }
                }
            } catch { break; }
            await Task.Delay(1000);
        }
    });

    try
    {
        while (socket.State == WebSocketState.Open)
        {
            var result = await socket.ReceiveAsync(buffer, CancellationToken.None);
            if (result.MessageType == WebSocketMessageType.Close) break;

            var msg = Encoding.UTF8.GetString(buffer, 0, result.Count);
            // ... (rest of the logic preserved)
            var data = JsonSerializer.Deserialize<JsonElement>(msg);
            
            if (data.TryGetProperty("event", out var eventProperty))
            {
                var eventType = eventProperty.GetString();
                if (eventType == "STREAM_FRAME" || eventType == "FALL_DETECTED" || eventType == "IDLE_DETECTED")
                {
                    if (data.TryGetProperty("image", out var imgProperty))
                    {
                        latestFrames[elderId] = imgProperty.GetString() ?? "";
                    }
                    
                    if (eventType != "STREAM_FRAME")
                    {
                        Console.WriteLine($"Alert: {eventType} for Elder {elderId}");
                    }
                }
            }
        }
    }
    catch (Exception ex)
    {
        Console.WriteLine($"WS Error for Elder {elderId}: {ex.Message}");
    }
});

app.MapGet("/stream/{elderId:int}", async (int elderId, HttpContext context) =>
{
    context.Response.Headers.CacheControl = "no-cache, no-store, must-revalidate";
    context.Response.Headers.Pragma = "no-cache";
    context.Response.Headers.Expires = "0";
    context.Response.Headers.Add("X-Content-Type-Options", "nosniff");
    context.Response.ContentType = "multipart/x-mixed-replace; boundary=frame";
    
    // Register as a listener
    streamListeners.AddOrUpdate(elderId, 1, (k, v) => v + 1);
    
    // Ideally we'd notify the WebSocket client via a Hub or shared state
    // For now, we rely on the WS loop checking streamListeners periodically or 
    // we could trigger a simple flag. (In this minimal version, detect.py 
    // will check if it should stream or we can just hope it's polled).
    
    try
    {
        while (!context.RequestAborted.IsCancellationRequested)
        {
            if (latestFrames.TryGetValue(elderId, out var base64Frame) && !string.IsNullOrEmpty(base64Frame))
            {
                var frameData = Convert.FromBase64String(base64Frame);
                await context.Response.WriteAsync("--frame\r\n");
                await context.Response.WriteAsync("Content-Type: image/jpeg\r\n\r\n");
                await context.Response.Body.WriteAsync(frameData);
                await context.Response.WriteAsync("\r\n");
                await context.Response.Body.FlushAsync();
            }
            await Task.Delay(60); // ~15 FPS
        }
    }
    finally
    {
        streamListeners.AddOrUpdate(elderId, 0, (k, v) => Math.Max(0, v - 1));
    }
});

app.MapGet("/health", () => Results.Ok(new { status = "healthy", active_feeds = latestFrames.Count }));

app.Run();
