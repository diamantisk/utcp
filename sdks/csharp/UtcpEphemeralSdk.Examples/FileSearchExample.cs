using Microsoft.Extensions.Logging;
using UtcpEphemeralSdk;
using UtcpEphemeralSdk.Types;

namespace UtcpEphemeralSdk.Examples;

/// <summary>
/// Example: Desktop/server-side file search tool.
///
/// This example demonstrates how to register a file search tool that:
/// - Searches local files using glob patterns
/// - Returns file paths, sizes, and modification times
/// - Supports configurable base directory and result limits
/// </summary>
public class FileSearchExample
{
    public static async Task Main(string[] args)
    {
        // Setup logging
        using var loggerFactory = LoggerFactory.Create(builder =>
        {
            builder.AddConsole();
            builder.SetMinimumLevel(LogLevel.Information);
        });
        var logger = loggerFactory.CreateLogger<EphemeralClient>();

        // Configuration
        var jwtToken = Environment.GetEnvironmentVariable("EPHEMERAL_JWT_TOKEN")
            ?? throw new InvalidOperationException("EPHEMERAL_JWT_TOKEN not set");

        var config = ClientConfig.Builder("localhost:50053")
            .SessionId($"desktop_session_{Guid.NewGuid()}")
            .JwtToken(jwtToken)
            .ToolPrefix("desktop")
            .Build();

        // Create client
        using var client = new EphemeralClient(config, logger);
        await client.ConnectAsync();

        // Define tool interface
        var fileSearchInterface = ToolInterface.Builder(
            "Search files on the desktop/server using glob patterns"
        )
            .AddInputParam(Param.Builder("query", ParamType.String)
                .Description("Search query or glob pattern (e.g., '*.cs', 'config.*')")
                .Required(true)
                .Build())
            .AddInputParam(Param.Builder("base_path", ParamType.String)
                .Description("Base directory to search (default: current directory)")
                .Required(false)
                .DefaultValue(".")
                .Build())
            .AddInputParam(Param.Builder("max_results", ParamType.Integer)
                .Description("Maximum number of results to return")
                .Required(false)
                .DefaultValue(50)
                .Build())
            .AddOutputParam(Param.Builder("results", ParamType.Array)
                .Description("Array of matching files")
                .Build())
            .AddOutputParam(Param.Builder("total", ParamType.Integer)
                .Description("Total number of matches found")
                .Build())
            .AddTag("file")
            .AddTag("search")
            .Metadata(ToolMetadata.Builder()
                .AddCategory("file.search")
                .AddKeyword("filesystem")
                .AddKeyword("glob")
                .AddUseCase("Search for C# source files")
                .AddUseCase("Find configuration files")
                .AddUseCase("Locate files by extension")
                .Build())
            .Build();

        // Register tool
        await client.RegisterToolAsync("file.search.v1", fileSearchInterface, async (parameters) =>
        {
            var query = (string)parameters["query"];
            var basePath = parameters.TryGetValue("base_path", out var bp) ? (string)bp : ".";
            var maxResults = parameters.TryGetValue("max_results", out var mr)
                ? Convert.ToInt32(mr)
                : 50;

            var results = await SearchFilesAsync(basePath, query, maxResults);

            return new Dictionary<string, object>
            {
                ["results"] = results,
                ["total"] = results.Count
            };
        });

        Console.WriteLine("File search tool registered. Press Ctrl+C to exit.");

        // Handle graceful shutdown
        using var cts = new CancellationTokenSource();
        Console.CancelKeyPress += (sender, e) =>
        {
            e.Cancel = true;
            cts.Cancel();
        };

        // Run client
        await client.RunAsync(cts.Token);
    }

    /// <summary>
    /// Search files matching the query pattern.
    /// </summary>
    private static async Task<List<Dictionary<string, object>>> SearchFilesAsync(
        string basePath,
        string query,
        int maxResults)
    {
        await Task.CompletedTask; // Make async

        if (!Directory.Exists(basePath))
        {
            throw new ArgumentException($"Base path does not exist: {basePath}");
        }

        var results = new List<Dictionary<string, object>>();

        // Convert glob pattern to search pattern
        var searchPattern = query.Contains('*') || query.Contains('?') ? query : $"*{query}*";

        try
        {
            var files = Directory.EnumerateFiles(basePath, searchPattern, SearchOption.AllDirectories)
                .Take(maxResults);

            foreach (var file in files)
            {
                var fileInfo = new FileInfo(file);
                results.Add(new Dictionary<string, object>
                {
                    ["path"] = file,
                    ["name"] = fileInfo.Name,
                    ["size"] = fileInfo.Length,
                    ["modified"] = new DateTimeOffset(fileInfo.LastWriteTimeUtc).ToUnixTimeMilliseconds()
                });
            }
        }
        catch (Exception ex)
        {
            throw new InvalidOperationException($"File search failed: {ex.Message}", ex);
        }

        return results;
    }
}
