using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using MyNamespace;
using System.Collections.Concurrent;
using System.Data.SqlClient;
using System.Net.Http;


namespace MyNamespace;
public class JobOptions
{
    public string JobName { get; set; } = "ApiJob";
    public int BatchSize { get; set; } = 100;               // تعداد آیتم‌ها در هر اجرا
    public TimeSpan Interval { get; set; } = TimeSpan.FromMinutes(5); // فاصله اجرای Job
    public int MaxDegreeOfParallelism { get; set; } = 5;
    public TimeSpan PauseOnApiError { get; set; } = TimeSpan.FromMinutes(10); // توقف بعد از خطای خاص
}

public class JobProgress
{
    public string JobName { get; set; }
    public int TotalItems { get; set; }
    public DateTime LastRun { get; set; }
    public DateTime Heartbeat { get; set; }
}

public class ApiJobService : BackgroundService
{
    private readonly ILogger<ApiJobService> _logger;
    private readonly IHttpClientFactory _httpClientFactory;
    private readonly JobOptions _options;

    public JobProgress Progress { get; private set; } = new JobProgress();

    public ApiJobService ( ILogger<ApiJobService> logger, IHttpClientFactory httpClientFactory, JobOptions options )
    {
        _logger=logger;
        _httpClientFactory=httpClientFactory;
        _options=options;
        Progress.JobName=options.JobName;
    }

    protected override async Task ExecuteAsync ( CancellationToken stoppingToken )
    {
        var timer = new PeriodicTimer(_options.Interval);

        do
        {
            try
            {
                Progress.LastRun=DateTime.UtcNow;

                var items = await GetItemsAsync(stoppingToken);
                Progress.TotalItems=items.Count;

                _logger.LogInformation("Job {Job} starting. Total items: {TotalItems}", _options.JobName, Progress.TotalItems);

                var client = _httpClientFactory.CreateClient();

                var parallelOptions = new ParallelOptions
                {
                    MaxDegreeOfParallelism=_options.MaxDegreeOfParallelism,
                    CancellationToken=stoppingToken
                };

                await Parallel.ForEachAsync(items.Take(_options.BatchSize), parallelOptions, async ( item, token ) =>
                {
                    try
                    {
                        var response = await client.GetAsync($"https://example.com/api/data/{item}", token);

                        if ((int)response.StatusCode==503||(int)response.StatusCode==429)
                        {
                            _logger.LogWarning("API returned {Status}, pausing job for {Pause} minutes.", response.StatusCode, _options.PauseOnApiError.TotalMinutes);
                            await Task.Delay(_options.PauseOnApiError, token);
                            throw new OperationCanceledException("Job paused due to API error.");
                        }

                        response.EnsureSuccessStatusCode();
                        var data = await response.Content.ReadAsStringAsync(token);

                        await SaveToDatabaseAsync(item, data, processed: true, failed: false, error: null, token);

                        // لاگ مقدار هر آیتم
                        _logger.LogInformation("Processed item: {Item}", item);

                        Progress.Heartbeat=DateTime.UtcNow;
                    }
                    catch (Exception ex)
                    {
                        await SaveToDatabaseAsync(item, null, processed: false, failed: true, error: ex.Message, token);
                        _logger.LogError(ex, "Item {Item} failed", item);
                    }
                });

                _logger.LogInformation("Job {Job} run completed.", _options.JobName);
            }
            catch (OperationCanceledException ex)
            {
                _logger.LogWarning(ex, "Job paused due to API error. Will resume after pause.");
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Unexpected error in job");
            }

        } while (await timer.WaitForNextTickAsync(stoppingToken));
    }

    private Task<List<string>> GetItemsAsync ( CancellationToken token )
    {
        // شبیه‌سازی خواندن آیتم‌ها
        var items = Enumerable.Range(1, 500).Select(x => x.ToString()).ToList();
        return Task.FromResult(items);
    }

    private Task SaveToDatabaseAsync ( string itemId, string data, bool processed, bool failed, string error, CancellationToken token )
    {
        // شبیه‌سازی ذخیره در DB
        Console.WriteLine($"Item: {itemId}, Processed: {processed}, Failed: {failed}, Error: {error}");
        return Task.CompletedTask;
    }
}


//builder.Services.AddHttpClient();

//builder.Services.AddSingleton(new JobOptions
//{
//    JobName = "ApiJob",
//    BatchSize = 200,
//    Interval = TimeSpan.FromMinutes(5),
//    MaxDegreeOfParallelism = 5,
//    PauseOnApiError = TimeSpan.FromMinutes(10)
//});

//builder.Services.AddHostedService<ApiJobService>();
