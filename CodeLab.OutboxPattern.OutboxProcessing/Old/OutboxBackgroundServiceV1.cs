namespace CodeLab.OutboxPattern.OutboxProcessing.Outbox;

internal class OutboxBackgroundServiceV1(
    IServiceScopeFactory serviceScopeFactory,
    ILogger<OutboxBackgroundServiceV1> logger) : BackgroundService
{
    private const int OutboxProcessorFrequency = 5; //here the processor will run every 5 seconds

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        OutboxLoggers.LogStarting(logger);

        //here we have a cancellation token that will cancel the request after 1 minute
        using var cts = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cts.Token, stoppingToken);

        int totalProcessedMessages = 0;
        int iterationCount = 0;

        try
        {
            using var scope = serviceScopeFactory.CreateScope();
            var outboxProcessor = scope.ServiceProvider.GetRequiredService<OutboxProcessor>();

            while (!linkedCts.IsCancellationRequested)
            {
                iterationCount++;
                OutboxLoggers.LogStartingIteration(logger, iterationCount);

                int processedMessages = await outboxProcessor.Execute(linkedCts.Token);
                totalProcessedMessages += processedMessages;

                OutboxLoggers.LogIterationCompleted(logger, iterationCount, processedMessages, totalProcessedMessages);

                // Simulate running Outbox processing every N seconds
                await Task.Delay(TimeSpan.FromSeconds(OutboxProcessorFrequency), linkedCts.Token);
            }
        }
        catch (OperationCanceledException)
        {
            OutboxLoggers.LogOperationCancelled(logger);
        }
        catch (Exception ex)
        {
            OutboxLoggers.LogError(logger, ex);
        }
        finally
        {
            OutboxLoggers.LogFinished(logger, iterationCount, totalProcessedMessages);
        }
    }
}