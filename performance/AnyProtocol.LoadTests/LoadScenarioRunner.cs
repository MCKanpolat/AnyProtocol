using System.Diagnostics;

namespace AnyProtocol.LoadTests;

public sealed class LoadScenarioRunner
{
    public async Task<ScenarioResult> RunAsync(
        LoadTestOptions options,
        ILoadTransportFactory factory,
        CancellationToken cancellationToken = default)
    {
        options.Validate();
        await using var transport = await factory.CreateAsync(cancellationToken);
        await using var workload = options.Scenario.StartsWith(BusWorkload.ScenarioPrefix, StringComparison.Ordinal)
            ? await BusWorkload.CreateAsync(options, transport, cancellationToken)
            : await TransportWorkload.CreateAsync(options, transport, cancellationToken);
        await workload.ExecuteAsync(cancellationToken);
        for (var index = 0; index < options.WarmupOperations; index++)
        {
            await workload.ExecuteAsync(cancellationToken);
        }

        var recorder = new LatencyRecorder();
        var errors = 0;
        var timeouts = 0;
        var nextOperation = -1;
        var start = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allocatedBefore = GC.GetTotalAllocatedBytes(precise: true);
        var collectionsBefore = Enumerable.Range(0, 3).Select(GC.CollectionCount).ToArray();
        var stopwatch = Stopwatch.StartNew();
        var workers = Enumerable.Range(0, options.Concurrency).Select(async _ =>
        {
            await start.Task.WaitAsync(cancellationToken);
            while (true)
            {
                var operation = Interlocked.Increment(ref nextOperation);
                if (operation >= options.Operations)
                {
                    return;
                }

                var started = Stopwatch.GetTimestamp();
                try
                {
                    await workload.ExecuteAsync(cancellationToken);
                    recorder.Record(Stopwatch.GetElapsedTime(started));
                }
                catch (TimeoutException)
                {
                    Interlocked.Increment(ref timeouts);
                }
                catch
                {
                    Interlocked.Increment(ref errors);
                }
            }
        }).ToArray();
        start.TrySetResult();
        await Task.WhenAll(workers);
        stopwatch.Stop();
        var allocated = GC.GetTotalAllocatedBytes(precise: true) - allocatedBefore;
        var collections = Enumerable.Range(0, 3)
            .Select(generation => GC.CollectionCount(generation) - collectionsBefore[generation])
            .ToArray();
        var completed = options.Operations - errors - timeouts;
        var statistics = completed == 0
            ? new LatencyStatistics(0, 0, 0, 0)
            : recorder.Complete(completed, stopwatch.Elapsed);
        return new ScenarioResult(
            factory.Name,
            options.Scenario,
            options.PayloadBytes,
            options.Concurrency,
            options.Operations,
            statistics.OperationsPerSecond,
            statistics.P50Milliseconds,
            statistics.P95Milliseconds,
            statistics.P99Milliseconds,
            allocated,
            collections[0],
            collections[1],
            collections[2],
            errors,
            timeouts);
    }

    internal static byte[] CreatePayload(int size)
    {
        var payload = new byte[size];
        for (var index = 0; index < payload.Length; index++)
        {
            payload[index] = (byte)(index % 251);
        }

        return payload;
    }
}
