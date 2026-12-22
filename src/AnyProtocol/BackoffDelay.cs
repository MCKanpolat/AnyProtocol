namespace AnyProtocol;

/// <summary>Exponential backoff with jitter, shared by client retries and one-way delivery.</summary>
internal static class BackoffDelay
{
    public static TimeSpan Compute(int failedAttempt, TimeSpan initialDelay, TimeSpan maxDelay, double jitterFactor)
    {
        var exponential = initialDelay.TotalMilliseconds * Math.Pow(2, failedAttempt - 1);
        var capped = Math.Min(exponential, maxDelay.TotalMilliseconds);
        var jitter = 1 + (Random.Shared.NextDouble() * 2 - 1) * jitterFactor;
        return TimeSpan.FromMilliseconds(Math.Max(0, capped * jitter));
    }
}
