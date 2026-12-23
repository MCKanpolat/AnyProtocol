using AnyProtocol.Abstraction;

namespace AnyProtocol;

internal static class ObservabilityFilters
{
    /// <param name="filters">The application's filters.</param>
    /// <param name="preparation">A step that runs observed, ahead of the application's filters.</param>
    internal static IEnumerable<IMessageFilter> AddDefaults(
        IEnumerable<IMessageFilter>? filters,
        IMessageFilter? preparation = null)
    {
        var configured = (filters ?? []).ToArray();
        yield return new DiagnosticsFilter();
        yield return configured.OfType<TracingFilter>().FirstOrDefault() ?? new TracingFilter();
        if (preparation is not null)
        {
            yield return preparation;
        }

        foreach (var filter in configured.Where(static filter => filter is not TracingFilter))
        {
            yield return filter;
        }
    }
}
