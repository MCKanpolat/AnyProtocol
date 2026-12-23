namespace AnyProtocol.LoadTests;

/// <summary>A set-up scenario whose single operation is measured.</summary>
internal interface ILoadWorkload : IAsyncDisposable
{
    Task ExecuteAsync(CancellationToken cancellationToken);
}
