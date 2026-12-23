using System.Net;
using System.Net.Http.Headers;
using System.Text;
using AnyProtocol.Abstraction;
using AnyProtocol.DependencyInjection.Microsoft;
using AnyProtocol.Serializer.TextJson;
using Microsoft.Extensions.DependencyInjection;
using Xunit;
using RestClientProtocol = AnyProtocol.Protocol.Rest.RestMessagingProtocol;

namespace AnyProtocol.Protocol.Rest.Tests;

public interface IRetriedRestService
{
    [Channel("rest/retried")]
    [Idempotent]
    ValueTask<RestOrderResponse> ReadAsync(RestOrderRequest request, CancellationToken cancellationToken);
}

public sealed class RestRetryTests
{
    [Theory]
    [InlineData(HttpStatusCode.RequestTimeout)]
    [InlineData(HttpStatusCode.TooManyRequests)]
    [InlineData(HttpStatusCode.BadGateway)]
    [InlineData(HttpStatusCode.ServiceUnavailable)]
    [InlineData(HttpStatusCode.GatewayTimeout)]
    public async Task Transient_status_is_retried(HttpStatusCode status)
    {
        var handler = new ScriptedHandler(_ => new HttpResponseMessage(status), Succeed);
        await using var provider = Create(handler);

        var response = await ReadAsync(provider);

        Assert.Equal("order-1", response.OrderId);
        Assert.Equal(2, handler.Calls);
    }

    [Fact]
    public async Task Connection_failure_is_retried()
    {
        var handler = new ScriptedHandler(
            _ => throw new HttpRequestException("connection refused"),
            Succeed);
        await using var provider = Create(handler);

        var response = await ReadAsync(provider);

        Assert.Equal("order-1", response.OrderId);
        Assert.Equal(2, handler.Calls);
    }

    [Fact]
    public async Task Server_error_is_not_retried()
    {
        var handler = new ScriptedHandler(
            _ => new HttpResponseMessage(HttpStatusCode.InternalServerError),
            Succeed);
        await using var provider = Create(handler);

        await Assert.ThrowsAsync<AnyProtocolFaultException>(() => ReadAsync(provider));

        Assert.Equal(1, handler.Calls);
    }

    [Fact]
    public async Task Retry_after_delays_the_next_attempt()
    {
        var handler = new ScriptedHandler(
            _ =>
            {
                var response = new HttpResponseMessage(HttpStatusCode.ServiceUnavailable);
                response.Headers.RetryAfter = new RetryConditionHeaderValue(TimeSpan.FromSeconds(1));
                return response;
            },
            Succeed);
        await using var provider = Create(handler);
        var started = System.Diagnostics.Stopwatch.StartNew();

        await ReadAsync(provider);

        Assert.True(started.Elapsed >= TimeSpan.FromMilliseconds(950), $"Retried after {started.Elapsed}.");
    }

    [Fact]
    public async Task Retry_after_beyond_the_time_budget_fails_at_once()
    {
        var handler = new ScriptedHandler(
            _ =>
            {
                var response = new HttpResponseMessage(HttpStatusCode.ServiceUnavailable);
                response.Headers.RetryAfter = new RetryConditionHeaderValue(TimeSpan.FromMinutes(5));
                return response;
            },
            Succeed);
        await using var provider = Create(handler);

        var exception = await Assert.ThrowsAsync<AnyProtocolFaultException>(
            () => ReadAsync(provider).WaitAsync(TimeSpan.FromSeconds(5)));

        Assert.Equal(TimeSpan.FromMinutes(5), exception.RetryAfter);
        Assert.Equal(1, handler.Calls);
    }

    private static Task<RestOrderResponse> ReadAsync(ServiceProvider provider)
        => provider.GetRequiredService<IRetriedRestService>()
            .ReadAsync(new RestOrderRequest("order-1"), CancellationToken.None)
            .AsTask();

    private static HttpResponseMessage Succeed(HttpRequestMessage request)
        => new(HttpStatusCode.OK)
        {
            Content = new StringContent("""{"OrderId":"order-1"}""", Encoding.UTF8, "application/json")
        };

    private static ServiceProvider Create(HttpMessageHandler handler)
    {
        var serializer = new TextJsonMessageSerializer();
        var client = new HttpClient(handler) { BaseAddress = new Uri("http://localhost") };
        var services = new ServiceCollection();
        services.AddAnyProtocol(link => link
            .UseSerializer(serializer)
            .AddTransport("rest", new RestClientProtocol(client, serializer))
            .AddClient<IRetriedRestService>(options => options.UseTransport("rest").WithRetry(2)));
        return services.BuildServiceProvider();
    }

    /// <summary>Answers each call with the next script step, repeating the last one.</summary>
    private sealed class ScriptedHandler(params Func<HttpRequestMessage, HttpResponseMessage>[] script)
        : HttpMessageHandler
    {
        private int _calls;

        public int Calls => Volatile.Read(ref _calls);

        protected override Task<HttpResponseMessage> SendAsync(
            HttpRequestMessage request,
            CancellationToken cancellationToken)
        {
            var call = Interlocked.Increment(ref _calls);
            return Task.FromResult(script[Math.Min(call, script.Length) - 1](request));
        }
    }
}
