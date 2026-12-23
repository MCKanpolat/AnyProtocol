using System.Net;
using System.Text;
using AnyProtocol.Abstraction;
using AnyProtocol.Authorization.Abstraction;
using AnyProtocol.Configuration;
using AnyProtocol.Conformance;
using AnyProtocol.DependencyInjection.Microsoft;
using AnyProtocol.Storage.Abstraction;
using AnyProtocol.Protocol.Rest.AspNetCore;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace AnyProtocol.Protocol.Rest.Tests;

public sealed class RestAuthorizationTests
{
    [Fact]
    public async Task Request_without_a_valid_token_is_rejected_before_its_body_is_read()
    {
        using var serializer = new CountingSerializer();
        await using var app = await StartAsync(serializer);
        var client = app.GetTestClient();

        var denied = await client.SendAsync(Call(app, "forged-token"));

        Assert.Contains("permission_denied", await denied.Content.ReadAsStringAsync());
        Assert.Equal(0, serializer.RequestReads);

        var allowed = await client.SendAsync(Call(app, TokenAuthorizationProvider.ValidToken));

        Assert.Equal(HttpStatusCode.OK, allowed.StatusCode);
        Assert.Equal(1, serializer.RequestReads);
    }

    [Fact]
    public async Task Stored_payload_reference_is_rejected_while_offload_is_disabled()
    {
        using var serializer = new CountingSerializer();
        await using var app = await StartAsync(serializer);
        var request = Call(app, TokenAuthorizationProvider.ValidToken);
        request.Headers.Add(HeaderNames.PayloadMode, "stored");
        request.Headers.Add(HeaderNames.PayloadStore, "large-payloads");
        request.Headers.Add(HeaderNames.PayloadKey, "someone-elses-key");
        request.Headers.Add(HeaderNames.PayloadSha256, new string('0', 64));
        request.Headers.Add(HeaderNames.PayloadLength, "1");
        request.Headers.Add(HeaderNames.PayloadExpiresAt, "2099-01-01T00:00:00Z");

        var response = await app.GetTestClient().SendAsync(request);

        Assert.Contains(
            LargePayloadFailureCodes.StoreNotConfigured,
            await response.Content.ReadAsStringAsync());
        Assert.Equal(0, serializer.RequestReads);
    }

    private static HttpRequestMessage Call(WebApplication app, string token)
    {
        var channel = app.Services.GetRequiredService<RuntimePlan>().ServerRoutes[0].Method.Channel;
        var request = new HttpRequestMessage(HttpMethod.Post, $"/anyprotocol/{channel}")
        {
            Content = new StringContent("""{"Id":"call"}""", Encoding.UTF8, "application/json")
        };
        request.Headers.Add(HeaderNames.AuthToken, token);
        return request;
    }

    private static async Task<WebApplication> StartAsync(CountingSerializer serializer)
    {
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseTestServer();
        builder.Services.AddSingleton<IAuthorizationProvider, TokenAuthorizationProvider>();
        builder.Services.AddAnyProtocol(link => link
            .UseSerializer(serializer)
            .AddRestServer()
            .AddServer<IProtectedBusService, ProtectedBusService>(options => options.UseTransport("rest")));
        builder.Services.AddAnyProtocolRest();
        var app = builder.Build();
        app.MapAnyProtocol();
        await app.StartAsync();
        return app;
    }
}
