using AnyProtocol.Abstraction;
using AnyProtocol.Authorization.Abstraction;
using AnyProtocol.Serializer.Abstraction;
using AnyProtocol.Serializer.Abstraction.Exceptions;

namespace AnyProtocol;

/// <summary>
/// Turns a received request into the message the handler sees: the caller is authorized first, so
/// that a caller without permission cannot make the server load or read a body. It runs behind the
/// observability filters, which therefore see its failures, and before every application filter.
/// </summary>
internal sealed class InboundPreparationFilter(
    IMessageSerializer serializer,
    LargePayloadMaterializer payloadMaterializer) : IMessageFilter
{
    public async ValueTask InvokeAsync(IMessageContext context, MessageFilterDelegate next)
    {
        var runtime = (MessageContext)context;
        var method = runtime.Method ??
                     throw new InvalidOperationException("Contract method was not initialized.");
        await AuthorizeAsync(runtime, method).ConfigureAwait(false);

        var envelope = await payloadMaterializer.MaterializeAsync(
                new TransportEnvelope(runtime.Headers, runtime.Body),
                runtime.CancellationToken)
            .ConfigureAwait(false);
        runtime.Body = envelope.Body;
        runtime.Message = method.RequestType == typeof(EmptyRequest)
            ? EmptyRequest.Instance
            : await serializer.DeserializeAsync(method.RequestType, envelope.Body, runtime.CancellationToken)
                  .ConfigureAwait(false) ??
              throw new SerializationFailedException(
                  $"Request body for '{method.ContractName}.{method.MethodName}' was null.");

        await next(context).ConfigureAwait(false);
    }

    private static async ValueTask AuthorizeAsync(MessageContext context, ContractMethodDescriptor method)
    {
        if (method.RequiredPermissions.Count == 0)
        {
            return;
        }

        var provider = MessageContextRuntime.Get(context).Services?.Resolve<IAuthorizationProvider>() ??
                       throw new AnyProtocolFaultException(
                           new FaultMessage(
                               "authorization_unavailable",
                               "No authorization provider is registered."));
        var protocol = context.Items[DiagnosticContext.TransportNameKey] as string ?? "unknown";
        var authorization = new AuthorizationContext(
            method.RequiredPermissions,
            context.Headers,
            method,
            protocol);
        if (!await provider.CheckPermissionsAsync(authorization, context.CancellationToken)
                .ConfigureAwait(false))
        {
            throw new AnyProtocolFaultException(
                new FaultMessage("permission_denied", "Required permissions were not granted."));
        }
    }
}
