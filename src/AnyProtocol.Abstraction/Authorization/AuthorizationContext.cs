using AnyProtocol.Abstraction;

namespace AnyProtocol.Authorization.Abstraction;

/// <summary>What is known about a call before its body is read.</summary>
/// <param name="Permissions">The permissions the operation requires.</param>
/// <param name="Headers">The message metadata, including the caller's credential.</param>
/// <param name="Method">The operation being called.</param>
/// <param name="Protocol">The protocol the call arrived on.</param>
public sealed record AuthorizationContext(
    IReadOnlyCollection<string> Permissions,
    IMessageHeaders Headers,
    ContractMethodDescriptor Method,
    string Protocol);
