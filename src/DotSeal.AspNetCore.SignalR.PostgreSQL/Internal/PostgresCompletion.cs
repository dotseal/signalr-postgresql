// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using System.Buffers;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;

internal readonly struct PostgresCompletion
{
    public ReadOnlySequence<byte> CompletionMessage { get; }

    public string ProtocolName { get; }

    public PostgresCompletion(string protocolName, ReadOnlySequence<byte> completionMessage)
    {
        ProtocolName = protocolName;
        CompletionMessage = completionMessage;
    }
}
