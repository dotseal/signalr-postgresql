// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;

internal interface IPostgresFeature
{
    HashSet<string> Groups { get; }
    bool IsDisconnected { get; set; }
}
