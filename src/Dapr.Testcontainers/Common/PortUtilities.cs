// ------------------------------------------------------------------------
// Copyright 2025 The Dapr Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//     http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//  ------------------------------------------------------------------------

using System;
using System.Net;
using System.Net.Sockets;
using System.Threading;

namespace Dapr.Testcontainers.Common;

/// <summary>
/// Provides port-related utilities.
/// </summary>
public static class PortUtilities
{
    // Docker and the OS assign ports from the ephemeral range, which starts at 32768 on Linux and at 49152 on
    // Windows and macOS. A port from that range can go to a container or to an outgoing connection before the
    // caller binds it. Use a range below it, so that only another caller of this method competes for the port.
    internal const int FirstPort = 20000;
    internal const int PortCount = 10000;

    // Start at a random offset, so that test processes on the same host do not try the same ports.
    private static int _nextOffset = Random.Shared.Next(PortCount);

    /// <summary>
    /// Gets an available TCP port. This is a best-effort snapshot
    /// and does not reserve the port for later use.
    /// </summary>
    /// <remarks>
    /// The port is outside the ephemeral range, and the method does not return the same port again
    /// until it has tried all the other ports.
    /// </remarks>
    /// <returns>The available port number.</returns>
    public static int GetAvailablePort()
    {
        for (var attempt = 0; attempt < PortCount; attempt++)
        {
            var offset = (int)((uint)Interlocked.Increment(ref _nextOffset) % PortCount);
            var port = FirstPort + offset;
            if (CanBind(port))
            {
                return port;
            }
        }

        throw new InvalidOperationException(
            $"No TCP port is available between {FirstPort} and {FirstPort + PortCount - 1}.");
    }

    private static bool CanBind(int port)
    {
        try
        {
            using var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            socket.ExclusiveAddressUse = true;
            socket.Bind(new IPEndPoint(IPAddress.Any, port));
            return true;
        }
        catch (SocketException)
        {
            return false;
        }
    }
}
