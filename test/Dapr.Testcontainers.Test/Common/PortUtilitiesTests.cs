// ------------------------------------------------------------------------
// Copyright 2026 The Dapr Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//     http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
// ------------------------------------------------------------------------

using System.Net;
using System.Net.Sockets;
using Dapr.Testcontainers.Common;

namespace Dapr.Testcontainers.Test.Common;

public sealed class PortUtilitiesTests
{
    [Fact]
    public void GetAvailablePort_ReturnsDistinctPortsOutsideTheEphemeralRange()
    {
        var ports = Enumerable.Range(0, 200).Select(_ => PortUtilities.GetAvailablePort()).ToArray();

        Assert.All(ports, port => Assert.InRange(port, 20000, 29999));
        Assert.Equal(ports.Length, ports.Distinct().Count());
    }

    [Fact]
    public void GetAvailablePort_SkipsAPortThatIsInUse()
    {
        var port = PortUtilities.GetAvailablePort();
        var next = port == 29999 ? 20000 : port + 1;
        using var listener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        try
        {
            listener.Bind(new IPEndPoint(IPAddress.Any, next));
            listener.Listen();
        }
        catch (SocketException)
        {
            // Another process already uses the port, which is the same condition.
        }

        Assert.NotEqual(next, PortUtilities.GetAvailablePort());
    }
}
