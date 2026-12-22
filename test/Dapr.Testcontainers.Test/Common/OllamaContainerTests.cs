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

using System.Text;
using Dapr.Testcontainers.Containers;

namespace Dapr.Testcontainers.Test.Common;

public sealed class OllamaContainerTests
{
    [Fact]
    public async Task ReadPullProgressAsync_CompletesWhenThePullSucceeds()
    {
        using var stream = ToStream("{\"status\":\"pulling manifest\"}\n{\"status\":\"success\"}\n");

        await OllamaContainer.ReadPullProgressAsync(stream, "model", TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task ReadPullProgressAsync_ThrowsWhenTheStreamReportsAnError()
    {
        using var stream = ToStream("{\"status\":\"pulling manifest\"}\n{\"error\":\"registry unavailable\"}\n");

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            OllamaContainer.ReadPullProgressAsync(stream, "model", TestContext.Current.CancellationToken));

        Assert.Contains("registry unavailable", exception.Message);
    }

    private static MemoryStream ToStream(string text) => new(Encoding.UTF8.GetBytes(text));
}
