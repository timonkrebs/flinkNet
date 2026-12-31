/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

using FlinkNet.Core.Fs;
using FlinkNet.Runtime.State;
using Xunit;

namespace FlinkNet.Tests.Runtime.State;

/// <summary>Tests for the <see cref="CloseableBackendRegistration"/>. Not in Java.</summary>
public sealed class CloseableBackendRegistrationTest : IDisposable
{
    private readonly CloseableRegistry _registry = new();

    private readonly TestBackend _backend = new();

    public void Dispose() => _registry.Dispose();

    /// <summary>Only the thread of the task may dispose the backend, but another thread can close the
    /// registry.</summary>
    [Fact]
    public void TestRegistryClosesTheBackend()
    {
        _registry.RegisterBackend(_backend);
        Assert.Empty(_backend.Calls);

        _registry.Dispose();

        Assert.Equal(["Close"], _backend.Calls);
    }

    [Fact]
    public void TestUnregister()
    {
        _registry.RegisterBackend(_backend);

        Assert.False(_registry.UnregisterBackend(new TestBackend()));
        Assert.False(_registry.UnregisterBackend(null));
        Assert.True(_registry.UnregisterBackend(_backend));
        Assert.False(_registry.UnregisterBackend(_backend));

        _registry.Dispose();
        Assert.Empty(_backend.Calls);
    }

    [Fact]
    public void TestRegistryIsAlreadyClosed()
    {
        _registry.Dispose();

        Assert.Throws<IOException>(() => _registry.RegisterBackend(_backend));

        Assert.Equal(["Close"], _backend.Calls);
    }

    private sealed class TestBackend : ICloseableBackend
    {
        public List<string> Calls { get; } = [];

        public void Close() => Calls.Add("Close");

        public void Dispose() => Calls.Add("Dispose");
    }
}
