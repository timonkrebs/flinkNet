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
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Core.Fs;

/// <summary>Tests for the <see cref="CloseableRegistry"/>.</summary>
public class CloseableRegistryTest : AbstractAutoCloseableRegistryTest<IDisposable>
{
    protected override AbstractAutoCloseableRegistry<IDisposable> CreateRegistry() =>
        new CloseableRegistry();

    protected override IDisposable Wrap(IDisposable closeable) => closeable;

    protected override void CreateAndRegisterStream(
        AbstractAutoCloseableRegistry<IDisposable> registry, StreamCounter unclosedStreams) =>
        registry.RegisterCloseable(new TestStream(unclosedStreams));

    [Fact]
    public void TestUnregisterAndCloseAll()
    {
        using var closeableRegistry = new CloseableRegistry();
        List<TestCloseable> registered = Enumerable.Range(0, 5).Select(_ => new TestCloseable()).ToList();
        UnregisterAndCloseAll(registered, closeableRegistry);

        // Add some that fail with the messages 1 to 5
        for (int i = 1; i <= 5; i++)
        {
            string message = i.ToString();
            registered.Add(new TestCloseable(() => throw new IOException(message)));
        }
        var e = Assert.Throws<AggregateException>(
            () => UnregisterAndCloseAll(registered, closeableRegistry));
        Assert.Equal(["1", "2", "3", "4", "5"], e.InnerExceptions.Select(inner => inner.Message));
        Assert.All(e.InnerExceptions, inner => Assert.IsType<IOException>(inner));

        // Check that an unregistered object isn't closed.
        var unregistered = new TestCloseable();
        closeableRegistry.UnregisterAndCloseAll(unregistered);
        Assert.Equal(0, unregistered.CallsToClose);

        static void UnregisterAndCloseAll(List<TestCloseable> registered, CloseableRegistry closeableRegistry)
        {
            int[] callsBefore = registered.Select(closeable => closeable.CallsToClose).ToArray();
            registered.ForEach(closeableRegistry.RegisterCloseable);
            try
            {
                closeableRegistry.UnregisterAndCloseAll([.. registered, null]);
            }
            finally
            {
                Assert.Equal(
                    callsBefore.Select(calls => calls + 1),
                    registered.Select(closeable => closeable.CallsToClose));
                Assert.Equal(0, closeableRegistry.NumberOfRegisteredCloseables);
            }
        }
    }

    /// <summary>A single exception is thrown as it is, whatever its type. PORT NOTE: Java leaves the
    /// remaining objects open after an exception that is not an <see cref="IOException"/>.</summary>
    [Fact]
    public void TestUnregisterAndCloseAllWithOneException()
    {
        using var closeableRegistry = new CloseableRegistry();
        var exception = new InvalidOperationException();
        var failing = new TestCloseable(() => throw exception);
        var last = new TestCloseable();
        closeableRegistry.RegisterCloseable(failing);
        closeableRegistry.RegisterCloseable(last);

        Assert.Same(
            exception,
            Assert.Throws<InvalidOperationException>(
                () => closeableRegistry.UnregisterAndCloseAll(failing, last)));

        Assert.Equal(1, last.CallsToClose);
    }

    /// <summary>There is no Java counterpart.</summary>
    [Fact]
    public void TestCloseInReverseOrder()
    {
        var closed = new List<string>();
        var closeableRegistry = new CloseableRegistry();
        IDisposable first = Create("first");
        IDisposable removed = Create("removed");
        closeableRegistry.RegisterCloseable(first);
        closeableRegistry.RegisterCloseable(removed);
        closeableRegistry.RegisterCloseable(Create("second"));
        closeableRegistry.UnregisterCloseable(removed);
        closeableRegistry.RegisterCloseable(Create("third"));
        closeableRegistry.RegisterCloseable(first);

        // the exceptions are ignored
        closeableRegistry.Dispose();

        Assert.Equal(["third", "second", "first"], closed);

        IDisposable Create(string name) => new TestCloseable(() =>
        {
            closed.Add(name);
            throw new InvalidOperationException(name);
        });
    }

    /// <summary>There is no Java counterpart.</summary>
    [Fact]
    public void TestRegisterCloseableTemporarily()
    {
        AssertUnregistered(new CloseableRegistry());
        AssertUnregistered(new OtherRegistry());

        var closed = new CloseableRegistry();
        closed.Dispose();
        var testCloseable = new TestCloseable();
        Assert.Throws<IOException>(() => closed.RegisterCloseableTemporarily(testCloseable));
        Assert.Equal(1, testCloseable.CallsToClose);

        static void AssertUnregistered(ICloseableRegistry closeableRegistry)
        {
            var testCloseable = new TestCloseable();
            using (closeableRegistry.RegisterCloseableTemporarily(testCloseable))
            {
                Assert.True(closeableRegistry.UnregisterCloseable(testCloseable));
                closeableRegistry.RegisterCloseable(testCloseable);
            }

            Assert.False(closeableRegistry.UnregisterCloseable(testCloseable));
            closeableRegistry.Dispose();
            Assert.Equal(0, testCloseable.CallsToClose);
        }
    }

    /// <summary>There is no Java counterpart.</summary>
    [Fact]
    public void TestNoOp()
    {
        var testCloseable = new TestCloseable();

        ICloseableRegistry.NoOp.Dispose();
        ICloseableRegistry.NoOp.RegisterCloseable(testCloseable);
        ICloseableRegistry.NoOp.RegisterCloseableTemporarily(testCloseable).Dispose();
        ICloseableRegistry.NoOp.Dispose();

        Assert.False(ICloseableRegistry.NoOp.IsClosed);
        Assert.False(ICloseableRegistry.NoOp.UnregisterCloseable(testCloseable));
        Assert.Equal(0, testCloseable.CallsToClose);
    }

    /// <summary>Uses the default method of the interface.</summary>
    private sealed class OtherRegistry : ICloseableRegistry
    {
        private readonly HashSet<IDisposable?> _registered = [];

        public bool IsClosed => false;

        public void RegisterCloseable(IDisposable? closeable) => _registered.Add(closeable);

        public bool UnregisterCloseable(IDisposable? closeable) => _registered.Remove(closeable);

        public void Dispose()
        {
        }
    }
}
