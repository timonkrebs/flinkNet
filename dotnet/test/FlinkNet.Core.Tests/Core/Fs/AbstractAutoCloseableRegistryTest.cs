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

/// <summary>Tests for the <see cref="AbstractAutoCloseableRegistry{TCloseable}"/>.</summary>
public abstract class AbstractAutoCloseableRegistryTest<TCloseable>
    where TCloseable : class, IDisposable
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

    private StreamCounter _unclosedStreams = new();

    protected abstract AbstractAutoCloseableRegistry<TCloseable> CreateRegistry();

    /// <summary>Whether two different objects that are equal can both be registered.</summary>
    protected virtual bool RegistersEqualObjects => false;

    /// <summary>Returns the object that has to be registered to close the given one.</summary>
    protected abstract TCloseable Wrap(IDisposable closeable);

    /// <summary>Creates and registers a stream that nobody else refers to.</summary>
    protected abstract void CreateAndRegisterStream(
        AbstractAutoCloseableRegistry<TCloseable> registry, StreamCounter unclosedStreams);

    [Fact]
    public void TestClose()
    {
        AbstractAutoCloseableRegistry<TCloseable> closeableRegistry = CreateRegistry();
        Thread[] streamOpenThreads = StartThreads(closeableRegistry, int.MaxValue);

        for (int i = 0; i < 5; i++)
        {
            GC.Collect();
            Thread.Sleep(5);
        }

        closeableRegistry.Dispose();
        JoinThreads(streamOpenThreads);

        AssertAllStreamsAreClosed();
        Assert.True(closeableRegistry.IsClosed);
        Assert.Equal(0, closeableRegistry.NumberOfRegisteredCloseables);

        var testCloseable = new TestCloseable();
        var e = Assert.Throws<IOException>(
            () => closeableRegistry.RegisterCloseable(Wrap(testCloseable)));

        Assert.Equal(
            "Cannot register Closeable, registry is already closed. Closing argument.", e.Message);
        Assert.Equal(1, testCloseable.CallsToClose);
        Assert.Equal(0, closeableRegistry.NumberOfRegisteredCloseables);
    }

    [Fact]
    public void TestNonBlockingClose()
    {
        AbstractAutoCloseableRegistry<TCloseable> closeableRegistry = CreateRegistry();
        using var closeCalled = new ManualResetEventSlim();
        using var blockClose = new ManualResetEventSlim();
        closeableRegistry.RegisterCloseable(Wrap(new TestCloseable(() =>
        {
            closeCalled.Set();
            blockClose.Wait(Timeout);
        })));
        Assert.Equal(1, closeableRegistry.NumberOfRegisteredCloseables);

        var closer = new Thread(closeableRegistry.Dispose);
        closer.Start();
        Assert.True(closeCalled.Wait(Timeout));

        var testCloseable = new TestCloseable();
        Assert.Throws<IOException>(() => closeableRegistry.RegisterCloseable(Wrap(testCloseable)));

        blockClose.Set();
        Assert.True(closer.Join(Timeout));
        Assert.Equal(1, testCloseable.CallsToClose);
        Assert.Equal(0, closeableRegistry.NumberOfRegisteredCloseables);
    }

    /// <summary>There is no Java counterpart.</summary>
    [Fact]
    public void TestRegisterAndUnregister()
    {
        AbstractAutoCloseableRegistry<TCloseable> closeableRegistry = CreateRegistry();
        var testCloseable = new TestCloseable();
        TCloseable registered = Wrap(testCloseable);

        closeableRegistry.RegisterCloseable(null);
        Assert.Equal(0, closeableRegistry.NumberOfRegisteredCloseables);
        Assert.False(closeableRegistry.UnregisterCloseable(null));
        Assert.False(closeableRegistry.UnregisterCloseable(registered));

        closeableRegistry.RegisterCloseable(registered);
        closeableRegistry.RegisterCloseable(registered);
        Assert.Equal(1, closeableRegistry.NumberOfRegisteredCloseables);
        Assert.True(closeableRegistry.IsCloseableRegistered(testCloseable));

        Assert.True(closeableRegistry.UnregisterCloseable(registered));
        Assert.False(closeableRegistry.UnregisterCloseable(registered));
        Assert.False(closeableRegistry.IsCloseableRegistered(testCloseable));

        closeableRegistry.RegisterCloseable(registered);
        Assert.False(closeableRegistry.IsClosed);
        closeableRegistry.Dispose();
        closeableRegistry.Dispose();

        Assert.Equal(1, testCloseable.CallsToClose);
        Assert.False(closeableRegistry.UnregisterCloseable(registered));
        closeableRegistry.RegisterCloseable(null);
    }

    /// <summary>There is no Java counterpart.</summary>
    [Fact]
    public void TestRegisterEqualObjects()
    {
        AbstractAutoCloseableRegistry<TCloseable> closeableRegistry = CreateRegistry();
        var first = new EqualCloseable();
        var second = new EqualCloseable();
        closeableRegistry.RegisterCloseable(Wrap(first));

        Assert.Equal(!RegistersEqualObjects, closeableRegistry.IsCloseableRegistered(second));
        closeableRegistry.RegisterCloseable(Wrap(second));

        Assert.Equal(RegistersEqualObjects ? 2 : 1, closeableRegistry.NumberOfRegisteredCloseables);
        Assert.True(closeableRegistry.UnregisterCloseable(Wrap(second)));
        Assert.Equal(RegistersEqualObjects, closeableRegistry.IsCloseableRegistered(first));
    }

    protected Thread[] StartThreads(
        AbstractAutoCloseableRegistry<TCloseable> closeableRegistry, int streamsPerThread)
    {
        _unclosedStreams = new StreamCounter();
        Thread[] threads = Enumerable.Range(0, 10)
            .Select(_ => new Thread(() =>
            {
                try
                {
                    for (int i = 0; i < streamsPerThread; i++)
                    {
                        CreateAndRegisterStream(closeableRegistry, _unclosedStreams);
                        Thread.Yield();
                    }
                }
                catch (IOException)
                {
                    // the registry is closed
                }
            }))
            .ToArray();
        Array.ForEach(threads, thread => thread.Start());
        return threads;
    }

    protected static void JoinThreads(Thread[] threads) =>
        Assert.All(threads, thread => Assert.True(thread.Join(Timeout)));

    protected void AssertAllStreamsAreClosed()
    {
        // the safety net closes unreachable streams in the background
        SpinWait.SpinUntil(() => _unclosedStreams.Unclosed == 0, Timeout);
        Assert.Equal(0, _unclosedStreams.Unclosed);
        Assert.NotEqual(0, _unclosedStreams.Opened);
    }

    /// <summary>Counts the streams that are not closed.</summary>
    protected sealed class StreamCounter
    {
        private int _opened;
        private int _closed;

        public int Opened => Volatile.Read(ref _opened);

        public int Unclosed => Volatile.Read(ref _opened) - Volatile.Read(ref _closed);

        public void Open() => Interlocked.Increment(ref _opened);

        public void Close() => Interlocked.Increment(ref _closed);
    }

    /// <summary>Testing stream which adds itself to a counter while not closed.</summary>
    protected sealed class TestStream : FSDataInputStream
    {
        private readonly StreamCounter _counter;

        public TestStream(StreamCounter counter)
        {
            _counter = counter;
            counter.Open();
        }

        public override bool CanRead => true;

        public override bool CanSeek => true;

        public override bool CanWrite => false;

        public override long Length => 0;

        public override long Position { get; set; }

        public override void Seek(long desired)
        {
        }

        public override long GetPos() => 0;

        public override int Read(byte[] buffer, int offset, int count) => 0;

        public override long Seek(long offset, SeekOrigin origin) => 0;

        public override void SetLength(long value)
        {
        }

        public override void Write(byte[] buffer, int offset, int count)
        {
        }

        public override void Flush()
        {
        }

        protected override void Dispose(bool disposing) => _counter.Close();
    }

    private sealed class EqualCloseable : IDisposable
    {
        public override bool Equals(object? obj) => obj is EqualCloseable;

        public override int GetHashCode() => 1;

        public void Dispose()
        {
        }
    }

    /// <summary>An <see cref="IDisposable"/> implementation that counts how often it was closed.</summary>
    protected sealed class TestCloseable(Action? close = null) : IDisposable
    {
        private int _callsToClose;

        public int CallsToClose => Volatile.Read(ref _callsToClose);

        public void Dispose()
        {
            Interlocked.Increment(ref _callsToClose);
            close?.Invoke();
        }
    }
}
