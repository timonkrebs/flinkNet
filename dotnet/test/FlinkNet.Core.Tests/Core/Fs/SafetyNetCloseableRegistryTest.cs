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

using System.Runtime.CompilerServices;
using FlinkNet.Core.Fs;
using FlinkNet.Tests.TestUtils.Logging;
using FlinkNet.Util;
using Microsoft.Extensions.Logging;
using Xunit;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Tests.Core.Fs;

/// <summary>Tests for the <see cref="SafetyNetCloseableRegistry"/>. PORT NOTE: Java also tests the thread
/// that closes unreachable resources, which does not exist in .NET.</summary>
public class SafetyNetCloseableRegistryTest
    : AbstractAutoCloseableRegistryTest<IWrappingProxyCloseable<IDisposable>>
{
    protected override AbstractAutoCloseableRegistry<IWrappingProxyCloseable<IDisposable>> CreateRegistry() =>
        new SafetyNetCloseableRegistry();

    protected override bool RegistersEqualObjects => true;

    protected override IWrappingProxyCloseable<IDisposable> Wrap(IDisposable closeable) =>
        new TestProxy(closeable);

    [MethodImpl(MethodImplOptions.NoInlining)]
    protected override void CreateAndRegisterStream(
        AbstractAutoCloseableRegistry<IWrappingProxyCloseable<IDisposable>> registry,
        StreamCounter unclosedStreams) =>
        // this method automatically registers the stream with the given registry, the reference dies here
        ClosingFSDataInputStream.WrapSafe(
            new TestStream(unclosedStreams), (SafetyNetCloseableRegistry)registry);

    /// <summary>PORT NOTE: a thread inherits the safety net of the one that starts it. In Java, it has none
    /// at first.</summary>
    [Fact]
    public void TestCorrectScopesForSafetyNet()
    {
        DirectoryInfo directory = Directory.CreateTempSubdirectory("flinknet-safety-net-test");
        try
        {
            RunInThread(() =>
            {
                // ensure no safety net in place
                Assert.IsNotType<SafetyNetWrapperFileSystem>(FileSystem.GetLocalFileSystem());

                FileSystemSafetyNet.InitializeSafetyNetForThread();

                // ensure safety net is in place now
                FileSystem fs1 = FileSystem.GetLocalFileSystem();
                Assert.IsType<SafetyNetWrapperFileSystem>(fs1);

                using FSDataOutputStream stream = fs1.Create(
                    Path.FromLocalFile(new FileInfo(System.IO.Path.Combine(directory.FullName, "test_file"))),
                    FileSystem.WriteMode.NoOverwrite);

                RunInThread(() =>
                {
                    Assert.IsType<SafetyNetWrapperFileSystem>(FileSystem.GetLocalFileSystem());

                    // ensure we can bring another safety net in place
                    FileSystemSafetyNet.InitializeSafetyNetForThread();
                    Assert.IsType<SafetyNetWrapperFileSystem>(FileSystem.GetLocalFileSystem());

                    // and that we can remove it again
                    FileSystemSafetyNet.CloseSafetyNetAndGuardedResourcesForThread();
                });

                // ensure stream is still open and was never closed by any interferences
                stream.WriteByte(42);
                FileSystemSafetyNet.CloseSafetyNetAndGuardedResourcesForThread();

                // ensure leaking stream was closed
                Assert.Throws<ObjectDisposedException>(() => stream.WriteByte(43));

                // ensure safety net was removed
                Assert.IsNotType<SafetyNetWrapperFileSystem>(FileSystem.GetLocalFileSystem());
            });
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    /// <summary>Unreachable streams are closed while the registry is still open.</summary>
    [Fact]
    public void TestSafetyNetClose()
    {
        using AbstractAutoCloseableRegistry<IWrappingProxyCloseable<IDisposable>> closeableRegistry =
            CreateRegistry();

        JoinThreads(StartThreads(closeableRegistry, streamsPerThread: 20));
        CollectUntil(() => closeableRegistry.NumberOfRegisteredCloseables == 0);

        AssertAllStreamsAreClosed();
        Assert.False(closeableRegistry.IsClosed);
    }

    /// <summary>There is no Java counterpart.</summary>
    [Fact]
    public void TestLogMessages()
    {
        using var logger = new LoggerAuditing(typeof(SafetyNetCloseableRegistry), LogLevel.Debug);
        using var closeableRegistry = new SafetyNetCloseableRegistry();
        var closedRegistry = new SafetyNetCloseableRegistry();
        var unclosed = new TestCloseable();
        var failing = new TestCloseable(() => throw new IOException("failing"));
        var closed = new TestCloseable();
        var closedWithRegistry = new TestCloseable();
        string id = Guid.NewGuid().ToString();

        CreateStreams();
        closedRegistry.Dispose();
        CollectUntil(() => MessagesOfTest().Count == 3);

        Assert.Equal(
            [
                (LogLevel.Debug, "Error while closing resource via safety-net", "failing"),
                (LogLevel.Warning, Message("failing"), null),
                (LogLevel.Warning, Message("unclosed"), null),
            ],
            MessagesOfTest());
        // each stream is only closed once
        Assert.All(
            new[] { unclosed, failing, closed, closedWithRegistry },
            closeable => Assert.Equal(1, closeable.CallsToClose));

        [MethodImpl(MethodImplOptions.NoInlining)]
        void CreateStreams()
        {
            CreateStream(unclosed, "unclosed", closeableRegistry);
            CreateStream(failing, "failing", closeableRegistry);
            CreateStream(closed, "closed", closeableRegistry).Dispose();
            CreateStream(closedWithRegistry, "closed with registry", closedRegistry);
        }

        ClosingFSDataOutputStream CreateStream(
            TestCloseable closeable, string name, SafetyNetCloseableRegistry registry) =>
            ClosingFSDataOutputStream.WrapSafe(new TestOutputStream(closeable), registry, name + " " + id);

        List<(LogLevel, string, string?)> MessagesOfTest() => logger.Events
            .Where(logEvent => logEvent.Message.Contains(id) || logEvent.Exception?.Message == "failing")
            .Select(logEvent => (logEvent.Level, logEvent.Message, logEvent.Exception?.Message))
            .Order()
            .ToList();

        string Message(string name) =>
            $"Closing unclosed resource via safety-net: ClosingFSDataOutputStream(test stream) : {name} {id}";
    }

    /// <summary>There is no Java counterpart. The innermost object is registered and closed.</summary>
    [Fact]
    public void TestNestedProxies()
    {
        var closeableRegistry = new SafetyNetCloseableRegistry();
        var closeable = new TestCloseable();
        var inner = new TestProxy(closeable);
        var outer = new TestProxy(inner);

        closeableRegistry.RegisterCloseable(outer);
        Assert.True(closeableRegistry.IsCloseableRegistered(closeable));
        Assert.False(closeableRegistry.IsCloseableRegistered(inner));
        Assert.True(closeableRegistry.UnregisterCloseable(inner));

        closeableRegistry.RegisterCloseable(outer);
        closeableRegistry.Dispose();
        Assert.Equal(1, closeable.CallsToClose);
    }

    /// <summary>There is no Java counterpart. Without a registry, an exception in the finalizer would end the
    /// process.</summary>
    [Fact]
    public void TestStreamWithoutRegistry()
    {
        using var closeableRegistry = new SafetyNetCloseableRegistry();
        var input = new TestStream(new StreamCounter());
        var output = new TestOutputStream(new TestCloseable());

        Assert.Throws<ArgumentNullException>(
            () => ClosingFSDataInputStream.WrapSafe(null!, closeableRegistry));
        Assert.Throws<ArgumentNullException>(() => ClosingFSDataInputStream.WrapSafe(input, null!));
        Assert.Throws<ArgumentNullException>(
            () => ClosingFSDataInputStream.WrapSafe(input, closeableRegistry, null!));
        Assert.Throws<ArgumentNullException>(
            () => ClosingFSDataOutputStream.WrapSafe(null!, closeableRegistry));
        Assert.Throws<ArgumentNullException>(() => ClosingFSDataOutputStream.WrapSafe(output, null!));
        Assert.Throws<ArgumentNullException>(
            () => ClosingFSDataOutputStream.WrapSafe(output, closeableRegistry, null!));

        Assert.Equal(0, closeableRegistry.NumberOfRegisteredCloseables);
        GC.Collect();
        GC.WaitForPendingFinalizers();
    }

    private static void RunInThread(Action action)
    {
        Exception? exception = null;
        var thread = new Thread(() => exception = Record.Exception(action));
        thread.Start();
        thread.Join();
        Assert.Null(exception);
    }

    private static void CollectUntil(Func<bool> condition)
    {
        for (int i = 0; i < 200 && !condition(); i++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            Thread.Sleep(5);
        }
        Assert.True(condition());
    }

    private sealed class TestProxy(IDisposable closeable) : IWrappingProxyCloseable<IDisposable>
    {
        public IDisposable WrappedDelegate => closeable;

        public void Dispose() => closeable.Dispose();
    }

    private sealed class TestOutputStream(TestCloseable closeable) : FSDataOutputStream
    {
        public override bool CanRead => false;

        public override bool CanSeek => false;

        public override bool CanWrite => true;

        public override long Length => 0;

        public override long Position { get; set; }

        public override long GetPos() => 0;

        public override void Sync()
        {
        }

        public override void Flush()
        {
        }

        public override int Read(byte[] buffer, int offset, int count) => 0;

        public override long Seek(long offset, SeekOrigin origin) => 0;

        public override void SetLength(long value)
        {
        }

        public override void Write(byte[] buffer, int offset, int count)
        {
        }

        public override string ToString() => "test stream";

        protected override void Dispose(bool disposing) => closeable.Dispose();
    }
}
