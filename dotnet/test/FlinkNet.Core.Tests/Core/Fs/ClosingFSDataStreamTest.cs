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
using Xunit;

namespace FlinkNet.Tests.Core.Fs;

/// <summary>
/// Tests for <see cref="ClosingFSDataInputStream"/>, <see cref="ClosingFSDataOutputStream"/> and the classes
/// they extend. There is no Java counterpart.
/// </summary>
public class ClosingFSDataStreamTest
{
    private static readonly byte[] Buffer = new byte[2];

    /// <summary>The methods that access the file, by the name under which the test streams record
    /// them.</summary>
    private static readonly Dictionary<string, Action<ClosingFSDataInputStream>> InputCalls = new()
    {
        ["Seek(long)"] = stream => stream.Seek(1L),
        ["GetPos"] = stream => Assert.Equal(1, stream.GetPos()),
        ["ReadByte"] = stream => Assert.Equal(2, stream.ReadByte()),
        ["Read"] = stream => Assert.Equal(1, stream.Read(Buffer, 0, 1)),
        ["Read(Span)"] = stream => Assert.Equal(2, stream.Read(Buffer.AsSpan())),
        ["ReadAsync"] = stream => Assert.Equal(1, stream.ReadAsync(Buffer, 0, 1, default).Result),
        ["ReadAsync(Memory)"] =
            stream => Assert.Equal(2, stream.ReadAsync(Buffer.AsMemory()).AsTask().Result),
        ["CopyTo"] = stream => stream.CopyTo(Stream.Null, 1),
        ["CopyToAsync"] = stream => stream.CopyToAsync(Stream.Null, 1, default).Wait(),
        ["Length"] = stream => Assert.Equal(3, stream.Length),
        ["get Position"] = stream => Assert.Equal(4, stream.Position),
        ["set Position"] = stream => stream.Position = 4,
        ["Seek"] = stream => Assert.Equal(5, stream.Seek(1, SeekOrigin.Begin)),
    };

    private static readonly Dictionary<string, Action<ClosingFSDataOutputStream>> OutputCalls = new()
    {
        ["GetPos"] = stream => Assert.Equal(1, stream.GetPos()),
        ["Flush"] = stream => stream.Flush(),
        ["FlushAsync"] = stream => stream.FlushAsync(default).Wait(),
        ["Sync"] = stream => stream.Sync(),
        ["WriteByte"] = stream => stream.WriteByte(1),
        ["Write"] = stream => stream.Write(Buffer, 0, 1),
        ["Write(Span)"] = stream => stream.Write(Buffer.AsSpan()),
        ["WriteAsync"] = stream => stream.WriteAsync(Buffer, 0, 1, default).Wait(),
        ["WriteAsync(Memory)"] = stream => stream.WriteAsync(Buffer.AsMemory()).AsTask().Wait(),
        ["Length"] = stream => Assert.Equal(3, stream.Length),
        ["get Position"] = stream => Assert.Equal(4, stream.Position),
        ["set Position"] = stream => stream.Position = 4,
        ["Seek"] = stream => Assert.Equal(5, stream.Seek(1, SeekOrigin.Begin)),
        ["SetLength"] = stream => stream.SetLength(1),
    };

    /// <summary>
    /// Every method calls that of the wrapped stream. Meanwhile, the garbage collector must not regard the
    /// stream as unreachable, or the safety net would close it during the call. That can only happen with
    /// optimized code, for example in a release build with <c>DOTNET_TieredCompilation=0</c>.
    /// </summary>
    [Fact]
    public void TestCalls()
    {
        using var registry = new SafetyNetCloseableRegistry();
        Assert.All(InputCalls, call =>
        {
            var wrapped = new TestInputStream();
            CallInput(call.Value, wrapped);
            Assert.Equal([call.Key], wrapped.Calls);
        });
        Assert.All(OutputCalls, call =>
        {
            var wrapped = new TestOutputStream();
            CallOutput(call.Value, wrapped);
            Assert.Equal([call.Key], wrapped.Calls);
        });

        [MethodImpl(MethodImplOptions.NoInlining)]
        void CallInput(Action<ClosingFSDataInputStream> call, TestInputStream wrapped)
        {
            var stream = ClosingFSDataInputStream.WrapSafe(wrapped, registry);
            wrapped.Calls.Stream = new WeakReference(stream);
            call(stream);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        void CallOutput(Action<ClosingFSDataOutputStream> call, TestOutputStream wrapped)
        {
            var stream = ClosingFSDataOutputStream.WrapSafe(wrapped, registry);
            wrapped.Calls.Stream = new WeakReference(stream);
            call(stream);
        }
    }

    [Fact]
    public void TestPropertiesAndUnsupportedMethods()
    {
        using var registry = new SafetyNetCloseableRegistry();
        using var input = ClosingFSDataInputStream.WrapSafe(new TestInputStream(), registry);
        using var output = ClosingFSDataOutputStream.WrapSafe(new TestOutputStream(), registry);

        Assert.Equal(
            (true, true, false, true), (input.CanRead, input.CanSeek, input.CanWrite, input.CanTimeout));
        Assert.Equal(
            (false, false, true, true), (output.CanRead, output.CanSeek, output.CanWrite, output.CanTimeout));

        input.ReadTimeout = 10;
        output.WriteTimeout = 20;
        Assert.Equal((10, 20), (input.ReadTimeout, output.WriteTimeout));
        Assert.Equal(10, ((TestInputStream)input.WrappedDelegate).ReadTimeout);
        Assert.Equal(20, ((TestOutputStream)output.WrappedDelegate).WriteTimeout);

        Assert.Throws<NotSupportedException>(() => input.Write(Buffer, 0, 1));
        Assert.Throws<NotSupportedException>(() => input.SetLength(1));
        Assert.Throws<NotSupportedException>(input.Flush);
        Assert.Throws<NotSupportedException>(() => output.Read(Buffer, 0, 1));
    }

    [Fact]
    public void TestClose()
    {
        using var registry = new SafetyNetCloseableRegistry();
        var wrappedInput = new TestInputStream();
        var wrappedOutput = new TestOutputStream();
        var input = ClosingFSDataInputStream.WrapSafe(wrappedInput, registry);
        var output = ClosingFSDataOutputStream.WrapSafe(wrappedOutput, registry);
        Assert.Equal((false, false), (input.IsClosed, output.IsClosed));
        Assert.Equal(2, registry.NumberOfRegisteredCloseables);

        input.Dispose();
        input.Dispose();
        output.Dispose();
        output.Dispose();

        Assert.Equal((true, true), (input.IsClosed, output.IsClosed));
        Assert.Equal((1, 1), (wrappedInput.Calls.CallsToClose, wrappedOutput.Calls.CallsToClose));
        Assert.Equal(0, registry.NumberOfRegisteredCloseables);
    }

    /// <summary>The stream is closed if there is nobody to guard it.</summary>
    [Fact]
    public void TestClosedRegistry()
    {
        var registry = new SafetyNetCloseableRegistry();
        registry.Dispose();
        var wrappedInput = new TestInputStream();
        var wrappedOutput = new TestOutputStream();

        Assert.Throws<IOException>(() => ClosingFSDataInputStream.WrapSafe(wrappedInput, registry));
        Assert.Throws<IOException>(() => ClosingFSDataOutputStream.WrapSafe(wrappedOutput, registry));

        Assert.Equal((1, 1), (wrappedInput.Calls.CallsToClose, wrappedOutput.Calls.CallsToClose));
    }

    [Fact]
    public void TestEquality()
    {
        using var registry = new SafetyNetCloseableRegistry();
        var wrappedInput = new TestInputStream();
        var wrappedOutput = new TestOutputStream();
        var input = ClosingFSDataInputStream.WrapSafe(wrappedInput, registry, "in");
        var output = ClosingFSDataOutputStream.WrapSafe(wrappedOutput, registry, "out");

        Assert.Equal(input, ClosingFSDataInputStream.WrapSafe(wrappedInput, registry));
        Assert.Equal(output, ClosingFSDataOutputStream.WrapSafe(wrappedOutput, registry));
        Assert.Equal(wrappedInput.GetHashCode(), input.GetHashCode());
        Assert.Equal(wrappedOutput.GetHashCode(), output.GetHashCode());
        Assert.NotEqual(input, ClosingFSDataInputStream.WrapSafe(new TestInputStream(), registry));
        Assert.NotEqual(output, ClosingFSDataOutputStream.WrapSafe(new TestOutputStream(), registry));
        Assert.False(input.Equals(wrappedInput));
        Assert.False(output.Equals(wrappedOutput));

        Assert.Equal("ClosingFSDataInputStream(input) : in", input.ToString());
        Assert.Equal("ClosingFSDataOutputStream(output) : out", output.ToString());
    }

    /// <summary>The recorded calls of a wrapped stream.</summary>
    private sealed class CallList : List<string>
    {
        private int _callsToClose;

        /// <summary>Counted separately, because the safety net can close a stream in the background as soon as
        /// nobody uses it any more.</summary>
        public int CallsToClose => Volatile.Read(ref _callsToClose);

        /// <summary>The stream that wraps the one that is called.</summary>
        public WeakReference? Stream { get; set; }

        public void Closed() => Interlocked.Increment(ref _callsToClose);

        public T Called<T>(string name, T result)
        {
            Add(name);
            if (Stream is not null)
            {
                GC.Collect();
                Assert.True(Stream.IsAlive, name + ": the stream is unreachable");
            }
            return result;
        }

        public async Task<T> CalledAsync<T>(string name, T result)
        {
            await Task.Delay(1).ConfigureAwait(false);
            return Called(name, result);
        }
    }

    private sealed class TestInputStream : FSDataInputStream
    {
        public CallList Calls { get; } = [];

        public override bool CanRead => true;

        public override bool CanSeek => true;

        public override bool CanWrite => false;

        public override bool CanTimeout => true;

        public override int ReadTimeout { get; set; }

        public override long Length => Calls.Called("Length", 3);

        public override long Position
        {
            get => Calls.Called("get Position", 4);
            set => Calls.Called("set Position", value);
        }

        public override void Seek(long desired) => Calls.Called("Seek(long)", desired);

        public override long GetPos() => Calls.Called("GetPos", 1);

        public override int ReadByte() => Calls.Called("ReadByte", 2);

        public override int Read(byte[] buffer, int offset, int count) => Calls.Called("Read", count);

        public override int Read(Span<byte> buffer) => Calls.Called("Read(Span)", buffer.Length);

        public override Task<int> ReadAsync(
            byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            Calls.CalledAsync("ReadAsync", count);

        public override ValueTask<int> ReadAsync(
            Memory<byte> buffer, CancellationToken cancellationToken = default) =>
            new(Calls.CalledAsync("ReadAsync(Memory)", buffer.Length));

        public override void CopyTo(Stream destination, int bufferSize) => Calls.Called("CopyTo", 0);

        public override Task CopyToAsync(
            Stream destination, int bufferSize, CancellationToken cancellationToken) =>
            Calls.CalledAsync("CopyToAsync", 0);

        public override long Seek(long offset, SeekOrigin origin) => Calls.Called("Seek", 5);

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        public override void Flush() => throw new NotSupportedException();

        public override string ToString() => "input";

        protected override void Dispose(bool disposing) => Calls.Closed();
    }

    private sealed class TestOutputStream : FSDataOutputStream
    {
        public CallList Calls { get; } = [];

        public override bool CanRead => false;

        public override bool CanSeek => false;

        public override bool CanWrite => true;

        public override bool CanTimeout => true;

        public override int WriteTimeout { get; set; }

        public override long Length => Calls.Called("Length", 3);

        public override long Position
        {
            get => Calls.Called("get Position", 4);
            set => Calls.Called("set Position", value);
        }

        public override long GetPos() => Calls.Called("GetPos", 1);

        public override void Flush() => Calls.Called("Flush", 0);

        public override Task FlushAsync(CancellationToken cancellationToken) =>
            Calls.CalledAsync("FlushAsync", 0);

        public override void Sync() => Calls.Called("Sync", 0);

        public override void WriteByte(byte value) => Calls.Called("WriteByte", value);

        public override void Write(byte[] buffer, int offset, int count) => Calls.Called("Write", count);

        public override void Write(ReadOnlySpan<byte> buffer) => Calls.Called("Write(Span)", buffer.Length);

        public override Task WriteAsync(
            byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            Calls.CalledAsync("WriteAsync", count);

        public override ValueTask WriteAsync(
            ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default) =>
            new(Calls.CalledAsync("WriteAsync(Memory)", buffer.Length));

        public override long Seek(long offset, SeekOrigin origin) => Calls.Called("Seek", 5);

        public override void SetLength(long value) => Calls.Called("SetLength", value);

        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        public override string ToString() => "output";

        protected override void Dispose(bool disposing) => Calls.Closed();
    }
}
