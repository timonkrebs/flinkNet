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

using FlinkNet.Core.Io;
using FlinkNet.Core.Memory;
using Xunit;

namespace FlinkNet.Tests.Core.Io;

/// <summary>Suite of tests for <see cref="PostVersionedIOReadableWritable"/>.</summary>
public class PostVersionedIOReadableWritableTest
{
    [Fact]
    public void TestReadVersioned()
    {
        byte[] payload = "test-data"u8.ToArray();
        byte[] serialized = Serialize(new TestPostVersionedReadableWritable(payload));

        // NOTE: the identifier cannot change
        Assert.Equal([0xF1, 0xCD, 0x85, 0x9F, 0, 0, 0, 1, .. payload], serialized);
        AssertRestored(payload, serialized, wasVersioned: true);
    }

    [Fact]
    public void TestReadNonVersioned() => AssertNonVersionedCanBeRead([0x00, 0x00, 0x02, 0x33]);

    [Fact]
    public void TestReadNonVersionedWithLongPayload() =>
        AssertNonVersionedCanBeRead("test-data"u8.ToArray());

    [Fact]
    public void TestReadNonVersionedWithShortPayload() => AssertNonVersionedCanBeRead([0xF1, 0xCD]);

    [Fact]
    public void TestReadNonVersionedWithEmptyPayload() => AssertNonVersionedCanBeRead([]);

    /// <summary>Not in Java: only a stream can take back the start of the data.</summary>
    [Fact]
    public void ADataInputViewIsNotEnough() =>
        Assert.Throws<NotSupportedException>(() =>
            new TestPostVersionedReadableWritable(new byte[1]).Read(new DataInputDeserializer(new byte[9])));

    private static void AssertNonVersionedCanBeRead(byte[] payload) =>
        AssertRestored(
            payload, Serialize(new TestNonVersionedReadableWritable(payload)), wasVersioned: false);

    private static byte[] Serialize(IIOReadableWritable versionedReadableWritable)
    {
        using var output = new MemoryStream();
        versionedReadableWritable.Write(new DataOutputViewStreamWrapper(output));
        return output.ToArray();
    }

    private static void AssertRestored(byte[] expected, byte[] serialized, bool wasVersioned)
    {
        var restored = new TestPostVersionedReadableWritable(new byte[expected.Length]);
        using var input = new StreamProducingOneByteAtATime(serialized);
        restored.Read(input);

        Assert.Equal(expected, restored.Data);
        Assert.Equal(wasVersioned, restored.WasVersioned);
    }

    private static void AssertEmpty(IDataInputView input) =>
        Assert.Throws<EndOfStreamException>(() => input.ReadByte());

    private sealed class TestPostVersionedReadableWritable(byte[] data) : PostVersionedIOReadableWritable
    {
        public byte[] Data => data;

        public bool? WasVersioned { get; private set; }

        public override int Version => 1;

        public override void Write(IDataOutputView output)
        {
            base.Write(output);
            output.Write(data);
        }

        protected override void Read(IDataInputView input, bool wasVersioned)
        {
            WasVersioned = wasVersioned;
            input.ReadFully(data);
            AssertEmpty(input);
        }
    }

    private sealed class TestNonVersionedReadableWritable(byte[] data) : IIOReadableWritable
    {
        public void Write(IDataOutputView output) => output.Write(data);

        public void Read(IDataInputView input) => throw new NotSupportedException();
    }

    private sealed class StreamProducingOneByteAtATime(byte[] data) : MemoryStream(data)
    {
        public override int Read(byte[] buffer, int offset, int count) =>
            base.Read(buffer, offset, Math.Min(count, 1));

        public override int Read(Span<byte> buffer) => base.Read(buffer[..Math.Min(buffer.Length, 1)]);
    }
}
