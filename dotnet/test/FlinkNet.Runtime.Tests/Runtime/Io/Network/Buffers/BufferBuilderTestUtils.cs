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

using System.Buffers.Binary;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Io.Network.Buffers;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Buffers;

/// <summary>Utility class for create <see cref="BufferBuilder"/>, <see cref="BufferConsumer"/> and
/// <see cref="IBuffer"/>.</summary>
public static class BufferBuilderTestUtils
{
    public const int BufferSize = 32 * 1024;

    public static BufferBuilder CreateBufferBuilder(int size = BufferSize) =>
        CreateFilledBufferBuilder(size, 0);

    public static BufferBuilder CreateBufferBuilder(MemorySegment memorySegment) =>
        CreateFilledBufferBuilder(memorySegment, 0);

    public static BufferBuilder CreateFilledBufferBuilder(int size, int dataSize)
    {
        Assert.True(size >= dataSize);
        return CreateFilledBufferBuilder(MemorySegmentFactory.AllocateUnpooledSegment(size), dataSize);
    }

    public static BufferBuilder CreateFilledBufferBuilder(MemorySegment memorySegment, int dataSize) =>
        FillBufferBuilder(new BufferBuilder(memorySegment, FreeingBufferRecycler.Instance), dataSize);

    public static BufferBuilder FillBufferBuilder(BufferBuilder bufferBuilder, int dataSize)
    {
        bufferBuilder.AppendAndCommit(new byte[dataSize]);
        return bufferBuilder;
    }

    public static IBuffer BuildSingleBuffer(BufferBuilder bufferBuilder)
    {
        using BufferConsumer bufferConsumer = bufferBuilder.CreateBufferConsumer();
        return bufferConsumer.Build();
    }

    public static IBuffer BuildSingleBuffer(BufferConsumer bufferConsumer)
    {
        IBuffer buffer = bufferConsumer.Build();
        bufferConsumer.Dispose();
        return buffer;
    }

    public static BufferConsumer CreateFilledFinishedBufferConsumer(int dataSize) =>
        CreateFilledBufferConsumer(dataSize, dataSize, true);

    public static BufferConsumer CreateFilledUnfinishedBufferConsumer(int dataSize) =>
        CreateFilledBufferConsumer(dataSize, dataSize, false);

    public static BufferConsumer CreateFilledBufferConsumer(int size, int dataSize, bool isFinished)
    {
        Assert.True(size >= dataSize);

        BufferBuilder bufferBuilder = CreateBufferBuilder(size);
        BufferConsumer bufferConsumer = bufferBuilder.CreateBufferConsumer();
        FillBufferBuilder(bufferBuilder, dataSize);

        if (isFinished)
        {
            bufferBuilder.Finish();
            bufferBuilder.Dispose();
        }

        return bufferConsumer;
    }

    public static BufferConsumer CreateEventBufferConsumer(int size, BufferDataType dataType) =>
        new(
            new NetworkBuffer(
                MemorySegmentFactory.AllocateUnpooledSegment(size), FreeingBufferRecycler.Instance, dataType),
            size);

    public static IBuffer BuildBufferWithAscendingInts(int bufferSize, int numInts, int nextValue)
    {
        MemorySegment segment = MemorySegmentFactory.AllocateUnpooledSegment(bufferSize);
        for (int i = 0; i < numInts; i++)
        {
            segment.PutIntLittleEndian(4 * i, nextValue++);
        }
        return new NetworkBuffer(
            segment, FreeingBufferRecycler.Instance, BufferDataType.DataBuffer, 4 * numInts);
    }

    public static void ValidateBufferWithAscendingInts(IBuffer buffer, int numInts, int nextValue)
    {
        ReadOnlySpan<byte> bytes = buffer.GetReadableSpan();
        for (int i = 0; i < numInts; i++)
        {
            Assert.Equal(nextValue++, BinaryPrimitives.ReadInt32LittleEndian(bytes[(4 * i)..]));
        }
    }

    public static IBuffer BuildBufferWithAscendingLongs(int bufferSize, int numLongs, long nextValue)
    {
        MemorySegment segment = MemorySegmentFactory.AllocateUnpooledSegment(bufferSize);
        for (int i = 0; i < numLongs; i++)
        {
            segment.PutLongLittleEndian(8 * i, nextValue++);
        }
        return new NetworkBuffer(
            segment, FreeingBufferRecycler.Instance, BufferDataType.DataBuffer, 8 * numLongs);
    }

    public static void ValidateBufferWithAscendingLongs(IBuffer buffer, int numLongs, long nextValue)
    {
        ReadOnlySpan<byte> bytes = buffer.GetReadableSpan();
        for (int i = 0; i < numLongs; i++)
        {
            Assert.Equal(nextValue++, BinaryPrimitives.ReadInt64LittleEndian(bytes[(8 * i)..]));
        }
    }

    public static IBuffer BuildSomeBuffer(int size = 1024) =>
        new NetworkBuffer(
            MemorySegmentFactory.AllocateUnpooledSegment(size),
            FreeingBufferRecycler.Instance,
            BufferDataType.DataBuffer,
            size);

    public static BufferBuilder CreateEmptyBufferBuilder(int bufferSize) =>
        new(MemorySegmentFactory.AllocateUnpooledSegment(bufferSize), FreeingBufferRecycler.Instance);

    /// <summary>Java's <c>toByteBuffer</c>.</summary>
    public static byte[] ToBytes(params int[] data)
    {
        byte[] bytes = new byte[data.Length * sizeof(int)];
        for (int i = 0; i < data.Length; i++)
        {
            BinaryPrimitives.WriteInt32BigEndian(bytes.AsSpan(i * sizeof(int)), data[i]);
        }
        return bytes;
    }

    /// <summary>The opposite of <see cref="ToBytes"/>.</summary>
    public static int[] ToInts(ReadOnlySpan<byte> bytes)
    {
        int[] data = new int[bytes.Length / sizeof(int)];
        for (int i = 0; i < data.Length; i++)
        {
            data[i] = BinaryPrimitives.ReadInt32BigEndian(bytes[(i * sizeof(int))..]);
        }
        return data;
    }

    public static void AssertContent(BufferConsumer actualConsumer, params int[] expected)
    {
        Assert.False(actualConsumer.IsFinished);
        IBuffer buffer = actualConsumer.Build();
        Assert.False(buffer.IsRecycled);
        AssertContent(buffer, FreeingBufferRecycler.Instance, expected);
        Assert.Equal(expected.Length * sizeof(int), buffer.Size);
        buffer.RecycleBuffer();
    }

    public static void AssertContent(IBuffer actualBuffer, IBufferRecycler? recycler, params int[] expected)
    {
        Assert.Equal(expected, ToInts(actualBuffer.GetReadableSpan()));

        if (recycler is not null)
        {
            Assert.Equal(recycler, actualBuffer.Recycler);
        }
    }
}
