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

using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Tests.Runtime.Io.Network.Buffers;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition;

/// <summary>Basic subpartition behaviour tests.</summary>
public abstract class SubpartitionTestBase
{
    /// <summary>Return the subpartition to be tested.</summary>
    protected abstract ResultSubpartition CreateSubpartition();

    // ------------------------------------------------------------------------

    [Fact]
    public void CreateReaderAfterDispose()
    {
        ResultSubpartition subpartition = CreateSubpartition();
        subpartition.Release();

        Assert.Throws<InvalidOperationException>(
            () => subpartition.CreateReadView(new NoOpBufferAvailabilityListener()));
    }

    [Fact]
    public void TestAddAfterFinish()
    {
        ResultSubpartition subpartition = CreateSubpartition();

        subpartition.Finish();
        Assert.Equal(1, subpartition.TotalNumberOfBuffersUnsafe);
        Assert.Equal(0, subpartition.GetBuffersInBacklogUnsafe());

        BufferConsumer bufferConsumer = BufferBuilderTestUtils.CreateFilledFinishedBufferConsumer(4096);

        Assert.Equal(-1, subpartition.Add(bufferConsumer));
        Assert.True(bufferConsumer.IsRecycled);

        Assert.Equal(1, subpartition.TotalNumberOfBuffersUnsafe);
        Assert.Equal(0, subpartition.GetBuffersInBacklogUnsafe());
        subpartition.Release();
    }

    [Fact]
    public void TestAddAfterRelease()
    {
        ResultSubpartition subpartition = CreateSubpartition();
        subpartition.Release();

        BufferConsumer bufferConsumer = BufferBuilderTestUtils.CreateFilledFinishedBufferConsumer(4096);

        Assert.Equal(-1, subpartition.Add(bufferConsumer));
        Assert.True(bufferConsumer.IsRecycled);
    }

    [Fact]
    public void TestReleasingReaderDoesNotReleasePartition()
    {
        ResultSubpartition partition = CreateSubpartition();
        partition.Add(
            BufferBuilderTestUtils.CreateFilledFinishedBufferConsumer(BufferBuilderTestUtils.BufferSize));
        partition.Finish();

        IResultSubpartitionView reader = partition.CreateReadView(new NoOpBufferAvailabilityListener());

        Assert.False(partition.IsReleased);
        Assert.False(reader.IsReleased);

        reader.ReleaseAllResources();

        Assert.True(reader.IsReleased);
        Assert.False(partition.IsReleased);

        partition.Release();
    }

    [Fact]
    public void TestReleaseIsIdempotent()
    {
        ResultSubpartition partition = CreateSubpartition();
        partition.Add(
            BufferBuilderTestUtils.CreateFilledFinishedBufferConsumer(BufferBuilderTestUtils.BufferSize));
        partition.Finish();

        partition.Release();
        partition.Release();
        partition.Release();
    }

    [Fact]
    public void TestReadAfterDispose()
    {
        ResultSubpartition partition = CreateSubpartition();
        partition.Add(
            BufferBuilderTestUtils.CreateFilledFinishedBufferConsumer(BufferBuilderTestUtils.BufferSize));
        partition.Finish();

        IResultSubpartitionView reader = partition.CreateReadView(new NoOpBufferAvailabilityListener());
        reader.ReleaseAllResources();

        // the reader must not throw an exception
        // ideally, we want this to be null, but the pipelined partition still serves data
        // after dispose (which is unintuitive, but does not affect correctness)
        reader.GetNextBuffer();
    }
}
