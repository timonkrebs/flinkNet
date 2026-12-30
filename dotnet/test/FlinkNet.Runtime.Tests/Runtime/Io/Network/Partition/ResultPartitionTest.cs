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

using FlinkNet.Metrics.Groups;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Serialization;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Runtime.State;
using FlinkNet.Tests.Runtime.Io.Network.Buffers;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition;

/// <summary>Tests for <see cref="ResultPartition"/>. Java's tests of partitions in files follow with these
/// partitions.</summary>
public class ResultPartitionTest
{
    private const int BufferSize = 1024;

    [Fact]
    public void TestResultSubpartitionInfo()
    {
        const int numPartitions = 2;
        const int numSubpartitions = 3;

        for (int i = 0; i < numPartitions; i++)
        {
            PipelinedResultPartition partition = new ResultPartitionBuilder
            {
                PartitionIndex = i,
                NumberOfSubpartitions = numSubpartitions,
            }.Build();

            for (int j = 0; j < numSubpartitions; j++)
            {
                Assert.Equal(i, partition.AllPartitions[j].SubpartitionInfo.PartitionIdx);
                Assert.Equal(j, partition.AllPartitions[j].SubpartitionInfo.SubPartitionIdx);
            }
        }
    }

    /// <summary>Tests <see cref="ResultPartition.EmitRecord"/> on a partition which has already
    /// finished.</summary>
    [Fact]
    public void TestAddOnFinishedPipelinedPartition()
    {
        PipelinedResultPartition partition = PartitionTestUtils.CreatePartitionWithBuffers(BufferSize);
        partition.Finish();
        Assert.True(partition.IsFinished);

        // EmitRecord() should fail
        Assert.Throws<InvalidOperationException>(() => partition.EmitRecord(new byte[BufferSize], 0));

        AssertOutput(partition, 0, 0, numUsedBuffers: 0);
    }

    /// <summary>Tests <see cref="ResultPartition.EmitRecord"/> on a partition which has already been
    /// released.</summary>
    [Fact]
    public void TestAddOnReleasedPipelinedPartition()
    {
        PipelinedResultPartition partition = PartitionTestUtils.CreatePartitionWithBuffers(BufferSize);
        partition.Release();

        // EmitRecord() should silently drop the given record
        partition.EmitRecord(new byte[BufferSize], 0);

        // the buffer should be recycled for the result partition has already been released
        AssertOutput(partition, 1, BufferSize, numUsedBuffers: 0);
    }

    [Fact]
    public void TestCreateSubpartitionOnFailingPartition()
    {
        var manager = new ResultPartitionManager();
        ResultPartition partition = new ResultPartitionBuilder { PartitionManager = manager }.Build();

        manager.RegisterResultPartition(partition);

        partition.Fail(null);

        PartitionTestUtils.VerifyCreateSubpartitionViewThrowsException(manager, partition.PartitionId);
    }

    /// <summary>Tests <see cref="ResultPartition.EmitRecord"/> on a working partition.</summary>
    [Fact]
    public void TestAddOnPipelinedPartition()
    {
        PipelinedResultPartition partition = PartitionTestUtils.CreatePartitionWithBuffers(BufferSize);

        // EmitRecord() will allocate a new buffer and copies the record to it
        partition.EmitRecord(new byte[BufferSize], 0);

        AssertOutput(partition, 1, BufferSize, numUsedBuffers: 1);
    }

    private static void AssertOutput(
        ResultPartition partition, long numBuffers, long numBytes, int numUsedBuffers) =>
        Assert.Equal(
            (numBuffers, numBytes, numUsedBuffers),
            (partition.NumBuffersOut.Count,
                partition.NumBytesOut.Count,
                partition.BufferPool.BestEffortGetNumOfUsedBuffers()));

    /// <summary>Tests that the memory is only released when the partition is released.</summary>
    [Fact]
    public void TestReleaseMemoryOnPipelinedPartition()
    {
        const int numAllBuffers = 10;
        var network = new NetworkBufferPool(numAllBuffers, BufferSize);
        ResultPartition resultPartition =
            PartitionTestUtils.CreatePartition(network, ResultPartitionType.Pipelined, 1);
        resultPartition.Setup();

        // take all buffers (more than the minimum required)
        for (int i = 0; i < numAllBuffers; ++i)
        {
            resultPartition.EmitRecord(new byte[BufferSize - 1], 0);
        }
        Assert.Equal(0, resultPartition.BufferPool.NumberOfAvailableMemorySegments);

        resultPartition.Dispose();
        Assert.True(resultPartition.BufferPool.IsDestroyed);
        Assert.Equal(numAllBuffers, network.NumberOfUsedMemorySegments);

        resultPartition.Release();
        Assert.Equal(0, network.NumberOfUsedMemorySegments);
        network.Destroy();
    }

    /// <summary>Tests <see cref="ResultPartition.GetAvailableFuture"/>.</summary>
    [Fact]
    public void TestIsAvailableOrNot()
    {
        ResultPartition resultPartition =
            PartitionTestUtils.CreatePartitionWithBuffers(BufferSize, numChannels: 1);
        resultPartition.BufferPool.SetNumBuffers(2);
        Assert.True(resultPartition.GetAvailableFuture().IsCompleted);

        resultPartition.EmitRecord(new byte[BufferSize], 0);
        resultPartition.EmitRecord(new byte[BufferSize], 0);
        Assert.False(resultPartition.GetAvailableFuture().IsCompleted);
        resultPartition.Release();
    }

    [Theory]
    [InlineData(ResultPartitionType.PipelinedBounded, 2 + 8)]
    [InlineData(ResultPartitionType.Pipelined, int.MaxValue)]
    public void TestPipelinedPartitionBufferPool(ResultPartitionType type, int maxNumBuffers)
    {
        var globalPool = new NetworkBufferPool(20, 1);
        ResultPartition partition = PartitionTestUtils.CreatePartition(globalPool, type, 1);
        partition.Setup();
        IBufferPool bufferPool = partition.BufferPool;

        // verify the amount of buffers in created local pool
        Assert.Equal(partition.NumberOfSubpartitions + 1, bufferPool.NumberOfRequiredMemorySegments);
        Assert.Equal(maxNumBuffers, bufferPool.MaxNumberOfMemorySegments);

        // cleanup
        globalPool.DestroyAllBufferPools();
        globalPool.Destroy();
    }

    [Fact]
    public void TestIdleAndBackPressuredTime()
    {
        PipelinedResultPartition resultPartition = CreatePartitionWithSingleBuffer(new(10, BufferSize));

        resultPartition.EmitRecord(new byte[BufferSize], 0);
        IResultSubpartitionView readView = resultPartition.CreateSubpartitionView(
            new ResultSubpartitionIndexSet(0), new NoOpBufferAvailabilityListener());
        IBuffer buffer = readView.GetNextBuffer()!.Buffer;

        // back-pressured time is zero when there is buffer available.
        Assert.Equal(0, resultPartition.HardBackPressuredTimeMsPerSecond.GetValue());

        TestThread requestThread =
            TestThread.Start(() => resultPartition.EmitRecord(new byte[BufferSize], 0));

        // wait until request buffer blocking.
        requestThread.WaitUntilWaiting();
        Assert.True(
            SpinWait.SpinUntil(
                () => resultPartition.HardBackPressuredTimeMsPerSecond.IsMeasuring,
                TimeSpan.FromSeconds(60)));

        // there is an extreme case where the request thread recovers from blocking very quickly, resulting in
        // a calculated back-pressure time is equal to 0. This is used to avoid this case.
        Thread.Sleep(5);

        // recycle the buffer
        buffer.RecycleBuffer();
        requestThread.Sync();

        Assert.True(resultPartition.HardBackPressuredTimeMsPerSecond.Count > 0);
        Assert.False(resultPartition.HardBackPressuredTimeMsPerSecond.IsMeasuring);
        Assert.NotNull(readView.GetNextBuffer());
    }

    [Fact]
    public void TestEmitRecordWithRecordSpanningMultipleBuffers()
    {
        PipelinedResultPartition partition = PartitionTestUtils.CreatePartitionWithBuffers(BufferSize);
        const int partialLength = BufferSize / 3;

        // emit the first record, record length = partialLength
        partition.EmitRecord(new byte[partialLength], 0);
        // emit the second record, record length = bufferSize
        partition.EmitRecord(new byte[BufferSize], 0);

        AssertPartialRecordLengths(partition.AllPartitions[0], 0, partialLength);
    }

    /// <summary>Test the behaviour of <see cref="ResultPartition"/> - it should expand the last buffer, if a
    /// record doesn't fit into it.</summary>
    [Fact]
    public void TestEmitRecordExpandsLastBuffer()
    {
        const int recordSize = 10;

        // create a pool with just 1 buffer - so that the test times out in case of back-pressure
        PipelinedResultPartition resultPartition = CreatePartitionWithSingleBuffer(new(1, 2 * recordSize));

        // emulate BufferDebloater - and suggest small buffer size
        resultPartition
            .CreateSubpartitionView(new ResultSubpartitionIndexSet(0), new NoOpBufferAvailabilityListener())
            .NotifyNewBufferSize(1);

        TestThread thread = TestThread.Start(
            () =>
            {
                // need to insert two records: the 1st one expands the buffer regardless of back-pressure
                resultPartition.EmitRecord(new byte[recordSize], 0);
                // insert the 2nd record:
                // - the buffer should still be available for writing after the previous record
                // - it should be resized again to fit the new record fully
                // - so no new buffer is necessary and there is no back-pressure
                resultPartition.EmitRecord(new byte[recordSize], 0);
            });
        thread.Sync();
        Assert.Equal(1, resultPartition.GetNumberOfQueuedBuffers());
    }

    [Fact]
    public void TestBroadcastRecordWithRecordSpanningMultipleBuffers()
    {
        PipelinedResultPartition partition = PartitionTestUtils.CreatePartitionWithBuffers(BufferSize);
        const int partialLength = BufferSize / 3;

        // emit the first record, record length = partialLength
        partition.BroadcastRecord(new byte[partialLength]);
        // emit the second record, record length = bufferSize
        partition.BroadcastRecord(new byte[BufferSize]);

        Assert.All(
            partition.AllPartitions,
            subpartition => AssertPartialRecordLengths(subpartition, 0, partialLength));
    }

    private static void AssertPartialRecordLengths(ResultSubpartition subpartition, params int[] expected)
    {
        var pipelinedSubpartition = (PipelinedSubpartition)subpartition;
        Assert.Equal(expected.Length, pipelinedSubpartition.GetNumberOfQueuedBuffers());
        Assert.Equal(
            expected, expected.Select(_ => pipelinedSubpartition.GetNextBuffer()!.PartialRecordLength));
    }

    [Fact]
    public void TestWaitForAllRecordProcessed()
    {
        // Creates a result partition with 2 channels.
        PipelinedResultPartition partition =
            PartitionTestUtils.CreatePartitionWithBuffers(BufferSize, ResultPartitionType.PipelinedBounded);

        partition.NotifyEndOfData(StopMode.Drain);
        Task allRecordsProcessedFuture = partition.AllDataProcessedFuture;
        Assert.False(allRecordsProcessedFuture.IsCompleted);
        foreach (ResultSubpartition resultSubpartition in partition.AllPartitions)
        {
            Assert.Equal(1, resultSubpartition.TotalNumberOfBuffersUnsafe);
            IBuffer nextBuffer = ((PipelinedSubpartition)resultSubpartition).PollBuffer()!.Buffer;
            Assert.False(nextBuffer.IsBuffer);
            Assert.Equal(new EndOfData(StopMode.Drain), EventSerializer.FromBuffer(nextBuffer));
        }

        foreach (ResultSubpartition resultSubpartition in partition.AllPartitions)
        {
            Assert.False(allRecordsProcessedFuture.IsCompleted);
            ((PipelinedSubpartition)resultSubpartition).AcknowledgeAllDataProcessed();
        }
        Assert.True(allRecordsProcessedFuture.IsCompletedSuccessfully);
    }

    [Fact]
    public void TestDifferentBufferSizeForSubpartitions()
    {
        // given: Configured pipelined result with 2 subpartitions.
        PipelinedResultPartition partition = CreatePartitionWithBufferSizes(10, 6);

        // when: Add the buffer.
        partition.EmitRecord(new byte[2], 0);
        partition.EmitRecord(new byte[10], 0);
        partition.EmitRecord(new byte[2], 1);
        partition.EmitRecord(new byte[10], 1);

        // then: The buffer is less or equal to configured.
        Assert.Equal([10, 2], PollSizes(partition, 0, 2));
        Assert.Equal([6, 6], PollSizes(partition, 1, 2));

        // when: Reset the buffer size.
        SetBufferSizes(partition, 13, 5);

        // and: Add the buffer.
        partition.EmitRecord(new byte[12], 0);
        partition.EmitRecord(new byte[8], 0);
        partition.EmitRecord(new byte[2], 1);
        partition.EmitRecord(new byte[7], 1);

        // then: The buffer less or equal to configured.
        // 8 bytes which fitted to the previous unfinished buffer(10 - 2), and 12 rest bytes which fitted to a
        // new buffer which has 13 bytes.
        Assert.Equal([8, 12], PollSizes(partition, 0, 2));
        Assert.Equal([5, 4], PollSizes(partition, 1, 2));
    }

    [Fact]
    public void TestBufferSizeGreaterOrEqualToFirstRecord()
    {
        // given: Configured pipelined result with 2 subpartitions.
        PipelinedResultPartition partition = CreatePartitionWithBufferSizes(10, 7);

        // when: Add the buffer.
        partition.EmitRecord(new byte[12], 0);
        partition.EmitRecord(new byte[111], 1);

        // then: The buffer can not be less than first record.
        Assert.Equal([12], PollSizes(partition, 0, 1));
        Assert.Equal([111], PollSizes(partition, 1, 1));
    }

    [Fact]
    public void TestDynamicBufferSizeForBroadcast()
    {
        // given: Configured pipelined result with 2 subpartitions.
        PipelinedResultPartition partition = CreatePartitionWithBufferSizes(6, 10);

        // when: Add the buffer.
        partition.BroadcastRecord(new byte[6]);

        // then: The buffer less or equal to configured.
        Assert.Equal([6], PollSizes(partition, 0, 1));
        Assert.Equal([6], PollSizes(partition, 1, 1));

        // when: Set the different buffers size, and add the buffer.
        SetBufferSizes(partition, 4, 12);
        partition.BroadcastRecord(new byte[3]);
        partition.BroadcastRecord(new byte[7]);

        // then: The buffer less or equal to configured.
        Assert.Equal([4, 6], PollSizes(partition, 0, 2));
        Assert.Equal([4, 6], PollSizes(partition, 1, 2));

        // when: Set the different buffers size, and add the buffer.
        SetBufferSizes(partition, 8, 5);
        partition.BroadcastRecord(new byte[3]);

        // then: The buffer less or equal to configured.
        Assert.Equal([3], PollSizes(partition, 0, 1));
        Assert.Equal([3], PollSizes(partition, 1, 1));
    }

    [Fact]
    public void TestBufferSizeGreaterOrEqualToFirstBroadcastRecord()
    {
        // given: Configured pipelined result with 2 subpartitions.
        PipelinedResultPartition partition = CreatePartitionWithBufferSizes(6, 10);

        // when: Add the buffer.
        partition.BroadcastRecord(new byte[31]);

        // then: The buffer can not be less than first record.
        Assert.Equal([31], PollSizes(partition, 0, 1));
        Assert.Equal([31], PollSizes(partition, 1, 1));
    }

    [Fact]
    public void TestBufferSizeNotChanged()
    {
        // given: Configured pipelined result with 2 subpartitions.
        PipelinedResultPartition partition = CreatePartitionWithBufferSizes(BufferSize + 1, int.MaxValue);

        // when: Add the buffer.
        partition.EmitRecord(new byte[BufferSize], 0);
        partition.EmitRecord(new byte[BufferSize], 1);

        // then: The buffers have the initial size because the new sizes were greater than max.
        Assert.Equal([BufferSize], PollSizes(partition, 0, 1));
        Assert.Equal([BufferSize], PollSizes(partition, 1, 1));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestResultPartitionBytesCounter(bool isBroadcast)
    {
        PipelinedResultPartition partition = PartitionTestUtils.CreatePartitionWithBuffers(BufferSize);

        if (isBroadcast)
        {
            partition.BroadcastRecord(new byte[BufferSize]);
            AssertBytes(BufferSize, BufferSize);
        }
        else
        {
            partition.EmitRecord(new byte[BufferSize], 0);
            partition.EmitRecord(new byte[2 * BufferSize], 1);
            AssertBytes(BufferSize, 2 * BufferSize);
        }

        void AssertBytes(params long[] expected)
        {
            Assert.Equal(expected, partition.ResultPartitionBytes.CreateSnapshot().SubpartitionBytes);
            Assert.Equal(expected.Sum(), partition.NumBytesOut.Count);
        }
    }

    [Fact]
    public void TestSizeOfQueuedBuffers()
    {
        // given: Configured pipelined result with 2 subpartitions.
        PipelinedResultPartition resultPartition = CreatePartitionWithBufferSizes(10, 10);

        // when: Emit different records into different subpartitions.
        // Emit the recovered state.
        using (BufferBuilder bufferBuilder = resultPartition.RequestBufferBuilderBlocking())
        {
            bufferBuilder.AppendAndCommit(new byte[6]);
            bufferBuilder.Finish();
            using BufferConsumer bufferConsumer = bufferBuilder.CreateBufferConsumerFromBeginning();
            resultPartition.AddRecovered(0, bufferConsumer.Copy());
            AssertSize(6);
            resultPartition.AddRecovered(1, bufferConsumer.Copy());
            AssertSize(12);
        }
        // Emit the EndOfChannelStateEvent for all channel
        resultPartition.FinishReadRecoveredState(notifyAndBlockOnCompletion: true);
        AssertSize(20);

        // Emit the record less than buffer size.
        resultPartition.EmitRecord(new byte[3], 0);
        AssertSize(23);
        resultPartition.EmitRecord(new byte[3], 1);
        AssertSize(26);

        // Emit the record the equal to buffer size.
        resultPartition.EmitRecord(new byte[10], 0);
        AssertSize(36);
        resultPartition.EmitRecord(new byte[10], 1);
        AssertSize(46);

        // Broadcast event.
        resultPartition.BroadcastEvent(EndOfPartitionEvent.Instance, isPriorityEvent: false);
        AssertSize(54);

        // Emit one more record to the one subpartition.
        resultPartition.EmitRecord(new byte[5], 0);
        AssertSize(59);

        // Broadcast record.
        resultPartition.BroadcastRecord(new byte[7]);
        AssertSize(73);

        // not in Java: the size and the number of buffers of each subpartition
        Assert.Equal([39, 34], new[] { 0, 1 }.Select(resultPartition.GetBytesInQueueUnsafe));
        Assert.Equal([7, 6], new[] { 0, 1 }.Select(resultPartition.GetNumberOfQueuedBuffers));

        // Poll the recovered state.
        PollBuffer(0, 6, 67);
        PollBuffer(1, 6, 61);

        // Poll the EndOfChannelStateEvent and resume the consumption.
        PollBuffer(0, 4, 57);
        PollBuffer(1, 4, 53);
        GetSubpartition(resultPartition, 0).ResumeConsumption();
        GetSubpartition(resultPartition, 1).ResumeConsumption();

        // when: Poll finished buffers.
        PollBuffer(0, 10, 43);
        PollBuffer(1, 10, 33);
        Assert.Equal([19, 14], new[] { 0, 1 }.Select(resultPartition.GetBytesInQueueUnsafe)); // not in Java

        // Poll records which were unfinished because of broadcasting event.
        PollBuffer(0, 3, 30);
        PollBuffer(1, 3, 27);

        // Poll the event.
        PollBuffer(0, 4, 23);
        PollBuffer(1, 4, 19);

        // Poll the unfinished buffer.
        PollBuffer(0, 5, 14);

        // Poll broadcasted record.
        PollBuffer(0, 7, 7);
        PollBuffer(1, 7, 0);

        void AssertSize(long expected) => Assert.Equal(
            expected, resultPartition.GetSizeOfQueuedBuffersUnsafe());

        void PollBuffer(int subpartition, int expectedSize, long expectedRemainingSize)
        {
            Assert.Equal([expectedSize], PollSizes(resultPartition, subpartition, 1));
            AssertSize(expectedRemainingSize);
        }
    }

    [Fact]
    public void TestReleaseAllResourcesAtFailure()
    {
        const int maxNumSubpartitions = 4;
        for (int numSubpartitions = 1; numSubpartitions < maxNumSubpartitions; numSubpartitions++)
        {
            PipelinedResultPartition partition =
                PartitionTestUtils.CreatePartitionWithBuffers(BufferSize, numChannels: numSubpartitions);

            // One of the subpartitions doesn't exist.
            Assert.ThrowsAny<Exception>(
                () => partition.CreateSubpartitionView(
                    new ResultSubpartitionIndexSet(0, maxNumSubpartitions),
                    new NoOpBufferAvailabilityListener()));

            Assert.All(
                partition.AllPartitions,
                subpartition => Assert.True(((PipelinedSubpartition)subpartition).ReadView?.IsReleased));
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Not in Java
    // ---------------------------------------------------------------------------------------------

    [Fact]
    public void TestSetup()
    {
        ResultPartition partition = PartitionTestUtils.CreatePartitionWithBuffers(BufferSize);
        Assert.Equal("Result Partition task", partition.OwningTaskName);
        Assert.Equal(1, partition.NumTargetKeyGroups);
        partition.SetMaxOverdraftBuffersPerGate(3);
        Assert.Equal(3, partition.BufferPool.MaxOverdraftBuffersPerGate);

        Assert.Contains(
            "Already registered buffer pool",
            Assert.Throws<InvalidOperationException>(partition.Setup).Message);

        var globalPool = new NetworkBufferPool(2, BufferSize);
        ResultPartition partitionWithTooFewBuffers = new ResultPartitionBuilder
        {
            NumberOfSubpartitions = 2,
            BufferPoolFactory = () => globalPool.CreateBufferPool(1, 1),
        }.Build();
        Assert.Contains(
            "not enough guaranteed buffers",
            Assert.Throws<InvalidOperationException>(partitionWithTooFewBuffers.Setup).Message);

        Assert.Throws<ArgumentException>(() => new ResultPartitionBuilder { PartitionIndex = -1 }.Build());
    }

    [Fact]
    public void TestBroadcastOnFinishedPartition()
    {
        PipelinedResultPartition partition = PartitionTestUtils.CreatePartitionWithBuffers(BufferSize);
        partition.BroadcastRecord(new byte[10]);
        partition.Finish();
        AssertOutput(partition, 2, 20, numUsedBuffers: 1);

        Assert.Throws<InvalidOperationException>(() => partition.BroadcastRecord(new byte[1]));
        Assert.Throws<InvalidOperationException>(
            () => partition.BroadcastEvent(EndOfPartitionEvent.Instance, isPriorityEvent: false));
        Assert.Throws<InvalidOperationException>(partition.Finish);

        // the record and the end of the partition
        Assert.All(
            partition.AllPartitions,
            subpartition => Assert.Equal(2, subpartition.GetNumberOfQueuedBuffers()));
        AssertOutput(partition, 2, 20, numUsedBuffers: 1);
    }

    /// <summary>A partition that is closed can still be read. Its buffers must not be recycled before, also
    /// if it is closed twice.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestDisposeWithUnfinishedBuffer(bool isBroadcast)
    {
        var globalPool = new NetworkBufferPool(10, BufferSize);
        PipelinedResultPartition partition =
            PartitionTestUtils.CreatePartition(globalPool, ResultPartitionType.Pipelined, 1);
        partition.Setup();
        if (isBroadcast)
        {
            partition.BroadcastRecord(new byte[1]);
        }
        else
        {
            partition.EmitRecord(new byte[1], 0);
        }

        partition.Dispose();
        partition.Dispose();
        Assert.Equal(1, globalPool.NumberOfUsedMemorySegments);

        partition.Release();
        Assert.Equal(0, globalPool.NumberOfUsedMemorySegments);
    }

    [Fact]
    public void TestFailClosesBufferPool()
    {
        PipelinedResultPartition partition = PartitionTestUtils.CreatePartitionWithBuffers(BufferSize);
        var cause = new IOException("test");

        partition.Fail(cause);

        Assert.True(partition.BufferPool.IsDestroyed);
        Assert.True(partition.IsReleased);
        Assert.Same(cause, partition.FailureCause);
    }

    [Fact]
    public void TestInvalidSubpartitions()
    {
        PipelinedResultPartition partition = PartitionTestUtils.CreatePartitionWithBuffers(BufferSize);

        Assert.ThrowsAny<ArgumentException>(() => partition.GetNumberOfQueuedBuffers(-1));
        Assert.ThrowsAny<ArgumentException>(() => partition.GetNumberOfQueuedBuffers(2));
        Assert.Equal(
            "Subpartition not found. Index: 2, Size: 2",
            Assert.Throws<IndexOutOfRangeException>(() => CreateView(2)).Message);

        partition.Release();
        Assert.Equal(
            "Partition released.", Assert.Throws<InvalidOperationException>(() => CreateView(0)).Message);

        IResultSubpartitionView CreateView(int subpartition) => partition.CreateSubpartitionView(
            new ResultSubpartitionIndexSet(subpartition), new NoOpBufferAvailabilityListener());
    }

    [Fact]
    public void TestMetrics()
    {
        var metrics = new TaskIOMetricGroup(new UnregisteredMetricsGroup());
        PipelinedResultPartition partition = PartitionTestUtils.CreatePartitionWithBuffers(BufferSize);
        partition.SetMetricGroup(metrics);

        partition.BroadcastRecord(new byte[BufferSize]);
        partition.EmitRecord(new byte[BufferSize], 1);

        Assert.Equal(3, metrics.NumBuffersOutCounter.Count);
        Assert.Equal(3 * BufferSize, metrics.NumBytesOutCounter.Count);
        Assert.Same(metrics.HardBackPressuredTimePerSecond, partition.HardBackPressuredTimeMsPerSecond);
    }

    [Fact]
    public async Task TestTimeoutAndAbortOfCheckpoints()
    {
        PipelinedResultPartition partition = PartitionTestUtils.CreatePartitionWithBuffers(BufferSize);
        partition.SetChannelStateWriter(IChannelStateWriter.NoOp);

        BroadcastTimeoutableBarrier(1);
        partition.AlignedBarrierTimeout(1);
        Assert.All(
            new[] { 0, 1 },
            index => Assert.Equal(
                BufferDataType.PrioritizedEventBuffer,
                GetSubpartition(partition, index).PollBuffer()!.Buffer.DataType));

        BroadcastTimeoutableBarrier(2);
        Task<IReadOnlyList<IBuffer>>[] channelStates =
            [.. new[] { 0, 1 }.Select(index => GetSubpartition(partition, index).ChannelStateFuture!)];
        var cause = new CheckpointException(CheckpointFailureReason.CheckpointDeclined);
        partition.AbortCheckpoint(2, cause);
        foreach (Task<IReadOnlyList<IBuffer>> channelState in channelStates)
        {
            Assert.Same(cause, await Assert.ThrowsAsync<CheckpointException>(() => channelState));
        }

        void BroadcastTimeoutableBarrier(long checkpointId) =>
            partition.BroadcastEvent(
                new CheckpointBarrier(
                    checkpointId,
                    0,
                    CheckpointOptions.AlignedWithTimeout(
                        CheckpointType.Checkpoint, CheckpointStorageLocationReference.Default, 1000)),
                isPriorityEvent: false);
    }

    /// <summary>If there is no other buffer, the current one is extended by as much as the record needs, and
    /// by one more byte.</summary>
    [Fact]
    public void TestSizeOfExpandedBuffer()
    {
        IBufferPool localPool = new NetworkBufferPool(2, 100).CreateBufferPool(1, 2, 1, int.MaxValue, 0);
        localPool.SetNumBuffers(1);
        PipelinedResultPartition partition =
            new ResultPartitionBuilder { BufferPoolFactory = () => localPool }.Build();
        partition.Setup();
        SetBufferSizes(partition, 1);

        partition.EmitRecord(new byte[10], 0);
        partition.EmitRecord(new byte[10], 0);
        localPool.SetNumBuffers(2);
        partition.EmitRecord(new byte[10], 0);

        Assert.Equal([21, 9], PollSizes(partition, 0, 2));
    }

    /// <summary>The smallest size of all subpartitions counts, except for those that are
    /// released.</summary>
    [Fact]
    public void TestBroadcastWithReleasedSubpartition()
    {
        PipelinedResultPartition partition = CreatePartitionWithBufferSizes(6, 4);
        partition.AllPartitions[1].Release();

        partition.BroadcastRecord(new byte[3]);
        partition.BroadcastRecord(new byte[7]);

        Assert.Equal([6, 4], PollSizes(partition, 0, 2));
    }

    [Fact]
    public void TestRepeatedNotifications()
    {
        PipelinedResultPartition partition = PartitionTestUtils.CreatePartitionWithBuffers(BufferSize);

        partition.NotifyEndOfData(StopMode.Drain);
        partition.NotifyEndOfData(StopMode.Drain);
        Assert.All(
            partition.AllPartitions,
            subpartition => Assert.Equal(1, subpartition.GetNumberOfQueuedBuffers()));

        partition.OnSubpartitionAllDataProcessed(0);
        partition.OnSubpartitionAllDataProcessed(0);
        Assert.False(partition.AllDataProcessedFuture.IsCompleted);
        partition.OnSubpartitionAllDataProcessed(1);
        Assert.True(partition.AllDataProcessedFuture.IsCompletedSuccessfully);
    }

    [Theory]
    [InlineData(ResultPartitionType.Pipelined, true, 1)]
    [InlineData(ResultPartitionType.Pipelined, false, 0)]
    [InlineData(ResultPartitionType.PipelinedApproximate, true, 0)]
    public void TestFinishReadRecoveredState(
        ResultPartitionType type, bool notifyAndBlockOnCompletion, int numberOfEvents)
    {
        PipelinedResultPartition partition = PartitionTestUtils.CreatePartitionWithBuffers(BufferSize, type);

        partition.FinishReadRecoveredState(notifyAndBlockOnCompletion);

        Assert.All(
            partition.AllPartitions,
            subpartition => Assert.Equal(numberOfEvents, subpartition.GetNumberOfQueuedBuffers()));
    }

    [Fact]
    public void TestAddRecoveredOnReleasedPartition()
    {
        PipelinedResultPartition partition = PartitionTestUtils.CreatePartitionWithBuffers(BufferSize);
        partition.Release();

        BufferConsumer state = BufferBuilderTestUtils.CreateFilledFinishedBufferConsumer(1);
        Assert.Throws<IOException>(() => partition.AddRecovered(0, state));
        Assert.True(state.IsRecycled);
    }

    [Theory]
    [InlineData(ResultPartitionType.Blocking)]
    [InlineData(ResultPartitionType.HybridFull)]
    public void TestOtherTypesAreNotSupportedYet(ResultPartitionType type) =>
        Assert.Throws<NotSupportedException>(() => PartitionTestUtils.CreatePartition(type));

    private static PipelinedResultPartition CreatePartitionWithSingleBuffer(NetworkBufferPool globalPool)
    {
        IBufferPool localPool = globalPool.CreateBufferPool(1, 1, 1, int.MaxValue, 0);
        PipelinedResultPartition resultPartition =
            new ResultPartitionBuilder { BufferPoolFactory = () => localPool }.Build();
        resultPartition.Setup();
        return resultPartition;
    }

    private static PipelinedResultPartition CreatePartitionWithBufferSizes(params int[] bufferSizes)
    {
        PipelinedResultPartition partition =
            PartitionTestUtils.CreatePartitionWithBuffers(BufferSize, ResultPartitionType.PipelinedBounded);
        SetBufferSizes(partition, bufferSizes);
        return partition;
    }

    private static void SetBufferSizes(PipelinedResultPartition partition, params int[] bufferSizes)
    {
        for (int i = 0; i < bufferSizes.Length; i++)
        {
            partition.AllPartitions[i].SetBufferSize(bufferSizes[i]);
        }
    }

    private static PipelinedSubpartition GetSubpartition(PipelinedResultPartition partition, int index) =>
        (PipelinedSubpartition)partition.AllPartitions[index];

    private static List<int> PollSizes(
        PipelinedResultPartition partition, int subpartition, int numBuffers) =>
        Enumerable.Range(0, numBuffers)
            .Select(_ => GetSubpartition(partition, subpartition).PollBuffer()!.Buffer.Size)
            .ToList();
}
