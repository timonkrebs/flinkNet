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

using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Serialization;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Metrics;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.State;
using FlinkNet.Tests.Runtime.Checkpoint.Channel;
using FlinkNet.Tests.Runtime.Io.Network.Util;
using FlinkNet.Tests.TestUtils;
using Xunit;
using static FlinkNet.Tests.Runtime.Io.Network.Buffers.BufferBuilderTestUtils;
using static FlinkNet.Tests.Runtime.Io.Network.Partition.InputChannelTestUtils;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition.Consumer;

/// <summary>Tests for the <see cref="LocalInputChannel"/>.</summary>
public class LocalInputChannelTest
{
    private static readonly CheckpointOptions Unaligned = CheckpointOptions.Unaligned(
        CheckpointType.Checkpoint, CheckpointStorageLocationReference.Default);

    [Fact]
    public void TestNoDataPersistedAfterReceivingAlignedBarrier()
    {
        var barrier = new CheckpointBarrier(
            1L,
            0L,
            CheckpointOptions.AlignedWithTimeout(
                CheckpointType.Checkpoint, CheckpointStorageLocationReference.Default, 123L));
        BufferConsumer barrierHolder = EventSerializer.ToBufferConsumer(barrier, hasPriority: false);
        BufferConsumer data = CreateFilledFinishedBufferConsumer(1);

        var stateWriter = new RecordingChannelStateWriter();
        LocalInputChannel channel = new InputChannelBuilder
        {
            PartitionManager =
                new TestingResultPartitionManager(CreateResultSubpartitionView(barrierHolder, data)),
            StateWriter = stateWriter,
        }.BuildLocalChannel(CreateSingleInputGate());
        channel.RequestSubpartitions();

        // pull AC barrier
        Assert.NotNull(channel.GetNextBuffer());

        // pretend that alignment timed out
        stateWriter.Start(barrier.Id, barrier.CheckpointOptions);
        channel.CheckpointStarted(barrier);

        // pull data. PORT NOTE: Java forgets that the barrier blocks the subpartition, and so it gets no
        // data.
        Assert.Null(channel.GetNextBuffer());
        channel.ResumeConsumption();
        Assert.True(channel.GetNextBuffer()!.Buffer.IsBuffer);
        Assert.Empty(stateWriter.AddedInput); // no data should be persisted after receiving a barrier
    }

    /// <summary>
    /// Tests the consumption of multiple subpartitions via local input channels.
    ///
    /// <para>Multiple producer tasks produce pipelined partitions, which are consumed by multiple tasks via
    /// local input channels.</para>
    /// </summary>
    [Fact]
    public void TestConcurrentConsumeMultiplePartitions()
    {
        // Config
        const int Parallelism = 32;
        const int ProducerBufferPoolSize = Parallelism + 1;
        // PORT NOTE: Java uses 1024 buffers of 32 KiB, which takes much longer.
        const int NumberOfBuffersPerChannel = 128;
        const int BufferSize = 64;

        // Setup
        var networkBuffers = new NetworkBufferPool(
            (Parallelism * ProducerBufferPoolSize) + (Parallelism * Parallelism), BufferSize);
        var partitionManager = new ResultPartitionManager();
        var threads = new List<TestThread>();
        try
        {
            // Create all partitions
            PipelinedResultPartition[] partitions =
            [
                .. Enumerable.Range(0, Parallelism).Select(_ => new ResultPartitionBuilder
                {
                    NumberOfSubpartitions = Parallelism,
                    PartitionManager = partitionManager,
                    BufferPoolFactory = () => networkBuffers.CreateBufferPool(
                        ProducerBufferPoolSize, ProducerBufferPoolSize, Parallelism, int.MaxValue, 0),
                }.Build()),
            ];
            foreach (PipelinedResultPartition partition in partitions)
            {
                // Create a buffer pool for this partition
                partition.Setup();
            }

            // Submit producer tasks
            for (int i = 0; i < Parallelism; i++)
            {
                PipelinedResultPartition partition = partitions[i];
                // Random buffer to channel ordering
                int[] channelIndexes = [.. Enumerable.Range(0, Parallelism * NumberOfBuffersPerChannel)
                    .Select(n => n % Parallelism)];
                new Random(i).Shuffle(channelIndexes);
                threads.Add(TestThread.Start(() => Produce(partition, channelIndexes, BufferSize)));
            }

            // Submit consumer
            ResultPartitionID[] partitionIds = [.. partitions.Select(partition => partition.PartitionId)];
            for (int i = 0; i < Parallelism; i++)
            {
                var indexSet = new ResultSubpartitionIndexSet(i);
                threads.Add(TestThread.Start(() => Consume(
                    partitionManager,
                    partitionIds,
                    indexSet,
                    networkBuffers.CreateBufferPool(Parallelism, Parallelism),
                    NumberOfBuffersPerChannel)));
            }

            threads.ForEach(thread => thread.Sync());
        }
        finally
        {
            networkBuffers.DestroyAllBufferPools();
            networkBuffers.Destroy();
        }
    }

    private static void Produce(PipelinedResultPartition partition, int[] channelIndexes, int bufferSize)
    {
        bool success = false;
        try
        {
            byte[] record = new byte[bufferSize];
            foreach (int channelIndex in channelIndexes)
            {
                partition.EmitRecord(record, channelIndex);
            }
            partition.Finish();
            success = true;
        }
        finally
        {
            if (!success)
            {
                partition.Release();
            }
        }
    }

    private static void Consume(
        ResultPartitionManager partitionManager,
        ResultPartitionID[] partitionIds,
        ResultSubpartitionIndexSet indexSet,
        IBufferPool bufferPool,
        int expectedNumberOfBuffersPerChannel)
    {
        using SingleInputGate inputGate = new SingleInputGateBuilder
        {
            NumberOfChannels = partitionIds.Length,
            BufferPoolFactory = () => bufferPool,
        }.Build();
        SetupInputGate(
            inputGate,
            [
                .. partitionIds.Select((partitionId, i) => new InputChannelBuilder
                {
                    ChannelIndex = i,
                    SubpartitionIndexSet = indexSet,
                    PartitionManager = partitionManager,
                    PartitionId = partitionId,
                }.BuildLocalChannel(inputGate)),
            ]);

        // One counter per input channel. Expect the same number of buffers from each channel.
        int[] numberOfBuffersPerChannel = new int[partitionIds.Length];
        while (inputGate.GetNext() is { } next)
        {
            if (next.IsBuffer)
            {
                next.Buffer.RecycleBuffer();
                numberOfBuffersPerChannel[next.ChannelInfo.InputChannelIdx]++;
            }
        }
        Assert.All(
            numberOfBuffersPerChannel, number => Assert.Equal(expectedNumberOfBuffersPerChannel, number));
    }

    [Fact]
    public void TestPartitionRequestExponentialBackoff()
    {
        // Config
        const int InitialBackoff = 500;
        const int MaxBackoff = 3000;

        // Setup
        var partitionId = new ResultPartitionID();
        var partitionManager = new TestingResultPartitionManager(
            () => throw new PartitionNotFoundException(partitionId));

        // An open gate would retrigger the request itself.
        SingleInputGate inputGate = CreateSingleInputGate();
        inputGate.Dispose();
        LocalInputChannel ch = new InputChannelBuilder
        {
            PartitionId = partitionId,
            PartitionManager = partitionManager,
            InitialBackoff = InitialBackoff,
            MaxBackoff = MaxBackoff,
        }.BuildLocalChannel(inputGate);

        // Initial request
        ch.RequestSubpartitions();
        Assert.Equal(1, partitionManager.Counter);

        // Request subpartition and verify that the actual requests are delayed. Start with initial backoff,
        // then keep doubling, and cap at max.
        var delays = new List<int>();
        void RunAtOnce(Action request, TimeSpan delay)
        {
            delays.Add((int)delay.TotalMilliseconds);
            request();
        }
        for (int i = 0; i < 4; i++)
        {
            Assert.False(ch.HasError);
            ch.RetriggerSubpartitionRequest(RunAtOnce);
        }
        Assert.Equal([InitialBackoff, 1000, 2000, MaxBackoff], delays);
        Assert.Equal(5, partitionManager.Counter);

        // Exception after backoff is greater than the maximum backoff.
        Assert.Throws<PartitionNotFoundException>(ch.GetNextBuffer);
    }

    [Fact]
    public void TestProducerFailedException()
    {
        PipelinedResultPartition partition = PartitionTestUtils.CreatePartition(
            ResultPartitionType.Pipelined);
        IResultSubpartitionView view =
            partition.AllPartitions[0].CreateReadView(new NoOpBufferAvailabilityListener());
        partition.Release(new Exception("Expected test exception"));
        Assert.Equal("Expected test exception", view.GetFailureCause()!.Message);

        LocalInputChannel channel = CreateLocalInputChannel(CreateSingleInputGate(), view);
        channel.RequestSubpartitions();

        // Should throw an instance of CancelTaskException.
        Assert.Throws<CancelTaskException>(channel.GetNextBuffer);
    }

    /// <summary>Tests that <see cref="LocalInputChannel.RequestSubpartitions"/> throws
    /// <see cref="PartitionNotFoundException"/> if the result partition was not registered in
    /// <see cref="ResultPartitionManager"/> and no backoff.</summary>
    [Fact]
    public void TestPartitionNotFoundExceptionWhileRequestingPartition()
    {
        LocalInputChannel localChannel = new InputChannelBuilder
        {
            PartitionManager = new ResultPartitionManager(),
        }.BuildLocalChannel(CreateSingleInputGate());

        Assert.Equal(
            localChannel.PartitionId,
            Assert.Throws<PartitionNotFoundException>(localChannel.RequestSubpartitions).PartitionId);
    }

    /// <summary>Tests that the gate retriggers the request if the result partition was not registered, and
    /// that it finds a partition that is registered later.</summary>
    [Fact]
    public async Task TestRetriggerPartitionRequestWhilePartitionNotFound()
    {
        var partitionManager = new ResultPartitionManager();
        PipelinedResultPartition partition = PartitionTestUtils.CreatePartition(
            new NetworkBufferPool(10, 128), ResultPartitionType.Pipelined, 1, partitionManager);

        using SingleInputGate inputGate = CreateSingleInputGate();
        LocalInputChannel localChannel = new InputChannelBuilder
        {
            PartitionId = partition.PartitionId,
            PartitionManager = partitionManager,
            InitialBackoff = 1,
            MaxBackoff = 1_000_000,
        }.BuildLocalChannel(inputGate);
        inputGate.SetInputChannels(localChannel);
        Assert.Null(inputGate.RetriggeredLocalRequests);
        localChannel.RequestSubpartitions();

        // The timer should be initialized at the first time of retriggering partition request.
        Assert.NotNull(inputGate.RetriggeredLocalRequests);

        // not in Java: the partition is registered in the meantime
        Assert.Null(localChannel.SubpartitionView);
        partition.Setup();
        partition.EmitRecord([42], 0);
        await inputGate.GetAvailableFuture().OrTimeout();
        Assert.NotNull(localChannel.SubpartitionView);
        Assert.Equal(1, inputGate.PollNext()!.Size);
        partition.Release();
    }

    /// <summary>Not in Java: a closed gate doesn't request the partition again.</summary>
    [Fact]
    public async Task TestReleaseWhileWaitingForRetriggeredRequest()
    {
        SingleInputGate inputGate = CreateSingleInputGate();
        var partitionManager = new TestingResultPartitionManager(
            () => throw new PartitionNotFoundException(new ResultPartitionID()));
        LocalInputChannel localChannel = new InputChannelBuilder
        {
            PartitionManager = partitionManager,
            InitialBackoff = 50,
            MaxBackoff = 50,
        }.BuildLocalChannel(inputGate);
        inputGate.SetInputChannels(localChannel);

        localChannel.RequestSubpartitions();
        inputGate.Dispose();
        Assert.True(inputGate.RetriggeredLocalRequests!.IsCancellationRequested);

        await Task.Delay(150);
        Assert.Equal(1, partitionManager.Counter);
        Assert.False(localChannel.HasError);
    }

    /// <summary>Tests that <see cref="LocalInputChannel.RetriggerSubpartitionRequest"/> would throw
    /// <see cref="PartitionNotFoundException"/> which is set onto the input channel then.</summary>
    [Fact]
    public void TestChannelErrorWhileRetriggeringRequest()
    {
        LocalInputChannel localChannel = new InputChannelBuilder
        {
            PartitionManager = new ResultPartitionManager(),
        }.BuildLocalChannel(CreateSingleInputGate());

        localChannel.RetriggerSubpartitionRequest((request, _) => request());

        Assert.Equal(
            localChannel.PartitionId,
            Assert.Throws<PartitionNotFoundException>(localChannel.CheckError).PartitionId);
    }

    /// <summary>
    /// Verifies that concurrent release via the SingleInputGate and re-triggering of a partition request
    /// works smoothly.
    ///
    /// <list type="bullet">
    ///   <item>SingleInputGate acquires its request lock and tries to release all registered channels. When
    /// releasing a   channel, it needs to acquire the channel's shared request-release lock.</item>
    ///   <item>If a LocalInputChannel concurrently retriggers a partition request via
    ///   <see cref="ResultPartitionManager"/> and the partition is not found, it needs to acquire the input
    /// gate's   request lock.</item>
    /// </list>
    /// </summary>
    [Fact]
    public void TestConcurrentReleaseAndRetriggerPartitionRequest()
    {
        SingleInputGate gate = CreateSingleInputGate();
        using var isRequesting = new ManualResetEventSlim();
        LocalInputChannel channel = new InputChannelBuilder
        {
            PartitionManager = new TestingResultPartitionManager(() =>
            {
                // Sleep here a little to give the releaser thread time to acquire the input gate lock. We
                // throw the exception to retrigger the request.
                isRequesting.Set();
                Thread.Sleep(100);
                throw new PartitionNotFoundException(new ResultPartitionID());
            }),
            InitialBackoff = 1,
            MaxBackoff = 1,
        }.BuildLocalChannel(gate);
        gate.SetInputChannels(channel);

        TestThread requester = TestThread.Start(channel.RequestSubpartitions);
        isRequesting.Wait();
        TestThread releaser = TestThread.Start(gate.Dispose);

        releaser.Sync();
        requester.Sync();
        Assert.True(channel.IsReleased);
    }

    /// <summary>Tests that reading from a channel when after the partition has been released are handled and
    /// don't lead to a <see cref="NullReferenceException"/>.</summary>
    [Fact]
    public void TestGetNextAfterPartitionReleased()
    {
        IResultSubpartitionView subpartitionView = CreateResultSubpartitionView(addBuffer: false);
        LocalInputChannel channel = CreateLocalInputChannel(CreateSingleInputGate(), subpartitionView);

        // not in Java
        Assert.Throws<InvalidOperationException>(channel.GetNextBuffer);

        channel.RequestSubpartitions();
        Assert.Null(channel.GetNextBuffer());

        // release the subpartition view
        subpartitionView.ReleaseAllResources();
        Assert.Throws<CancelTaskException>(channel.GetNextBuffer);

        channel.ReleaseAllResources();
        Assert.Null(channel.GetNextBuffer());

        // not in Java
        Assert.Throws<InvalidOperationException>(channel.RequestSubpartitions);
    }

    /// <summary>Tests that <see cref="LocalInputChannel.ResumeConsumption"/> throws an exception if the
    /// channel was released.</summary>
    [Fact]
    public void TestUnblockReleasedChannel()
    {
        LocalInputChannel localChannel = new InputChannelBuilder().BuildLocalChannel(CreateSingleInputGate());

        localChannel.ReleaseAllResources();
        Assert.Throws<InvalidOperationException>(localChannel.ResumeConsumption);
        Assert.Throws<InvalidOperationException>(localChannel.AcknowledgeAllRecordsProcessed);
    }

    [Fact]
    public void TestAnnounceBufferSize()
    {
        // given: Initialized local input channel.
        LocalInputChannel localChannel =
            CreateLocalInputChannel(CreateSingleInputGate(), CreateResultSubpartitionView(addBuffer: true));
        localChannel.RequestSubpartitions();

        localChannel.AnnounceBufferSize(10);

        // when: Release all resources.
        localChannel.ReleaseAllResources();

        // then: Announcement buffer size should lead to exception.
        Assert.Throws<InvalidOperationException>(() => localChannel.AnnounceBufferSize(12));
    }

    [Fact]
    public void TestEnqueueAvailableChannelWhenResuming()
    {
        PipelinedResultPartition parent = PartitionTestUtils.CreatePartition(ResultPartitionType.Pipelined);
        ResultSubpartition subpartition = parent.AllPartitions[0];
        SingleInputGate inputGate = CreateSingleInputGate();
        LocalInputChannel channel = CreateLocalInputChannel(
            inputGate, subpartition.CreateReadView(new NoOpBufferAvailabilityListener()));
        inputGate.SetInputChannels(channel);
        channel.RequestSubpartitions();

        // Block the subpartition
        subpartition.Add(
            EventSerializer.ToBufferConsumer(
                new CheckpointBarrier(1, 1, CheckpointOptions.ForCheckpointWithDefaultLocation()),
                hasPriority: false));
        Assert.NotNull(channel.GetNextBuffer());

        // Add more data
        subpartition.Add(CreateFilledFinishedBufferConsumer(4096));
        subpartition.Flush();

        // No buffer since the subpartition is blocked.
        Assert.Null(inputGate.PollNext());

        // Resumption makes the subpartition available.
        channel.ResumeConsumption();
        Assert.True(inputGate.PollNext()!.IsBuffer);
    }

    [Fact]
    public void TestCheckpointingInflightData()
    {
        PipelinedResultPartition parent = PartitionTestUtils.CreatePartition(ResultPartitionType.Pipelined);
        ResultSubpartition subpartition = parent.AllPartitions[0];

        var stateWriter = new RecordingChannelStateWriter();
        LocalInputChannel channel = CreateLocalInputChannel(
            CreateSingleInputGate(),
            subpartition.CreateReadView(new NoOpBufferAvailabilityListener()),
            stateWriter);
        channel.RequestSubpartitions();

        stateWriter.Start(0, Unaligned);
        var barrier = new CheckpointBarrier(0, 123L, Unaligned);
        channel.CheckpointStarted(barrier);

        // add 1 buffer before barrier and 1 buffer afterwards. Only the first buffer should be written.
        subpartition.Add(CreateFilledFinishedBufferConsumer(1));
        Assert.NotNull(channel.GetNextBuffer());

        subpartition.Add(EventSerializer.ToBufferConsumer(barrier, hasPriority: true));
        Assert.NotNull(channel.GetNextBuffer());

        subpartition.Add(CreateFilledFinishedBufferConsumer(2));
        Assert.NotNull(channel.GetNextBuffer());

        Assert.Equal([1], stateWriter.GetAddedInput(channel.ChannelInfo).Select(buffer => buffer.Size));
    }

    [Fact]
    public void TestAnnounceNewBufferSize()
    {
        // given: Configured LocalInputChannel and pipelined subpartition.
        PipelinedResultPartition parent = new ResultPartitionBuilder { NumberOfSubpartitions = 2 }.Build();
        ResultSubpartition subpartition0 = parent.AllPartitions[0];
        ResultSubpartition subpartition1 = parent.AllPartitions[1];

        LocalInputChannel channel0 = CreateLocalInputChannel(
            CreateSingleInputGate(), subpartition0.CreateReadView(new NoOpBufferAvailabilityListener()));
        LocalInputChannel channel1 = CreateLocalInputChannel(
            CreateSingleInputGate(), subpartition1.CreateReadView(new NoOpBufferAvailabilityListener()));
        channel0.RequestSubpartitions();
        channel1.RequestSubpartitions();

        // and: Preferable buffer size is default value.
        Assert.Equal(int.MaxValue, subpartition0.Add(CreateFilledFinishedBufferConsumer(16)));
        Assert.Equal(int.MaxValue, subpartition1.Add(CreateFilledFinishedBufferConsumer(16)));

        // when: Announce the different buffer size for different channels via LocalInputChannel.
        channel0.AnnounceBufferSize(9);
        channel1.AnnounceBufferSize(20);

        // then: The corresponded subpartitions have the new size.
        Assert.Equal(9, subpartition0.Add(CreateFilledFinishedBufferConsumer(16)));
        Assert.Equal(20, subpartition1.Add(CreateFilledFinishedBufferConsumer(16)));
    }

    [Fact]
    public void TestReceivingBuffersInUseBeforeSubpartitionViewInitialization()
    {
        // given: Local input channel without initialized subpartition view.
        LocalInputChannel localChannel = CreateLocalInputChannel(
            CreateSingleInputGate(),
            CreateResultSubpartitionView(
                CreateFilledFinishedBufferConsumer(4096),
                CreateFilledFinishedBufferConsumer(4096),
                CreateFilledFinishedBufferConsumer(4096)));

        // then: Buffers in use should be equal to 0 until subpartition view initialization.
        Assert.Equal(0, localChannel.GetBuffersInUseCount());

        // when: The subpartition view is initialized.
        localChannel.RequestSubpartitions();

        // then: Buffers in use should show correct value.
        Assert.Equal(3, localChannel.GetBuffersInUseCount());
    }

    [Fact]
    public void TestGetBuffersInUseCountIncludesToBeConsumedBuffers()
    {
        // given: Local input channel with recovered buffers
        LocalInputChannel localChannel = CreateLocalInputChannel(
            CreateSingleInputGate(),
            CreateResultSubpartitionView(
                CreateFilledFinishedBufferConsumer(4096), CreateFilledFinishedBufferConsumer(4096)),
            IChannelStateWriter.NoOp,
            32,
            32,
            32);

        // then: Before requesting subpartitions, buffers in use should include recovered buffers
        Assert.Equal(3, localChannel.GetBuffersInUseCount());
        Assert.Equal(3, localChannel.UnsynchronizedGetNumberOfQueuedBuffers());

        // when: The subpartition view is initialized (adds 2 more buffers from the view)
        localChannel.RequestSubpartitions();

        // then: Buffers in use should include both recovered and subpartition view buffers
        Assert.Equal(5, localChannel.GetBuffersInUseCount());
        Assert.Equal(5, localChannel.UnsynchronizedGetNumberOfQueuedBuffers());
    }

    [Fact]
    public void TestGetNextBufferWithMigratedRecoveredBuffers()
    {
        // given: LocalInputChannel with recovered buffers migrated from RecoveredInputChannel
        IResultSubpartitionView view = CreateResultSubpartitionView(
            CreateFilledFinishedBufferConsumer(30), CreateFilledFinishedBufferConsumer(40));
        LocalInputChannel channel =
            CreateLocalInputChannel(CreateSingleInputGate(), view, IChannelStateWriter.NoOp, 10, 20);

        // then: Can read recovered buffers even before RequestSubpartitions()
        BufferAndAvailability? first = channel.GetNextBuffer();
        Assert.Equal(10, first!.Buffer.Size);
        Assert.True(first.MoreAvailable);
        Assert.Equal(int.MinValue, first.SequenceNumber);

        // not in Java: the last one tells if there is data in the subpartition
        channel.RequestSubpartitions();
        BufferAndAvailability? second = channel.GetNextBuffer();
        Assert.Equal(20, second!.Buffer.Size);
        Assert.True(second.MoreAvailable);
        Assert.Equal(int.MinValue + 1, second.SequenceNumber);

        BufferAndAvailability? third = channel.GetNextBuffer();
        Assert.Equal(30, third!.Buffer.Size);
        Assert.Equal(0, third.SequenceNumber);
    }

    /// <summary>Not in Java: without data in the subpartition, the last recovered buffer is the
    /// end.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestLastRecoveredBuffer(bool requestSubpartitions)
    {
        LocalInputChannel channel = CreateLocalInputChannel(
            CreateSingleInputGate(), CreateResultSubpartitionView(), IChannelStateWriter.NoOp, 10);
        if (requestSubpartitions)
        {
            channel.RequestSubpartitions();
        }

        BufferAndAvailability? next = channel.GetNextBuffer();
        Assert.Equal(10, next!.Buffer.Size);
        Assert.False(next.MoreAvailable);
    }

    /// <summary>Verifies that checkpointStarted persists the recovered buffers as inflight data.</summary>
    [Fact]
    public void TestCheckpointStartedPersistsRecoveredBuffers()
    {
        // given: Local input channel with recovered buffers
        var stateWriter = new RecordingChannelStateWriter();
        LocalInputChannel channel = CreateLocalInputChannel(
            CreateSingleInputGate(), CreateResultSubpartitionView(), stateWriter, 10, 20, 30);

        // when: Checkpoint is started
        stateWriter.Start(1L, Unaligned);
        channel.CheckpointStarted(new CheckpointBarrier(1L, 0L, Unaligned));

        // then: All 3 recovered buffers should be persisted as inflight data
        IReadOnlyList<IBuffer> persistedBuffers = stateWriter.GetAddedInput(channel.ChannelInfo);
        Assert.Equal([10, 20, 30], persistedBuffers.Select(buffer => buffer.Size));

        // not in Java: both the writer and the channel hold the buffers
        channel.ReleaseAllResources();
        Assert.All(persistedBuffers, buffer => Assert.False(buffer.IsRecycled));
        stateWriter.Reset();
        Assert.All(persistedBuffers, buffer => Assert.True(buffer.IsRecycled));
        Assert.Equal(0, channel.GetBuffersInUseCount());
    }

    /// <summary>Not in Java: a recovered buffer belongs to the inflight data only once, also if it is read
    /// before the barrier of the channel arrives.</summary>
    [Fact]
    public void TestRecoveredBuffersArePersistedOnlyOnce()
    {
        var stateWriter = new RecordingChannelStateWriter();
        (LocalInputChannel channel, ResultSubpartition subpartition) =
            CreateChannelWithRecoveredBuffers(stateWriter, 10, 20);
        stateWriter.Start(1L, Unaligned);
        channel.CheckpointStarted(new CheckpointBarrier(1L, 0L, Unaligned));

        subpartition.Add(CreateFilledFinishedBufferConsumer(30));
        foreach (int size in (int[])[10, 20, 30])
        {
            Assert.Equal(size, channel.GetNextBuffer()!.Buffer.Size);
        }

        Assert.Equal(
            [10, 20, 30], stateWriter.GetAddedInput(channel.ChannelInfo).Select(buffer => buffer.Size));
    }

    [Fact]
    public void TestPriorityEventConsumedBeforeRecoveredBuffers()
    {
        (LocalInputChannel channel, ResultSubpartition subpartition) =
            CreateChannelWithRecoveredBuffers(new RecordingChannelStateWriter(), 10, 20);

        // when: A priority event (barrier) arrives while recovered buffers are still pending
        subpartition.Add(
            EventSerializer.ToBufferConsumer(new CheckpointBarrier(1L, 0L, Unaligned), hasPriority: true));
        channel.NotifyPriorityEvent(0);

        // then: The first buffer returned should be the priority event (barrier), not recovered data
        Assert.True(channel.GetNextBuffer()!.HasPriority);

        // And the next buffers should be the recovered data
        BufferAndAvailability? second = channel.GetNextBuffer();
        Assert.True(second!.Buffer.IsBuffer);
        Assert.Equal(10, second.Buffer.Size);
    }

    [Fact]
    public void TestPriorityEventFailsFastWhenSubpartitionViewIsNull()
    {
        // given: Local input channel with recovered buffers but NO subpartition view initialized
        LocalInputChannel channel = CreateLocalInputChannel(
            CreateSingleInputGate(), CreateResultSubpartitionView(), IChannelStateWriter.NoOp, 10);

        // Do NOT call channel.RequestSubpartitions()
        channel.NotifyPriorityEvent(0);

        InvalidOperationException exception =
            Assert.Throws<InvalidOperationException>(channel.GetNextBuffer);
        Assert.Contains("No subpartition view available", exception.Message);
    }

    [Fact]
    public void TestPriorityEventFailsFastWhenNonPriorityBufferReturned()
    {
        (LocalInputChannel channel, ResultSubpartition subpartition) =
            CreateChannelWithRecoveredBuffers(IChannelStateWriter.NoOp, 10);

        // Add a non-priority data buffer to the subpartition
        subpartition.Add(CreateFilledFinishedBufferConsumer(32));
        channel.NotifyPriorityEvent(0);

        InvalidOperationException exception =
            Assert.Throws<InvalidOperationException>(channel.GetNextBuffer);
        Assert.Contains("Expected priority event", exception.Message);
    }

    [Fact]
    public void TestPriorityEventFailsFastWhenSubpartitionViewReturnsNull()
    {
        (LocalInputChannel channel, _) = CreateChannelWithRecoveredBuffers(IChannelStateWriter.NoOp, 10);

        // Do NOT add any buffer to the subpartition
        channel.NotifyPriorityEvent(0);

        InvalidOperationException exception =
            Assert.Throws<InvalidOperationException>(channel.GetNextBuffer);
        Assert.Contains("Expected priority event, but got null", exception.Message);
    }

    [Fact]
    public void TestMultipleConsecutivePriorityEvents()
    {
        (LocalInputChannel channel, ResultSubpartition subpartition) =
            CreateChannelWithRecoveredBuffers(new RecordingChannelStateWriter(), 10);

        // Add two priority events (barriers) to the subpartition
        subpartition.Add(
            EventSerializer.ToBufferConsumer(new CheckpointBarrier(1L, 0L, Unaligned), hasPriority: true));
        subpartition.Add(
            EventSerializer.ToBufferConsumer(new CheckpointBarrier(2L, 0L, Unaligned), hasPriority: true));
        channel.NotifyPriorityEvent(0);

        // First GetNextBuffer() should return the first barrier
        BufferAndAvailability? first = channel.GetNextBuffer();
        Assert.True(first!.HasPriority);
        Assert.True(first.MorePriorityEvents);

        // Second GetNextBuffer() should return the second barrier
        BufferAndAvailability? second = channel.GetNextBuffer();
        Assert.True(second!.HasPriority);
        Assert.False(second.MorePriorityEvents);

        // Third GetNextBuffer() should return the recovered data buffer
        BufferAndAvailability? third = channel.GetNextBuffer();
        Assert.True(third!.Buffer.IsBuffer);
        Assert.Equal(10, third.Buffer.Size);
    }

    [Fact]
    public void TestNextDataTypeCorrectedToRecoveredBufferType()
    {
        (LocalInputChannel channel, ResultSubpartition subpartition) =
            CreateChannelWithRecoveredBuffers(new RecordingChannelStateWriter(), 10);

        // Add a priority event followed by a data buffer in the subpartition
        subpartition.Add(
            EventSerializer.ToBufferConsumer(new CheckpointBarrier(1L, 0L, Unaligned), hasPriority: true));
        subpartition.Add(CreateFilledFinishedBufferConsumer(32));
        channel.NotifyPriorityEvent(0);

        // GetNextBuffer() returns the barrier
        BufferAndAvailability? result = channel.GetNextBuffer();
        Assert.True(result!.HasPriority);
        // The next data type should be corrected to the one of the recovered buffers, not whatever the
        // subpartition view reports.
        Assert.False(result.MorePriorityEvents);
        Assert.True(result.MoreAvailable);

        // The next buffer should be the recovered data (not the subpartition data)
        BufferAndAvailability? next = channel.GetNextBuffer();
        Assert.True(next!.Buffer.IsBuffer);
        Assert.Equal(10, next.Buffer.Size);
    }

    // ---------------------------------------------------------------------------------------------
    // Not in Java
    // ---------------------------------------------------------------------------------------------

    /// <summary>The recovered events are not part of the state.</summary>
    [Fact]
    public void TestRecoveredEventsAreNotPersisted()
    {
        var stateWriter = new RecordingChannelStateWriter();
        LocalInputChannel channel = new InputChannelBuilder
        {
            StateWriter = stateWriter,
            RecoveredBuffers =
            [
                BuildSomeBuffer(10),
                EventSerializer.ToBuffer(EndOfInputChannelStateEvent.Instance, hasPriority: false),
            ],
        }.BuildLocalChannel(CreateSingleInputGate());

        stateWriter.Start(1L, Unaligned);
        channel.CheckpointStarted(new CheckpointBarrier(1L, 0L, Unaligned));

        Assert.Equal([10], stateWriter.GetAddedInput(channel.ChannelInfo).Select(buffer => buffer.Size));
    }

    /// <summary>Data that comes after the end of a checkpoint is not part of its state.</summary>
    [Fact]
    public void TestCheckpointStopped()
    {
        var stateWriter = new RecordingChannelStateWriter();
        (LocalInputChannel channel, ResultSubpartition subpartition) =
            CreateChannelWithRecoveredBuffers(stateWriter);
        stateWriter.Start(1L, Unaligned);
        channel.CheckpointStarted(new CheckpointBarrier(1L, 0L, Unaligned));

        subpartition.Add(CreateFilledFinishedBufferConsumer(1));
        Assert.Equal(1, channel.GetNextBuffer()!.Buffer.Size);
        channel.CheckpointStopped(1L);
        subpartition.Add(CreateFilledFinishedBufferConsumer(2));
        Assert.Equal(2, channel.GetNextBuffer()!.Buffer.Size);

        Assert.Equal([1], stateWriter.GetAddedInput(channel.ChannelInfo).Select(buffer => buffer.Size));
    }

    [Fact]
    public void TestRequestSubpartitionsTwice()
    {
        var partitionManager = new TestingResultPartitionManager(new NoOpResultSubpartitionView());
        LocalInputChannel channel = new InputChannelBuilder
        {
            PartitionManager = partitionManager,
        }.BuildLocalChannel(CreateSingleInputGate());

        channel.RequestSubpartitions();
        channel.RequestSubpartitions();

        Assert.Equal(1, partitionManager.Counter);
        Assert.Throws<InvalidOperationException>(
            () => channel.RetriggerSubpartitionRequest((request, _) => request()));
        Assert.Equal(1, partitionManager.Counter);
    }

    /// <summary>The task can be canceled while the partition is requested.</summary>
    [Fact]
    public void TestReleaseWhileRequestingSubpartitions()
    {
        var view = new TestingResultSubpartitionView(
            new NoOpBufferAvailabilityListener(), [BuildSomeBuffer(1)]);
        LocalInputChannel? channel = null;
        channel = new InputChannelBuilder
        {
            PartitionManager = new TestingResultPartitionManager(() =>
            {
                channel!.ReleaseAllResources();
                return view;
            }),
        }.BuildLocalChannel(CreateSingleInputGate());

        channel.RequestSubpartitions();

        Assert.True(view.IsReleased);
        Assert.Null(channel.SubpartitionView);
        Assert.Null(channel.GetNextBuffer());
    }

    [Fact]
    public void TestPeekNextBufferSubpartitionId()
    {
        // it is known if there is only one
        LocalInputChannel channel;
        foreach (int subpartition in new[] { 0, 3 })
        {
            channel = new InputChannelBuilder
            {
                SubpartitionIndexSet = new ResultSubpartitionIndexSet(subpartition),
            }.BuildLocalChannel(CreateSingleInputGate());
            Assert.Equal(subpartition, channel.PeekNextBufferSubpartitionId());
        }

        var view = new TestingResultSubpartitionView(new NoOpBufferAvailabilityListener(), [])
        {
            NextSubpartitionId = 1,
        };
        channel = new InputChannelBuilder
        {
            SubpartitionIndexSet = new ResultSubpartitionIndexSet(0, 2),
            PartitionManager = new TestingResultPartitionManager(view),
        }.BuildLocalChannel(CreateSingleInputGate());
        Assert.Throws<InvalidOperationException>(() => channel.PeekNextBufferSubpartitionId());
        channel.RequestSubpartitions();
        Assert.Equal(1, channel.PeekNextBufferSubpartitionId());

        channel.ReleaseAllResources();
        Assert.Equal(-1, channel.PeekNextBufferSubpartitionId());
        channel.SetError(new IOException("test"));
        Assert.Throws<IOException>(() => channel.PeekNextBufferSubpartitionId());
    }

    /// <summary>The channel skips buffers without data, but counts them.</summary>
    [Fact]
    public void TestEmptyBuffers()
    {
        IBuffer[] buffers = [BuildSomeBuffer(1), BuildSomeBuffer(1), BuildSomeBuffer(10)];
        buffers[0].Size = 0;
        buffers[1].Size = 0;
        InputChannelMetrics metrics = CreateUnregisteredMetrics();
        LocalInputChannel channel = new InputChannelBuilder
        {
            PartitionManager = new TestingResultPartitionManager(
                new TestingResultSubpartitionView(new NoOpBufferAvailabilityListener(), buffers)),
            Metrics = metrics,
        }.BuildLocalChannel(CreateSingleInputGate());
        channel.RequestSubpartitions();

        Assert.Same(buffers[2], channel.GetNextBuffer()!.Buffer);

        Assert.Equal([true, true, false], buffers.Select(buffer => buffer.IsRecycled));
        Assert.Equal(3, metrics.NumBuffersInLocalCounter.Count);
        Assert.Equal(10, metrics.NumBytesInLocalCounter.Count);
        Assert.Null(channel.GetNextBuffer());
    }

    [Fact]
    public void TestPriorityEventNotifiesGate()
    {
        (LocalInputChannel channel, ResultSubpartition subpartition) =
            CreateChannelWithRecoveredBuffers(IChannelStateWriter.NoOp, 10);
        SingleInputGate inputGate = channel.InputGate;
        var barrier = new CheckpointBarrier(1L, 0L, Unaligned);
        subpartition.Add(EventSerializer.ToBufferConsumer(barrier, hasPriority: true));
        Assert.False(inputGate.GetPriorityEventAvailableFuture().IsCompleted);

        channel.NotifyPriorityEvent(0);

        Assert.True(inputGate.GetPriorityEventAvailableFuture().IsCompleted);
        BufferOrEvent next = inputGate.PollNext()!;
        Assert.Equal(barrier, next.Event);
        Assert.True(next.HasPriority);
        Assert.False(inputGate.GetPriorityEventAvailableFuture().IsCompleted);
        Assert.Equal(10, inputGate.PollNext()!.Size);
    }

    [Fact]
    public void TestResumeConsumptionWithoutData()
    {
        (LocalInputChannel channel, ResultSubpartition subpartition) =
            CreateChannelWithRecoveredBuffers(IChannelStateWriter.NoOp);
        SingleInputGate inputGate = channel.InputGate;
        subpartition.Add(
            EventSerializer.ToBufferConsumer(
                new CheckpointBarrier(1, 1, CheckpointOptions.ForCheckpointWithDefaultLocation()),
                hasPriority: false));
        Assert.True(inputGate.PollNext()!.IsEvent);
        Assert.Null(inputGate.PollNext());

        channel.ResumeConsumption();

        Assert.False(inputGate.GetAvailableFuture().IsCompleted);
    }

    [Fact]
    public void TestSendTaskEventAfterError()
    {
        LocalInputChannel channel = new InputChannelBuilder().BuildLocalChannel(CreateSingleInputGate());
        var error = new IOException("test");
        channel.SetError(error);

        Assert.Same(error, Assert.Throws<IOException>(() => channel.SendTaskEvent(new TestTaskEvent())));
    }

    private static SingleInputGate CreateSingleInputGate() => new SingleInputGateBuilder().Build();

    private static LocalInputChannel CreateLocalInputChannel(
        SingleInputGate inputGate,
        IResultSubpartitionView view,
        IChannelStateWriter? stateWriter = null,
        params int[] recoveredBufferSizes)
    {
        LocalInputChannel channel = new InputChannelBuilder
        {
            PartitionManager = new TestingResultPartitionManager(view),
            StateWriter = stateWriter ?? IChannelStateWriter.NoOp,
            RecoveredBuffers = [.. recoveredBufferSizes.Select(BuildSomeBuffer)],
        }.BuildLocalChannel(inputGate);
        inputGate.SetInputChannels(channel);
        return channel;
    }

    private static (LocalInputChannel Channel, ResultSubpartition Subpartition)
        CreateChannelWithRecoveredBuffers(
            IChannelStateWriter stateWriter, params int[] recoveredBufferSizes)
    {
        PipelinedResultPartition parent = PartitionTestUtils.CreatePartition(ResultPartitionType.Pipelined);
        ResultSubpartition subpartition = parent.AllPartitions[0];
        LocalInputChannel channel = CreateLocalInputChannel(
            CreateSingleInputGate(),
            subpartition.CreateReadView(new NoOpBufferAvailabilityListener()),
            stateWriter,
            recoveredBufferSizes);
        channel.RequestSubpartitions();
        return (channel, subpartition);
    }
}
