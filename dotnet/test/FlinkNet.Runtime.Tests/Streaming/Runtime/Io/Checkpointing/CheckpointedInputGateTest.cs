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
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Serialization;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Runtime.Io.Checkpointing;
using FlinkNet.Streaming.Runtime.Tasks.Mailbox;
using FlinkNet.Tests.Runtime.Checkpoint.Channel;
using FlinkNet.Tests.Runtime.Io.Network.Buffers;
using FlinkNet.Tests.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util.Clocks;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Io.Checkpointing;

/// <summary><see cref="CheckpointedInputGate"/> test.</summary>
public class CheckpointedInputGateTest
{
    [Fact]
    public void TestUpstreamResumedUponEndOfRecovery()
    {
        const int numberOfChannels = 11;
        SingleInputGate inputGate = CreateInputGate(numberOfChannels);
        using var gate = new CheckpointedInputGate(
            inputGate,
            new CheckpointBarrierTracker(
                numberOfChannels,
                new TestCheckpointableTask(),
                SystemClock.Instance,
                enableCheckpointAfterTasksFinished: true),
            new TestMailbox(),
            IUpstreamRecoveryTracker.ForInputGate(inputGate));

        Assert.Null(gate.PollNext());
        for (int channelIndex = 0; channelIndex < numberOfChannels - 1; channelIndex++)
        {
            Enqueue(gate, channelIndex, EndOfOutputChannelStateEvent.Instance);
            BufferOrEvent? bufferOrEvent = gate.PollNext();
            while (bufferOrEvent?.Event is EndOfOutputChannelStateEvent && !gate.AllChannelsRecovered)
            {
                bufferOrEvent = gate.PollNext();
            }

            Assert.Null(bufferOrEvent); // should align (block all channels)
            Assert.Equal(0, NumResumptions());
        }

        Enqueue(gate, numberOfChannels - 1, EndOfOutputChannelStateEvent.Instance);
        Assert.IsType<EndOfOutputChannelStateEvent>(gate.PollNext()?.Event);
        Assert.True(gate.AllChannelsRecovered);
        Assert.Equal(numberOfChannels, NumResumptions());

        // should only be a single event no matter of what is the number of channels
        Assert.Null(gate.PollNext());

        int NumResumptions() =>
            Enumerable.Range(0, numberOfChannels).Sum(index => GetChannel(gate, index).NumResumptions);
    }

    /// <summary>
    /// This tests a scenario where an older triggered checkpoint, was cancelled and a newer checkpoint was
    /// triggered very quickly after the cancellation. It can happen that a task can receive first the more
    /// recent checkpoint barrier and later the obsoleted one. This can happen for many reasons (for example
    /// Source tasks not running, or just a race condition with notifyCheckpointAborted RPCs) and Task should
    /// be able to handle this properly. In FLINK-21104 the problem was that this obsoleted checkpoint barrier
    /// was causing a checkState to fail.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestPersisting(bool drainGate)
    {
        const long checkpointId = 2L;
        const long obsoleteCheckpointId = 1L;

        var validatingHandler = new ValidatingCheckpointHandler(checkpointId);
        var stateWriter = new RecordingChannelStateWriter();
        SingleInputGate inputGate = CreateInputGate(3, stateWriter);
        using var gate = new CheckpointedInputGate(
            inputGate,
            new TestBarrierHandlerFactory(validatingHandler).Create(inputGate, stateWriter),
            new TestMailbox(),
            IUpstreamRecoveryTracker.ForInputGate(inputGate));

        // enqueue first checkpointId before obsoleteCheckpointId, so that we never trigger
        // and also never cancel the obsoleteCheckpointId
        EnqueueBuffer(0);
        Enqueue(gate, 0, Barrier(checkpointId));
        EnqueueBuffer(0);
        EnqueueBuffer(1);
        Enqueue(gate, 1, Barrier(obsoleteCheckpointId));
        EnqueueBuffer(1);
        EnqueueBuffer(2);

        Assert.Equal(0, validatingHandler.TriggeredCheckpointCounter);

        // trigger checkpoint
        gate.PollNext();
        Assert.Equal(1, validatingHandler.TriggeredCheckpointCounter);

        AssertAddedInputSizes(1, 2, 1);

        EnqueueBuffer(0);
        EnqueueBuffer(1);
        EnqueueBuffer(2);

        Drain();
        AssertAddedInputSizes(1, 3, 2);

        Enqueue(gate, 1, Barrier(checkpointId));
        EnqueueBuffer(1);

        // Another obsoleted barrier that should be ignored
        Enqueue(gate, 2, Barrier(obsoleteCheckpointId));
        EnqueueBuffer(2);

        Drain();
        AssertAddedInputSizes(1, 3, 3);

        Enqueue(gate, 2, Barrier(checkpointId));
        EnqueueBuffer(2);

        Drain();
        AssertAddedInputSizes(1, 3, 3);

        void EnqueueBuffer(int channelIndex) =>
            GetChannel(gate, channelIndex).OnBuffer(BufferBuilderTestUtils.BuildSomeBuffer());

        void Drain()
        {
            while (drainGate && gate.PollNext() is not null)
            {
            }
        }

        void AssertAddedInputSizes(params int[] sizes) =>
            Assert.Equal(
                sizes,
                sizes.Select((_, index) => stateWriter.GetAddedInput(new InputChannelInfo(0, index)).Count));
    }

    /// <summary>Tests a priority notification happening right before cancellation. The mail would be
    /// processed while draining mailbox but can't pull any data anymore.</summary>
    [Fact]
    public async Task TestPriorityBeforeClose()
    {
        for (int repeat = 0; repeat < 100; repeat++)
        {
            SingleInputGate singleInputGate = CreateInputGate(2);
            var mailbox = new TaskMailboxImpl(Thread.CurrentThread);
            var mailboxExecutor = new MailboxExecutorImpl(mailbox, priority: 0);
            var validatingHandler = new ValidatingCheckpointHandler(1);
            using var gate = new CheckpointedInputGate(
                singleInputGate,
                new TestBarrierHandlerFactory(validatingHandler)
                    .Create(singleInputGate, IChannelStateWriter.NoOp),
                mailboxExecutor,
                IUpstreamRecoveryTracker.ForInputGate(singleInputGate));

            Enqueue(gate, 0, Barrier(1));
            Assert.Equal(1, mailbox.Size);

            // test the race condition
            // either priority event could be handled, then we expect a checkpoint to be triggered or closing
            // came first in which case we expect a CancelTaskException
            using var barrier = new Barrier(2);
            int delay = repeat * 100;
            Task canceler = Task.Run(() =>
            {
                barrier.SignalAndWait();
                // otherwise, closing would nearly always come first
                Thread.SpinWait(delay);
                singleInputGate.Dispose();
            });
            barrier.SignalAndWait();
            try
            {
                while (mailboxExecutor.TryYield())
                {
                }

                Assert.Equal(1, validatingHandler.TriggeredCheckpointCounter);
            }
            catch (CancelTaskException)
            {
            }

            await canceler.OrTimeout();
        }
    }

    // Not in Java.
    [Fact]
    public void TestIgnoresPriorityEventAfterMailboxIsClosed()
    {
        SingleInputGate inputGate = CreateInputGate(1);
        var mailbox = new TaskMailboxImpl(Thread.CurrentThread);
        using var gate = new CheckpointedInputGate(
            inputGate,
            new TestBarrierHandlerFactory(new ValidatingCheckpointHandler()).Create(inputGate),
            new MailboxExecutorImpl(mailbox, priority: 0));

        mailbox.Close();
        Enqueue(gate, 0, Barrier(1));

        Assert.IsType<CheckpointBarrier>(gate.PollNext()?.Event);
    }

    // Not in Java.
    [Fact]
    public void TestProcessesPriorityEventsWithoutData()
    {
        var target = new ValidatingCheckpointHandler();
        SingleInputGate inputGate = CreateInputGate(2);
        var mailbox = new TestMailbox();
        using var gate = new CheckpointedInputGate(
            inputGate, new TestBarrierHandlerFactory(target).Create(inputGate), mailbox);

        for (int checkpointId = 1; checkpointId <= 2; checkpointId++)
        {
            Assert.False(mailbox.HasMail);
            GetChannel(gate, 0).OnBuffer(BufferBuilderTestUtils.BuildSomeBuffer());
            Enqueue(gate, 0, Barrier(checkpointId));
            Enqueue(gate, 1, Barrier(checkpointId));

            // One mail processes both barriers. The buffer is left to the task.
            mailbox.RunNext();
            Assert.Equal(checkpointId, target.TriggeredCheckpointCounter);
            Assert.False(gate.CheckpointBarrierHandler.IsCheckpointPending);
            mailbox.RunAll();
            Assert.True(gate.PollNext()!.IsBuffer);
            Assert.Null(gate.PollNext());
        }
    }

    // Not in Java.
    [Fact]
    public void TestForwardsToInputGate()
    {
        SingleInputGate inputGate = new SingleInputGateBuilder { NumberOfChannels = 2 }.Build();
        TestInputChannel[] channels = TestInputChannel.CreateInputChannels(inputGate, 2);
        using var gate = new CheckpointedInputGate(
            inputGate,
            new TestBarrierHandlerFactory(new ValidatingCheckpointHandler()).Create(inputGate),
            new TestMailbox());

        channels[1].ReadEndOfData();
        channels[1].NotifyChannelNonEmpty();
        Assert.IsType<EndOfData>(gate.PollNext()?.Event);
        Assert.Equal([false, true], channels.Select(channel => channel.IsAcknowledged));

        foreach (TestInputChannel channel in channels)
        {
            channel.IsBlocked = true;
        }

        gate.ResumeGateConsumption();
        Assert.Equal([false, false], channels.Select(channel => channel.IsBlocked));
    }

    // Not in Java.
    [Fact]
    public void TestRejectsAnnouncementOfOtherEvents()
    {
        SingleInputGate inputGate = new SingleInputGateBuilder().Build();
        TestInputChannel channel = TestInputChannel.CreateInputChannels(inputGate, 1)[0];
        using var gate = new CheckpointedInputGate(
            inputGate,
            new TestBarrierHandlerFactory(new ValidatingCheckpointHandler()).Create(inputGate),
            new TestMailbox());

        channel.Read(
            EventSerializer.ToBuffer(
                new EventAnnouncement(EndOfPartitionEvent.Instance, 0), hasPriority: false));
        channel.NotifyChannelNonEmpty();

        var exception = Assert.Throws<InvalidOperationException>(gate.PollNext);
        Assert.Contains("EndOfPartitionEvent", exception.Message);
    }

    private static CheckpointBarrier Barrier(long barrierId) =>
        new(
            barrierId,
            barrierId,
            CheckpointOptions.Unaligned(
                CheckpointType.Checkpoint, CheckpointStorageLocationReference.Default));

    private static SingleInputGate CreateInputGate(
        int numberOfChannels, IChannelStateWriter? stateWriter = null)
    {
        SingleInputGate inputGate =
            new SingleInputGateBuilder { NumberOfChannels = numberOfChannels }.Build();
        inputGate.SetInputChannels(
            [.. Enumerable.Range(0, numberOfChannels)
                .Select(index => new RemoteTestInputChannel(inputGate, index, stateWriter))]);
        return inputGate;
    }

    private static RemoteTestInputChannel GetChannel(CheckpointedInputGate gate, int channelIndex) =>
        (RemoteTestInputChannel)gate.GetChannel(channelIndex);

    private static void Enqueue(CheckpointedInputGate gate, int channelIndex, AbstractEvent @event) =>
        GetChannel(gate, channelIndex)
            .OnBuffer(EventSerializer.ToBuffer(@event, hasPriority: @event is CheckpointBarrier));
}
