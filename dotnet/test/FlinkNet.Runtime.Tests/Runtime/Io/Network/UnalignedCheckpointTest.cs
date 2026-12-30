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

using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Serialization;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.State;
using FlinkNet.Tests.Runtime.Checkpoint.Channel;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network;

/// <summary>Not in Java: tests that records which are overtaken by the barrier of a checkpoint are neither
/// lost nor processed twice, if the job restarts from this checkpoint.</summary>
public class UnalignedCheckpointTest
{
    private const long CheckpointId = 1;
    private const int NumberOfProducers = 2;
    private const int NumberOfRecords = 60;

    /// <param name="buffersReadBefore">The number of buffers that the consumer has read when the barrier
    /// arrives. The last one can end in the middle of a record.</param>
    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(5)]
    [InlineData(12)]
    public void TestRecordsInFlightAreProcessedExactlyOnce(int buffersReadBefore)
    {
        List<string>[] processed;
        byte[][] inputState;
        byte[][] outputState;
        int[] emitted = [25, 40];

        // the job fails after it has taken a checkpoint
        var consumerState = new RecordingChannelStateWriter();
        RecordingChannelStateWriter[] producerStates = [new(), new()];
        consumerState.Start(CheckpointId, Unaligned());
        Array.ForEach(producerStates, state => state.Start(CheckpointId, Unaligned()));
        using (var job = new Job(consumerState, producerStates))
        {
            job.Gate.FinishReadRecoveredState();
            job.ReadRecoveredState();
            job.Gate.RequestPartitions();

            job.Emit(0, 0, 25);
            job.Emit(1, 0, 20);
            for (int i = 0; i < buffersReadBefore; i++)
            {
                job.Read(job.Gate.PollNext()!);
            }

            // the barrier of the first producer overtakes its records, but not those of the second one
            job.EmitBarrier(0);
            Assert.IsType<CheckpointBarrier>(job.Gate.PollNext()!.Event);
            job.Gate.CheckpointStarted(Barrier());
            processed = [.. job.Received.Select(records => records.ToList())];
            for (int i = 0; i < NumberOfProducers; i++)
            {
                consumerState.AddInputData(
                    CheckpointId,
                    job.Gate.GetChannel(i).ChannelInfo,
                    startSeqNum: -1,
                    job.Deserializers[i].GetUnconsumedBuffer());
            }

            job.Emit(1, 20, 40);
            for (int i = 0; i < 4; i++)
            {
                job.Read(job.Gate.PollNext()!);
            }
            job.EmitBarrier(1);
            Assert.IsType<CheckpointBarrier>(job.Gate.PollNext()!.Event);
            job.Gate.CheckpointStopped(CheckpointId);

            inputState =
            [
                .. job.Gate.InputChannels.Select(
                    channel => GetBytes(consumerState.GetAddedInput(channel.ChannelInfo))),
            ];
            outputState =
            [
                .. producerStates.Select(
                    (state, i) => GetBytes(
                        state.GetAddedOutput(job.Partitions[i].AllPartitions[0].SubpartitionInfo))),
            ];
            consumerState.Reset();
            Array.ForEach(producerStates, state => state.Reset());
        }
        Assert.All(outputState, state => Assert.NotEmpty(state));
        Assert.NotEmpty(inputState[1]);

        // the job restarts, and every producer goes on after the last record before its barrier
        IChannelStateWriter noState = IChannelStateWriter.NoOp;
        using (var job = new Job(noState, [noState, noState]))
        {
            for (int i = 0; i < NumberOfProducers; i++)
            {
                job.Restore(i, inputState[i], outputState[i]);
            }
            job.Gate.FinishReadRecoveredState();
            job.ReadRecoveredState();
            job.Gate.RequestPartitions();
            for (int i = 0; i < NumberOfProducers; i++)
            {
                job.Emit(i, emitted[i], NumberOfRecords);
                job.Partitions[i].Finish();
            }
            while (!job.Gate.IsFinished)
            {
                BufferOrEvent next = job.Gate.PollNext()!;
                if (next.IsBuffer)
                {
                    job.Read(next);
                }
            }

            for (int i = 0; i < NumberOfProducers; i++)
            {
                processed[i].AddRange(job.Received[i]);
            }
        }

        string[] expected = [.. Enumerable.Range(0, NumberOfRecords).Select(CreateRecord)];
        Assert.All(processed, records => Assert.Equal(expected, records));
    }

    /// <summary>Most records span two buffers.</summary>
    private static string CreateRecord(int number) => $"{number} {new string('x', number * 7 % 50)}";

    private static CheckpointOptions Unaligned() =>
        CheckpointOptions.Unaligned(CheckpointType.Checkpoint, CheckpointStorageLocationReference.Default);

    private static CheckpointBarrier Barrier() => new(CheckpointId, 0, Unaligned());

    private static byte[] GetBytes(IEnumerable<IBuffer> buffers) =>
        [.. buffers.SelectMany(buffer => buffer.GetReadableSpan().ToArray())];

    /// <summary>Two producers, and one consumer that reads the records of both.</summary>
    private sealed class Job : IDisposable
    {
        private readonly LocalExchange _exchange =
            new(numberOfBuffers: 1024, bufferSize: 64) { FloatingNetworkBuffersPerGate = 200 };

        private readonly RecordWriter<StringValue>[] _writers;

        public Job(IChannelStateWriter consumerState, IReadOnlyList<IChannelStateWriter> producerStates)
        {
            Partitions =
            [
                .. Enumerable.Range(0, NumberOfProducers)
                    .Select(_ => (PipelinedResultPartition)_exchange.CreatePartition(1)),
            ];
            _writers =
            [
                .. Partitions.Select(partition => new RecordWriterBuilder<StringValue>().Build(partition)),
            ];
            Gate = _exchange.CreateGate(
                new ResultSubpartitionIndexSet(0),
                [.. Partitions.Select(partition => partition.PartitionId)]);
            Deserializers =
            [
                .. Partitions.Select(_ => new SpillingAdaptiveSpanningRecordDeserializer<StringValue>(
                    [System.IO.Path.GetTempPath()])),
            ];
            Received = [.. Partitions.Select(_ => new List<string>())];

            Gate.SetChannelStateWriter(consumerState);
            for (int i = 0; i < NumberOfProducers; i++)
            {
                Partitions[i].SetChannelStateWriter(producerStates[i]);
            }
        }

        public PipelinedResultPartition[] Partitions { get; }

        public SingleInputGate Gate { get; }

        public SpillingAdaptiveSpanningRecordDeserializer<StringValue>[] Deserializers { get; }

        public List<string>[] Received { get; }

        public void Emit(int producer, int from, int to)
        {
            for (int number = from; number < to; number++)
            {
                _writers[producer].Emit(new StringValue(CreateRecord(number)));
            }
            _writers[producer].FlushAll();
        }

        public void EmitBarrier(int producer) =>
            _writers[producer].BroadcastEvent(Barrier(), isPriorityEvent: true);

        public void Restore(int producer, byte[] inputState, byte[] outputState)
        {
            PipelinedResultPartition partition = Partitions[producer];
            foreach (byte[] chunk in outputState.Chunk(64))
            {
                using BufferBuilder builder = partition.RequestBufferBuilderBlocking();
                builder.AppendAndCommit(chunk);
                builder.Finish();
                partition.AddRecovered(0, builder.CreateBufferConsumerFromBeginning());
            }
            partition.FinishReadRecoveredState(notifyAndBlockOnCompletion: false);

            var channel = (RecoveredInputChannel)Gate.GetChannel(producer);
            foreach (byte[] chunk in inputState.Chunk(64))
            {
                MemorySegment segment = MemorySegmentFactory.Wrap(chunk);
                channel.OnRecoveredStateBuffer(
                    new NetworkBuffer(
                        segment, FreeingBufferRecycler.Instance, BufferDataType.DataBuffer, chunk.Length));
            }
        }

        public void ReadRecoveredState()
        {
            while (!Gate.GetStateConsumedFuture().IsCompleted)
            {
                if (Gate.PollNext() is { } next)
                {
                    Read(next);
                }
            }
        }

        public void Read(BufferOrEvent next)
        {
            Assert.True(next.IsBuffer);
            int channel = next.ChannelInfo.InputChannelIdx;
            Deserializers[channel].SetNextBuffer(next.Buffer!);
            DeserializationResult result;
            do
            {
                var record = new StringValue();
                result = Deserializers[channel].GetNextRecord(record);
                if (result.IsFullRecord())
                {
                    Received[channel].Add(record.ToString());
                }
            }
            while (!result.IsBufferConsumed());
        }

        public void Dispose()
        {
            foreach (SpillingAdaptiveSpanningRecordDeserializer<StringValue> deserializer in Deserializers)
            {
                deserializer.Clear();
            }
            Gate.Dispose();
            foreach (RecordWriter<StringValue> writer in _writers)
            {
                writer.Dispose();
            }
            foreach (PipelinedResultPartition partition in Partitions)
            {
                partition.Release();
                partition.Dispose();
            }
            _exchange.AssertAllBuffersGivenBack();
            _exchange.Dispose();
        }
    }
}
