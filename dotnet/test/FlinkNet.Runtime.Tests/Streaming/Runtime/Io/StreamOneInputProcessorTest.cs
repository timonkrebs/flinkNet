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

using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.Io;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Tests.Streaming.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Io;

/// <summary>Tests for <see cref="StreamOneInputProcessor{TIn}"/>. Not in Java, where only the tests of tasks
/// cover it.</summary>
public class StreamOneInputProcessorTest
{
    private readonly TestInput _input = new();
    private readonly CollectingDataOutput<int> _output = new();
    private readonly RecordingEndOfInput _endOfInput = new();
    private readonly StreamOneInputProcessor<int> _processor;

    public StreamOneInputProcessorTest() =>
        _processor = new StreamOneInputProcessor<int>(_input, _output, _endOfInput);

    [Fact]
    public void TestIgnoresRecordsAfterEndOfData()
    {
        Assert.Equal(DataInputStatus.MoreAvailable, _processor.ProcessInput());
        Assert.Equal([1], _output.Values);
        Assert.Empty(_endOfInput.EndedInputs);

        // The ids of inputs start with 1.
        _input.Status = DataInputStatus.EndOfData;
        Assert.Equal(DataInputStatus.EndOfData, _processor.ProcessInput());
        Assert.Equal([1, 2], _output.Values);
        Assert.Equal([4], _endOfInput.EndedInputs);

        _input.Status = DataInputStatus.EndOfInput;
        Assert.Equal(DataInputStatus.EndOfInput, _processor.ProcessInput());
        Assert.Equal([1, 2], _output.Values);
        Assert.Single(_endOfInput.EndedInputs);
    }

    /// <summary>If a job is stopped without draining its data, the operators must not know about
    /// it.</summary>
    [Fact]
    public void TestOperatorsAreNotToldWhenJobIsStopped()
    {
        _input.Status = DataInputStatus.Stopped;
        Assert.Equal(DataInputStatus.Stopped, _processor.ProcessInput());
        Assert.Empty(_endOfInput.EndedInputs);
        Assert.Equal(DataInputStatus.Stopped, _processor.ProcessInput());
        Assert.Equal([1, 2], _output.Values);
    }

    [Fact]
    public void TestGoesOnAfterEndOfRecovery()
    {
        _input.Status = DataInputStatus.EndOfRecovery;
        Assert.Equal(DataInputStatus.MoreAvailable, _processor.ProcessInput());
        _input.Status = DataInputStatus.NothingAvailable;
        Assert.Equal(DataInputStatus.NothingAvailable, _processor.ProcessInput());
        Assert.Equal([1, 2], _output.Values);
    }

    [Fact]
    public void TestForwardsToInput()
    {
        Assert.Same(_input.Available, _processor.GetAvailableFuture());
        Assert.Same(_input.Available, _processor.PrepareSnapshot(IChannelStateWriter.NoOp, 5));
        Assert.Equal(5, _input.CheckpointId);
        _processor.Dispose();
        Assert.True(_input.IsDisposed);
    }

    /// <summary>An input that returns the numbers 1, 2, 3, … and a status that is set by the test.</summary>
    private sealed class TestInput : IStreamTaskInput<int>
    {
        private int _numRecords;

        public int InputIndex => 3;

        public DataInputStatus Status { get; set; } = DataInputStatus.MoreAvailable;

        public Task Available { get; } = new TaskCompletionSource().Task;

        public long? CheckpointId { get; private set; }

        public bool IsDisposed { get; private set; }

        public DataInputStatus EmitNext(IDataOutput<int> output)
        {
            output.EmitRecord(new StreamRecord<int>(++_numRecords));
            return Status;
        }

        public Task GetAvailableFuture() => Available;

        public Task PrepareSnapshot(IChannelStateWriter channelStateWriter, long checkpointId)
        {
            CheckpointId = checkpointId;
            return Available;
        }

        public void Dispose() => IsDisposed = true;
    }

    private sealed class RecordingEndOfInput : IBoundedMultiInput
    {
        public List<int> EndedInputs { get; } = [];

        public void EndInput(int inputId) => EndedInputs.Add(inputId);
    }
}
