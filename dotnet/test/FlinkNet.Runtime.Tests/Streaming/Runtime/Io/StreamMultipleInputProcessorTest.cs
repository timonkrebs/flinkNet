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
using Xunit;
using static FlinkNet.Streaming.Runtime.Io.DataInputStatus;

namespace FlinkNet.Tests.Streaming.Runtime.Io;

/// <summary>Tests for <see cref="StreamMultipleInputProcessor"/>. Not in Java, where only the tests of tasks
/// cover it.</summary>
public class StreamMultipleInputProcessorTest
{
    private readonly List<int> _readInputs = [];

    [Fact]
    public void TestReadsAvailableInputsInTurn()
    {
        TestInputProcessor[] inputs = CreateInputs(3);
        using StreamMultipleInputProcessor processor = CreateProcessor(inputs);

        ProcessInputs(processor, 6);
        Assert.Equal([2, 0, 1, 2, 0, 1], _readInputs);

        // The second input has nothing for a while, and doesn't stop the others.
        _readInputs.Clear();
        inputs[1].Status = NothingAvailable;
        ProcessInputs(processor, 3);
        Assert.Equal([2, 0, 1], _readInputs);
        inputs[1].Status = MoreAvailable;
        ProcessInputs(processor, 3);
        Assert.Equal([2, 0, 2], _readInputs.Skip(3));

        // As soon as it has data again, it gets its turn.
        inputs[1].Available.SetResult();
        ProcessInputs(processor, 4);
        Assert.Equal([0, 1, 2, 0], _readInputs.Skip(6));
    }

    [Fact]
    public void TestIsAvailableIfOneInputIsAvailable()
    {
        TestInputProcessor[] inputs = CreateInputs(2);
        using StreamMultipleInputProcessor processor = CreateProcessor(inputs);
        Assert.True(processor.GetAvailableFuture().IsCompleted);

        inputs[0].Status = NothingAvailable;
        inputs[1].Status = NothingAvailable;
        Assert.Equal(MoreAvailable, processor.ProcessInput());
        Assert.Equal(NothingAvailable, processor.ProcessInput());

        Task available = processor.GetAvailableFuture();
        Assert.False(available.IsCompleted);
        Assert.Equal(NothingAvailable, processor.ProcessInput());
        Assert.Equal(2, _readInputs.Count);

        inputs[1].Available.SetResult();
        inputs[1].Status = MoreAvailable;
        Assert.True(available.IsCompleted);
        Assert.Equal(MoreAvailable, processor.ProcessInput());
        Assert.Equal(1, _readInputs[^1]);
    }

    [Fact]
    public void TestOnlyWaitsForSelectedAndUnfinishedInputs()
    {
        TestInputProcessor[] inputs = CreateInputs(3);
        var selectable = new TestInputSelectable { Selection = InputSelection.First };
        using StreamMultipleInputProcessor processor = CreateProcessor(inputs, selectable);

        inputs[0].Status = NothingAvailable;
        Assert.Equal(NothingAvailable, processor.ProcessInput());
        Assert.Equal([0], _readInputs);
        Task available = processor.GetAvailableFuture();
        inputs[1].Available.SetResult();
        Assert.False(available.IsCompleted);
        inputs[0].Available.SetResult();
        Assert.True(available.IsCompleted);

        // The first input ends.
        inputs[0].Status = EndOfData;
        selectable.Selection = InputSelection.Second;
        Assert.Equal(MoreAvailable, processor.ProcessInput());
        inputs[0].Status = EndOfInput;
        inputs[1].Status = NothingAvailable;
        inputs[1].Available = new TaskCompletionSource();
        Assert.Equal(MoreAvailable, processor.ProcessInput());
        Assert.Equal(NothingAvailable, processor.ProcessInput());
        Assert.Equal([0, 0, 1, 0], _readInputs);
        Assert.False(processor.GetAvailableFuture().IsCompleted);
    }

    /// <summary>The first selection must not be made too early, because operators only know it when they have
    /// been opened.</summary>
    [Fact]
    public void TestAsksForFirstSelectionWhenInputIsRead()
    {
        TestInputProcessor[] inputs = CreateInputs(2);
        var selectable = new TestInputSelectable { Selection = InputSelection.All };
        using StreamMultipleInputProcessor processor = CreateProcessor(inputs, selectable);
        Assert.Equal(0, selectable.NumSelections);
        Assert.True(processor.GetAvailableFuture().IsCompleted);

        selectable.Selection = InputSelection.First;
        ProcessInputs(processor, 3);
        Assert.Equal([0, 0, 0], _readInputs);
        Assert.Equal(4, selectable.NumSelections);
    }

    [Fact]
    public void TestIsAvailableOnceAllInputsAreFinished()
    {
        TestInputProcessor[] inputs = CreateInputs(1);
        using StreamMultipleInputProcessor processor = CreateProcessor(inputs);

        inputs[0].Status = EndOfInput;
        Assert.Equal(EndOfInput, processor.ProcessInput());
        Assert.True(processor.GetAvailableFuture().IsCompleted);
        Assert.Equal(NothingAvailable, processor.ProcessInput());
        Assert.Single(_readInputs);
    }

    [Fact]
    public void TestSnapshotIsCompleteWhenThoseOfAllInputsAre()
    {
        TestInputProcessor[] inputs = CreateInputs(2);
        using StreamMultipleInputProcessor processor = CreateProcessor(inputs);

        Task snapshot = processor.PrepareSnapshot(IChannelStateWriter.NoOp, 5);
        Assert.Equal([5L, 5L], inputs.Select(input => input.CheckpointId));
        inputs[1].Snapshot.SetResult();
        Assert.False(snapshot.IsCompleted);
        inputs[0].Snapshot.SetResult();
        Assert.True(snapshot.IsCompletedSuccessfully);
    }

    [Fact]
    public void TestDisposesAllInputsEvenIfOneFails()
    {
        TestInputProcessor[] inputs = CreateInputs(3);
        var first = new IOException("first");
        var second = new IOException("second");
        inputs[0].ErrorOnDispose = first;
        inputs[1].ErrorOnDispose = second;

        var exception = Assert.Throws<AggregateException>(CreateProcessor(inputs).Dispose);
        Assert.Equal([first, second], exception.InnerExceptions);
        Assert.True(inputs[2].IsDisposed);
    }

    private TestInputProcessor[] CreateInputs(int numInputs) =>
        [.. Enumerable.Range(0, numInputs).Select(i => new TestInputProcessor(() => _readInputs.Add(i)))];

    private static StreamMultipleInputProcessor CreateProcessor(
        TestInputProcessor[] inputs, IInputSelectable? selectable = null) =>
        new(new MultipleInputSelectionHandler(selectable, inputs.Length), inputs);

    private static void ProcessInputs(StreamMultipleInputProcessor processor, int numCalls)
    {
        for (int i = 0; i < numCalls; i++)
        {
            Assert.Equal(MoreAvailable, processor.ProcessInput());
        }
    }

    /// <summary>An input whose status is set by the test.</summary>
    private sealed class TestInputProcessor(Action onRead) : IStreamInputProcessor
    {
        public DataInputStatus Status { get; set; } = MoreAvailable;

        public TaskCompletionSource Available { get; set; } = new();

        public TaskCompletionSource Snapshot { get; } = new();

        public long? CheckpointId { get; private set; }

        public Exception? ErrorOnDispose { get; set; }

        public bool IsDisposed { get; private set; }

        public DataInputStatus ProcessInput()
        {
            onRead();
            return Status;
        }

        public Task GetAvailableFuture() => Available.Task;

        public Task PrepareSnapshot(IChannelStateWriter channelStateWriter, long checkpointId)
        {
            CheckpointId = checkpointId;
            return Snapshot.Task;
        }

        public void Dispose()
        {
            IsDisposed = true;
            if (ErrorOnDispose is not null)
            {
                throw ErrorOnDispose;
            }
        }
    }

    private sealed class TestInputSelectable : IInputSelectable
    {
        public required InputSelection Selection { get; set; }

        public int NumSelections { get; private set; }

        public InputSelection NextSelection()
        {
            NumSelections++;
            return Selection;
        }
    }
}
