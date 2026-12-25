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

using FlinkNet.Api.Connector.Source;
using FlinkNet.Api.Connector.Source.Lib;
using FlinkNet.Api.Connector.Source.Util.RateLimit;
using FlinkNet.Core.Io;
using Xunit;

namespace FlinkNet.Tests.Api.Connector.Source.Util.RateLimit;

using NumberSequenceSplit = NumberSequenceSource.NumberSequenceSplit;

/// <summary>Tests for the <see cref="RateLimitedSourceReader{T, TSplit}"/>. Java only tests it together with
/// the runtime.</summary>
public class RateLimitedSourceReaderTest
{
    private readonly TestingReaderOutput<long> _output = new();

    [Fact]
    public void TestRateLimit()
    {
        using ISourceReader<long, NumberSequenceSplit> reader =
            new RateLimitedSourceReader<long, NumberSequenceSplit>(
                new NumberSequenceSource(0, 0).CreateReader(new TestingReaderContext()),
                RateLimiterStrategy.PerCheckpoint(4).CreateRateLimiter(2));
        reader.Start();
        reader.AddSplits([new NumberSequenceSplit("1", 1, 5)]);
        reader.NotifyNoMoreSplits();

        Assert.Equal(InputStatus.NothingAvailable, PollWhileAvailable(reader));
        Assert.Equal([1, 2], _output.EmittedRecords);

        Task available = reader.IsAvailable();
        reader.NotifyCheckpointComplete(1);
        Assert.True(available.IsCompletedSuccessfully);
        Assert.Equal(InputStatus.NothingAvailable, PollWhileAvailable(reader));
        Assert.Equal([1, 2, 3, 4], _output.EmittedRecords);

        reader.NotifyCheckpointComplete(2);
        Assert.Equal(InputStatus.EndOfInput, PollWhileAvailable(reader));
        Assert.Equal([1, 2, 3, 4, 5], _output.EmittedRecords);
    }

    [Fact]
    public void TestAvailabilityOfActualReader()
    {
        using var reader = new RateLimitedSourceReader<long, NumberSequenceSplit>(
            new NumberSequenceSource(0, 0).CreateReader(new TestingReaderContext()), new NoOpRateLimiter());

        Task available = reader.IsAvailable();
        Assert.False(available.IsCompleted);

        reader.AddSplits([new NumberSequenceSplit("1", 1, 1)]);
        Assert.True(available.IsCompletedSuccessfully);
    }

    [Fact]
    public void TestOnlyPollAfterCheckingRate()
    {
        var actualReader = new RecordingReader();
        var reader = new RateLimitedSourceReader<long, NumberSequenceSplit>(
            actualReader, new NoOpRateLimiter());

        Assert.Equal(InputStatus.NothingAvailable, reader.PollNext(_output));
        Assert.Empty(actualReader.Calls);

        // the rate limiter is only asked once per record
        Assert.Same(reader.IsAvailable(), reader.IsAvailable());
        reader.PollNext(_output);
        reader.PollNext(_output);
        Assert.Equal(["IsAvailable", "PollNext"], actualReader.Calls);
    }

    [Fact]
    public void TestForwardCallsToActualReader()
    {
        var actualReader = new RecordingReader();
        var rateLimiter = new GatedRateLimiter(1);
        var reader = new RateLimitedSourceReader<long, NumberSequenceSplit>(actualReader, rateLimiter);

        reader.Start();
        reader.AddSplits([]);
        reader.NotifyNoMoreSplits();
        Assert.Same(actualReader.Snapshot, reader.SnapshotState(1));
        reader.HandleSourceEvents(new TestingSourceEvent());
        reader.PauseOrResumeSplits(["a"], ["b"]);
        reader.NotifyCheckpointComplete(2);
        reader.NotifyCheckpointAborted(3);
        reader.Dispose();

        Assert.Equal(
            [
                "Start", "AddSplits", "NotifyNoMoreSplits", "SnapshotState 1", "HandleSourceEvents",
                "PauseOrResumeSplits a b", "NotifyCheckpointComplete 2", "NotifyCheckpointAborted 3",
                "Dispose",
            ],
            actualReader.Calls);
    }

    [Fact]
    public void TestNullArguments()
    {
        var actualReader = new RecordingReader();
        var rateLimiter = new NoOpRateLimiter();

        Assert.Throws<ArgumentNullException>(
            () => new RateLimitedSourceReader<long, NumberSequenceSplit>(null!, rateLimiter));
        Assert.Throws<ArgumentNullException>(
            () => new RateLimitedSourceReader<long, NumberSequenceSplit>(actualReader, null!));
    }

    private InputStatus PollWhileAvailable(ISourceReader<long, NumberSequenceSplit> reader)
    {
        InputStatus status = InputStatus.NothingAvailable;
        while (status != InputStatus.EndOfInput && reader.IsAvailable().IsCompleted)
        {
            status = reader.PollNext(_output);
        }
        return status;
    }

    private sealed class RecordingReader : ISourceReader<long, NumberSequenceSplit>
    {
        public List<string> Calls { get; } = [];

        public IList<NumberSequenceSplit> Snapshot { get; } = [];

        public void Start() => Calls.Add("Start");

        public InputStatus PollNext(IReaderOutput<long> output)
        {
            Calls.Add("PollNext");
            return InputStatus.MoreAvailable;
        }

        public IList<NumberSequenceSplit> SnapshotState(long checkpointId)
        {
            Calls.Add($"SnapshotState {checkpointId}");
            return Snapshot;
        }

        public Task IsAvailable()
        {
            Calls.Add("IsAvailable");
            return Task.CompletedTask;
        }

        public void AddSplits(IList<NumberSequenceSplit> splits) => Calls.Add("AddSplits");

        public void NotifyNoMoreSplits() => Calls.Add("NotifyNoMoreSplits");

        public void HandleSourceEvents(ISourceEvent sourceEvent) => Calls.Add("HandleSourceEvents");

        public void PauseOrResumeSplits(
            ICollection<string> splitsToPause, ICollection<string> splitsToResume) =>
            Calls.Add($"PauseOrResumeSplits {splitsToPause.Single()} {splitsToResume.Single()}");

        public void NotifyCheckpointComplete(long checkpointId) =>
            Calls.Add($"NotifyCheckpointComplete {checkpointId}");

        public void NotifyCheckpointAborted(long checkpointId) =>
            Calls.Add($"NotifyCheckpointAborted {checkpointId}");

        public void Dispose() => Calls.Add("Dispose");
    }

    private sealed class TestingSourceEvent : ISourceEvent;
}
