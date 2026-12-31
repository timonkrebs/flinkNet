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

using System.Collections.Concurrent;
using FlinkNet.Api.Common.EventTime;
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.Connector.Source;
using FlinkNet.Api.Connector.Source.Lib;
using FlinkNet.Api.Connector.Source.Lib.Util;
using FlinkNet.Api.Tuples;
using FlinkNet.Configuration;
using FlinkNet.Core.Execution;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.Partitioner;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Tests.Runtime.TaskManager;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util;
using Xunit;
using NumberSequenceSplit = FlinkNet.Api.Connector.Source.Lib.NumberSequenceSource.NumberSequenceSplit;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

using Configuration = FlinkNet.Configuration.Configuration;
using NumberCoordinator = LocalSourceCoordinator<NumberSequenceSplit, ICollection<NumberSequenceSplit>>;
using Words = Tuple2<string, int>;

/// <summary>Not in Java: whole jobs that start with a source. Java tests this with a cluster in one
/// process.</summary>
public class SourceJobITCase
{
    private const int NumberOfWords = 7;

    private static readonly OperatorID SourceId = new(1, 3);

    private readonly SharedReference<ConcurrentQueue<string>> _results = new(new());

    private readonly SharedReference<ConcurrentQueue<Exception>> _failures = new(new());

    /// <summary>The tasks of the source that have read a record.</summary>
    private readonly SharedReference<ConcurrentDictionary<int, bool>> _readingTasks = new(new());

    /// <summary>The next number of each split in each checkpoint.</summary>
    private readonly SharedReference<ConcurrentDictionary<(long CheckpointId, string SplitId), long>>
        _positions = new(new());

    /// <summary>The readers ask for the next split as soon as they have finished one, until there is none
    /// left.</summary>
    [Fact]
    public void TestBoundedSource()
    {
        const int NumberOfRecords = 20_000;
        using var job = new LocalJob();
        AddJob(job, new TrackedSource(1, NumberOfRecords, 7, _positions), checkpoint: null);
        job.Start();
        job.WaitForSuccess();

        Assert.Equal(Count([(1, NumberOfRecords + 1)]), _results.Value.Order(StringComparer.Ordinal));
    }

    /// <summary>A job without an end fails, starts again from its last checkpoint, and is stopped with a
    /// savepoint. Every record counts exactly once.</summary>
    [Fact]
    public void TestRestartAndStopWithSavepoint()
    {
        var jobConfiguration = new Configuration();
        jobConfiguration.Set(CheckpointingOptions.CheckpointingInterval, TimeSpan.FromSeconds(1));
        var source = new TrackedSource(0, long.MaxValue - 1, 3, _positions);
        LocalJob.CompletedCheckpoint checkpoint;
        ICollection<NumberSequenceSplit> coordinatorCheckpoint;
        using (var job = new LocalJob { JobConfiguration = jobConfiguration })
        {
            NumberCoordinator coordinator = AddJob(job, source, checkpoint: null);
            job.Start();
            job.WaitUntilRunning();
            WaitUntilRecordsAreRead();
            job.TriggerCheckpoint(1);
            checkpoint = job.WaitForCheckpoint(1);
            coordinatorCheckpoint = coordinator.Checkpoints[1];
            job.NotifyCheckpointComplete(1);

            var failure = new IOException("broken");
            _failures.Value.Enqueue(failure);
            job.WaitForEnd();
            Assert.Contains(job.Tasks, task => task.ExecutionState == ExecutionState.Failed);
            job.AssertAllBuffersGivenBack();
        }
        Assert.Empty(_results.Value);
        // Two readers have one split each, and the last one still waits for a reader.
        Assert.Equal(2, _positions.Value.Count);
        Assert.Single(coordinatorCheckpoint);

        using (var job = new LocalJob
        {
            JobConfiguration = jobConfiguration,
            RestoredCheckpoint = checkpoint,
        })
        {
            AddJob(job, source, coordinatorCheckpoint);
            _readingTasks.Value.Clear();
            job.Start();
            job.WaitUntilRunning();
            WaitUntilRecordsAreRead();
            job.TriggerCheckpoint(2);
            job.WaitForCheckpoint(2);
            job.NotifyCheckpointComplete(2);

            job.TriggerCheckpoint(
                3,
                CheckpointOptions.AlignedNoTimeout(
                    SavepointType.Terminate(SavepointFormatType.Canonical),
                    CheckpointStorageLocationReference.Default));
            job.WaitForCheckpoint(3);
            Assert.All(job.Tasks, task => Assert.Equal(ExecutionState.Running, task.ExecutionState));
            job.NotifyCheckpointComplete(3);
            job.WaitForSuccess();
        }

        (long From, long To)[] splits =
        [
            .. new[] { "1", "2" }.Select(splitId => (
                source.Splits.Single(split => split.SplitId == splitId).From,
                _positions.Value[(3, splitId)])),
        ];
        Assert.All(splits, split => Assert.True(split.From < split.To));
        Assert.All(["1", "2"], splitId => Assert.True(
            _positions.Value[(1, splitId)] < _positions.Value[(2, splitId)]
                && _positions.Value[(2, splitId)] <= _positions.Value[(3, splitId)]));
        Assert.Equal(Count(splits), _results.Value.Order(StringComparer.Ordinal));
    }

    // ------------------------------------------------------------------------

    /// <summary>Adds the steps of a job that reads numbers, turns them into words and counts these.</summary>
    /// <param name="job">The job.</param>
    /// <param name="source">Creates the readers and the enumerator.</param>
    /// <param name="checkpoint">The state of the enumerator, or null for a new job.</param>
    private NumberCoordinator AddJob(
        LocalJob job, NumberSequenceSource source, ICollection<NumberSequenceSplit>? checkpoint)
    {
        var chain = new TestChain();
        chain.Main(
                SourceOperatorFactory.Create(source, WatermarkStrategy.NoWatermarks<long>()),
                LongSerializer.Instance,
                SourceId)
            .Chain(
                new StreamMap<long, Words>(new WordFunction(_failures, _readingTasks)),
                LocalJobITCase.WordSerializer)
            .Send(partitioner: new KeyGroupStreamPartitioner<Words, string>(
                LocalJobITCase.WordKey, LocalJob.MaxParallelism));
        LocalJob.Step sourceStep =
            job.AddStep("source", typeof(SourceOperatorStreamTask<long>), chain, parallelism: 2);
        LocalJobITCase.AddCountStep(job, sourceStep, new LocalJobITCase.CollectingOperator(_results));
        return new NumberCoordinator(
            sourceStep,
            SourceId,
            source.GetSplitSerializer(),
            context => checkpoint is null
                ? source.CreateEnumerator(context)
                : source.RestoreEnumerator(context, checkpoint));
    }

    /// <summary>Waits until both readers have a split and have read a record of it.</summary>
    private void WaitUntilRecordsAreRead() =>
        Assert.True(SpinWait.SpinUntil(() => _readingTasks.Value.Count == 2, TimeSpan.FromSeconds(60)));

    private static IEnumerable<string> Count(IEnumerable<(long From, long To)> splits)
    {
        var counts = new long[NumberOfWords];
        foreach ((long from, long to) in splits)
        {
            for (long number = from; number < to; number++)
            {
                counts[number % NumberOfWords]++;
            }
        }
        return counts.Select((count, i) => $"word{i}: {count}");
    }

    /// <summary>A source of numbers whose readers remember their position in each checkpoint.</summary>
    private sealed class TrackedSource(
        long from,
        long to,
        int numberOfSplits,
        SharedReference<ConcurrentDictionary<(long CheckpointId, string SplitId), long>> positions)
        : NumberSequenceSource(from, to)
    {
        public IList<NumberSequenceSplit> Splits => SplitNumberRange(From, To, numberOfSplits);

        protected override IList<NumberSequenceSplit> SplitNumberRange(long from, long to, int numSplits) =>
            base.SplitNumberRange(from, to, numberOfSplits);

        public override ISourceReader<long, NumberSequenceSplit> CreateReader(
            ISourceReaderContext readerContext) => new TrackedReader(readerContext, positions);
    }

    private sealed class TrackedReader(
        ISourceReaderContext context,
        SharedReference<ConcurrentDictionary<(long CheckpointId, string SplitId), long>> positions)
        : IteratorSourceReader<long, NumberSequenceIterator, NumberSequenceSplit>(context)
    {
        public override IList<NumberSequenceSplit> SnapshotState(long checkpointId)
        {
            IList<NumberSequenceSplit> splits = base.SnapshotState(checkpointId);
            foreach (NumberSequenceSplit split in splits)
            {
                positions.Value[(checkpointId, split.SplitId)] = split.From;
            }
            return splits;
        }
    }

    /// <summary>Turns numbers into words, and fails when the test wants it.</summary>
    private sealed class WordFunction(
        SharedReference<ConcurrentQueue<Exception>> failures,
        SharedReference<ConcurrentDictionary<int, bool>> readingTasks)
        : AbstractRichFunction, IMapFunction<long, Words>
    {
        public Words Map(long value)
        {
            if (failures.Value.TryDequeue(out Exception? failure))
            {
                throw failure;
            }
            readingTasks.Value.TryAdd(RuntimeContext.GetTaskInfo().IndexOfThisSubtask, true);
            return new Words($"word{value % NumberOfWords}", 1);
        }
    }
}
