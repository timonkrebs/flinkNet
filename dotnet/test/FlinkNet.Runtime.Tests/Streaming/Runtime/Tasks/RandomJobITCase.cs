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
using System.Diagnostics;
using FlinkNet.Api.Common;
using FlinkNet.Api.Common.EventTime;
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.Connector.Source;
using FlinkNet.Api.Connector.Source.Lib;
using FlinkNet.Api.Connector.Source.Lib.Util;
using FlinkNet.Api.Tuples;
using FlinkNet.Configuration;
using FlinkNet.Core.Execution;
using FlinkNet.Core.Io;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Scheduler.Strategy;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.TaskManager;
using FlinkNet.Streaming.Api;
using FlinkNet.Streaming.Api.Functions;
using FlinkNet.Streaming.Api.Functions.Co;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Operators.Co;
using FlinkNet.Streaming.Runtime.Partitioner;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Tests.Runtime.TaskManager;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util;
using FlinkNet.Util.Clocks;
using Xunit;
using NumberSequenceSplit = FlinkNet.Api.Connector.Source.Lib.NumberSequenceSource.NumberSequenceSplit;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

using CheckpointType = FlinkNet.Runtime.Checkpoint.CheckpointType;
using Configuration = FlinkNet.Configuration.Configuration;
using Entry = Tuple2<string, long>;
using ITimerService = FlinkNet.Streaming.Api.ITimerService;
using NumberCoordinator = LocalSourceCoordinator<NumberSequenceSplit, ICollection<NumberSequenceSplit>>;
using Publications = ConcurrentDictionary<(int Subtask, long CheckpointId), string>;

/// <summary>
/// Not in Java: random jobs that fail, are cancelled or are stopped with a savepoint at random moments. They
/// start again from their last checkpoint or savepoint until they have read everything. Nevertheless, every
/// record counts exactly once, and every result is published exactly once.
/// </summary>
public class RandomJobITCase
{
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    [InlineData(5)]
    [InlineData(6)]
    [InlineData(7)]
    [InlineData(8)]
    public void TestExactlyOnce(int seed) => new RandomJob(seed).Run();

    /// <summary>
    /// One or two sources of numbers, which are the time of the records, too. The second step adds up the
    /// numbers for each key and window of time. The last one publishes the results with each checkpoint.
    /// </summary>
    internal sealed class RandomJob
    {
        private const int MaxNumberOfDisturbedAttempts = 6;

        private readonly Random _random;
        private readonly SharedReference<Faults> _faults = new(new());
        private readonly SharedReference<Publications> _publications = new(new());

        private readonly Configuration _jobConfiguration = new();
        private readonly ExecutionConfig _executionConfig = new();
        private readonly Numbers[] _sources;
        private readonly int _numberOfKeys;
        private readonly int _sourceParallelism;
        private readonly int _windowParallelism;
        private readonly int _sinkParallelism;
        private readonly StreamPartitioner _resultPartitioner;
        private readonly int _bufferTimeout;
        private readonly int _bufferSize;
        private readonly int _numberOfBuffers;
        private readonly int _maxConcurrentCheckpoints;
        private readonly bool _isExactlyOnce;

        private readonly List<(LocalJob.Step Step, LocalJob.Step[] Inputs)> _steps = [];
        private readonly List<NumberCoordinator> _coordinators = [];

        private Snapshot? _latest;
        private long _lastCheckpointId;

        public RandomJob(int seed)
        {
            _random = new Random(seed);
            _numberOfKeys = _random.Next(1, 100);
            _sources =
            [
                .. Enumerable.Range(0, _random.Next(3) == 0 ? 2 : 1).Select(_ => new Numbers(
                    _random.Next(1_000, 15_000), _random.Next(1, 7), _random.Next(50, 1_000), _faults)),
            ];
            _sourceParallelism = _random.Next(1, 4);
            _windowParallelism = _random.Next(1, 4);
            _sinkParallelism = _random.Next(1, 4);
            _resultPartitioner = _random.Next(4) switch
            {
                0 => new RebalancePartitioner(),
                1 => new ShufflePartitioner(),
                2 => new BroadcastPartitioner(),
                _ => new KeyGroupStreamPartitioner<string, string>(
                    new TestKeySelector<string, string>(result => result), LocalJob.MaxParallelism),
            };
            _bufferTimeout = Choose(0, 1, 10, -1);
            _bufferSize = Choose(64, 256, 4096);
            _numberOfBuffers = _random.Next(150, 600);
            _maxConcurrentCheckpoints = _random.Next(1, 4);
            _isExactlyOnce = _random.Next(5) > 0;

            _jobConfiguration.Set(CheckpointingOptions.CheckpointingInterval, TimeSpan.FromSeconds(1));
            _jobConfiguration.Set(
                CheckpointingOptions.CheckpointingConsistencyMode,
                _isExactlyOnce ? CheckpointingMode.ExactlyOnce : CheckpointingMode.AtLeastOnce);
            _executionConfig.SetAutoWatermarkInterval(_random.Next(1, 20));
            _executionConfig.SetTaskCancellationInterval(10);
            if (_random.Next(2) == 0)
            {
                _executionConfig.EnableObjectReuse();
            }
            if (_random.Next(3) == 0)
            {
                _executionConfig.SetLatencyTrackingInterval(_random.Next(1, 10));
            }
        }

        /// <summary>Gets a line for each event, for the analysis of failures.</summary>
        public Action<string> Log { get; init; } = _ => { };

        public int NumberOfAttempts { get; private set; }

        public void Run()
        {
            Log($"{_sources.Length} sources of {string.Join('/', _sources.Select(source => source.To + 1))} "
                + $"records, {_numberOfKeys} keys, parallelism {_sourceParallelism}/{_windowParallelism}/"
                + $"{_sinkParallelism}, {_resultPartitioner}, {_numberOfBuffers} buffers of {_bufferSize} "
                + $"bytes, exactly once: {_isExactlyOnce}");
            while (!RunAttempt())
            {
            }
            AssertResults();
        }

        private T Choose<T>(params T[] values) => values[_random.Next(values.Length)];

        /// <summary>Starts the job from its last checkpoint.</summary>
        /// <returns>whether it has read everything</returns>
        private bool RunAttempt()
        {
            using var job = new LocalJob(_numberOfBuffers, _bufferSize)
            {
                JobConfiguration = _jobConfiguration,
                ExecutionConfig = _executionConfig,
                RestoredCheckpoint = _latest?.Tasks,
            };
            AddSteps(job);
            long cancelTime = long.MaxValue;
            long savepointTime = long.MaxValue;
            _faults.Value.Clear();
            if (NumberOfAttempts++ < MaxNumberOfDisturbedAttempts)
            {
                switch (_random.Next(6))
                {
                    case 0:
                        cancelTime = _random.Next(100);
                        break;
                    case 1:
                        savepointTime = _random.Next(100);
                        break;
                    case 2:
                        // the job can run to its end
                        break;
                    default:
                        _faults.Value.Prepare(_random);
                        break;
                }
            }
            Log($"attempt {NumberOfAttempts} from checkpoint {_latest?.Tasks.Id}, cancel at {cancelTime}, "
                + $"savepoint at {savepointTime}, {_faults.Value}");

            job.Start();
            bool isComplete = Supervise(job, cancelTime, savepointTime);
            job.WaitForEnd();
            job.AssertAllBuffersGivenBack();
            Assert.Empty(job.TaskManagerActions.FatalErrors);
            Assert.Empty(job.TaskManagerActions.FailedTasks);
            return isComplete;
        }

        // --------------------------------------------------------------------
        //  The job
        // --------------------------------------------------------------------

        private void AddSteps(LocalJob job)
        {
            _steps.Clear();
            _coordinators.Clear();
            for (int i = 0; i < _sources.Length; i++)
            {
                AddSource(job, i);
            }
            LocalJob.Step[] sources = [.. _steps.Select(step => step.Step)];

            var windows = new TestChain();
            TestChain.Operator<string> windowOperator = _sources.Length == 1
                ? windows.Main(
                    SimpleOperatorFactory.Of(
                        new KeyedProcessOperator<string, Entry, string>(new WindowFunction(_faults))),
                    StringSerializer.Instance,
                    new OperatorID(2, 0),
                    Entries.Serializer)
                : windows.Main(
                    SimpleOperatorFactory.Of(
                        new KeyedCoProcessOperator<string, Entry, Entry, string>(
                            new CoWindowFunction(_faults))),
                    StringSerializer.Instance,
                    new OperatorID(2, 0),
                    Entries.Serializer,
                    Entries.Serializer);
            windowOperator
                .With(config =>
                {
                    config.SetStateKeySerializer(StringSerializer.Instance);
                    for (int i = 0; i < _sources.Length; i++)
                    {
                        config.SetStatePartitioner(i, Entries.Key);
                    }
                })
                .Send(partitioner: _resultPartitioner.Copy(), bufferTimeout: _bufferTimeout);
            LocalJob.Step windowStep = job.AddStep(
                "windows",
                _sources.Length == 1
                    ? typeof(OneInputStreamTask<Entry, string>)
                    : typeof(TwoInputStreamTask<Entry, Entry, string>),
                windows,
                _windowParallelism,
                sources);
            _steps.Add((windowStep, sources));

            var sink = new TestChain();
            sink.Main(
                SimpleOperatorFactory.Of(new PublishingOperator(_publications, _faults)),
                StringSerializer.Instance,
                new OperatorID(3, 0),
                StringSerializer.Instance);
            LocalJob.Step sinkStep = job.AddStep(
                "sink", typeof(OneInputStreamTask<string, string>), sink, _sinkParallelism, windowStep);
            _steps.Add((sinkStep, [windowStep]));
        }

        private void AddSource(LocalJob job, int index)
        {
            Numbers source = _sources[index];
            var id = new OperatorID(1, index);
            var chain = new TestChain();
            chain.Main(
                    SourceOperatorFactory.Create(
                        source,
                        WatermarkStrategy.ForMonotonousTimestamps<long>()
                            .WithTimestampAssigner((value, _) => value)),
                    LongSerializer.Instance,
                    id)
                .Chain(
                    new StreamMap<long, Entry>(new KeyFunction(_numberOfKeys, index, _faults)),
                    Entries.Serializer,
                    new OperatorID(1, 10 + index))
                .Send(
                    partitioner: new KeyGroupStreamPartitioner<Entry, string>(
                        Entries.Key, LocalJob.MaxParallelism),
                    bufferTimeout: _bufferTimeout);
            LocalJob.Step step = job.AddStep(
                $"source {index}", typeof(SourceOperatorStreamTask<long>), chain, _sourceParallelism);
            _steps.Add((step, []));

            ICollection<NumberSequenceSplit>? restored = _latest?.Enumerators[index];
            _coordinators.Add(new NumberCoordinator(
                step,
                id,
                source.GetSplitSerializer(),
                context => restored is null
                    ? source.CreateEnumerator(context)
                    : source.RestoreEnumerator(context, restored)));
        }

        private void AssertResults()
        {
            var sums = new Dictionary<string, long>();
            for (int i = 0; i < _sources.Length; i++)
            {
                for (long number = _sources[i].From; number <= _sources[i].To; number++)
                {
                    string window = Windows.GetName(KeyFunction.GetKey(number, _numberOfKeys), number);
                    sums[window] = sums.GetValueOrDefault(window) + KeyFunction.GetValue(number, i);
                }
            }

            string[] results =
            [
                .. _publications.Value.Values.SelectMany(
                    results => results.Split('\n', StringSplitOptions.RemoveEmptyEntries)),
            ];
            if (_isExactlyOnce)
            {
                int copies = _resultPartitioner.IsBroadcast ? _sinkParallelism : 1;
                string[] expected = [.. sums.Select(sum => $"{sum.Key}={sum.Value}")];
                ILookup<string, string> published = results.ToLookup(result => result);
                string[] missing = [.. expected.Where(result => published[result].Count() < copies)];
                string[] unexpected = [.. results.Except(expected)];
                string[] repeated =
                    [.. expected.Where(result => published[result].Count() > copies)];
                Log($"missing: {string.Join(", ", missing)}");
                Log($"unexpected: {string.Join(", ", unexpected)}");
                Log($"repeated: {string.Join(", ", repeated)}");
                Assert.Empty(missing);
                Assert.Empty(unexpected);
                Assert.Empty(repeated);
            }
            else
            {
                // A window can have a second result, and records can count twice. Nothing may get lost.
                ILookup<string, long> published = results.Select(result => result.Split('='))
                    .ToLookup(result => result[0], result => long.Parse(result[1]));
                Assert.All(sums, sum => Assert.True(published[sum.Key].Max() >= sum.Value));
                Assert.Equal(sums.Count, published.Count);
            }
        }

        // --------------------------------------------------------------------
        //  What the JobManager does
        // --------------------------------------------------------------------

        /// <summary>Takes checkpoints until the job ends.</summary>
        /// <returns>whether it has read everything</returns>
        private bool Supervise(LocalJob job, long cancelTime, long savepointTime)
        {
            var pending = new SortedDictionary<long, PendingCheckpoint>();
            var clock = Stopwatch.StartNew();
            long nextCheckpoint = _random.Next(20);
            long? savepointId = null;
            while (true)
            {
                long now = clock.ElapsedMilliseconds;
                Assert.True(now < 60_000, $"The job hangs: {string.Join(", ", job.Tasks)}");
                if (job.FirstFailure is { } failure)
                {
                    Log($"  {now} ms: {failure.GetBaseException().Message}");
                    Assert.NotNull(ExceptionUtils.FindException<InjectedException>(failure));
                    return false;
                }
                if (now >= cancelTime || _faults.Value.IsStuck)
                {
                    Log($"  {now} ms: cancel");
                    job.Cancel();
                    return false;
                }

                HandleAnswers(job, pending);
                if (job.Tasks.All(IsFinished))
                {
                    Log($"  {now} ms: finished");
                    return savepointId is null;
                }
                if (savepointId is not null)
                {
                    if (!pending.ContainsKey(savepointId.Value) && _latest?.Tasks.Id != savepointId)
                    {
                        Log($"  {now} ms: savepoint {savepointId} has failed");
                        job.Cancel();
                        return false;
                    }
                }
                else if (now >= savepointTime && job.Tasks.All(
                    task => task.ExecutionState == ExecutionState.Running))
                {
                    Abort(job, pending, _ => true);
                    savepointId = TriggerCheckpoint(
                        job,
                        pending,
                        SavepointType.Suspend(Choose(
                            SavepointFormatType.Canonical, SavepointFormatType.Native)),
                        now + 10_000);
                }
                else
                {
                    Abort(job, pending, checkpoint => now >= checkpoint.Expiration);
                    if (now >= nextCheckpoint && pending.Count < _maxConcurrentCheckpoints
                        && job.Tasks.All(
                            task => IsFinished(task) || task.ExecutionState == ExecutionState.Running))
                    {
                        TriggerCheckpoint(
                            job,
                            pending,
                            CheckpointType.Checkpoint,
                            now + (_random.Next(10) == 0 ? _random.Next(5) : 2_000));
                        nextCheckpoint = now + _random.Next(20);
                    }
                }
                Thread.Sleep(_random.Next(2));
            }
        }

        private static bool IsFinished(RuntimeTask task) => task.ExecutionState == ExecutionState.Finished;

        /// <summary>Starts a checkpoint in all tasks that don't get it from other ones.</summary>
        private long TriggerCheckpoint(
            LocalJob job,
            SortedDictionary<long, PendingCheckpoint> pending,
            ISnapshotType type,
            long expiration)
        {
            long id = ++_lastCheckpointId;
            var checkpoint = new PendingCheckpoint(id, type.IsSavepoint, expiration);
            pending.Add(id, checkpoint);
            long timestamp = SystemClock.Instance.AbsoluteTimeMillis();
            var options = CheckpointOptions.ForConfig(
                type, CheckpointStorageLocationReference.Default, _isExactlyOnce, false, 0);
            HashSet<RuntimeTask> finished = [.. job.Tasks.Where(IsFinished)];
            foreach ((LocalJob.Step step, LocalJob.Step[] inputs) in _steps)
            {
                // Finished tasks have no state any more. If this holds for the whole step, its tasks don't
                // run again after a restart.
                TaskStateSnapshot state = step.Tasks.All(finished.Contains)
                    ? TaskStateSnapshot.FinishedOnRestore
                    : new TaskStateSnapshot();
                foreach (RuntimeTask task in step.Tasks.Where(finished.Contains))
                {
                    checkpoint.States.Add(task.ExecutionId.ExecutionVertexId, state);
                }

                if (step.Coordinator is { } coordinator)
                {
                    coordinator.Checkpoint(id, TriggerTasks);
                }
                else
                {
                    TriggerTasks();
                }

                void TriggerTasks()
                {
                    if (inputs.All(input => input.Tasks.All(finished.Contains)))
                    {
                        foreach (RuntimeTask task in step.Tasks.Where(task => !finished.Contains(task)))
                        {
                            task.TriggerCheckpointBarrier(id, timestamp, options);
                        }
                    }
                }
            }
            Log($"  {type} {id}, {finished.Count} tasks finished");
            return id;
        }

        private void HandleAnswers(LocalJob job, SortedDictionary<long, PendingCheckpoint> pending)
        {
            while (job.CheckpointResponder.Declined.TryDequeue(out TestCheckpointResponder.Decline? decline))
            {
                Log($"  {decline.CheckpointId} declined: {decline.Cause.Message}");
                Abort(job, pending, checkpoint => checkpoint.Id == decline.CheckpointId);
            }
            while (job.CheckpointResponder.Acknowledged.TryDequeue(
                out TestCheckpointResponder.Acknowledgement? acknowledgement))
            {
                if (pending.TryGetValue(acknowledgement.CheckpointId, out PendingCheckpoint? checkpoint))
                {
                    checkpoint.States.Add(
                        acknowledgement.Task.ExecutionVertexId,
                        acknowledgement.State ?? new TaskStateSnapshot());
                    if (checkpoint.States.Count == job.Tasks.Count)
                    {
                        Complete(job, pending, checkpoint);
                    }
                }
            }
        }

        private void Complete(
            LocalJob job, SortedDictionary<long, PendingCheckpoint> pending, PendingCheckpoint checkpoint)
        {
            long id = checkpoint.Id;
            _latest = new Snapshot(
                new LocalJob.CompletedCheckpoint(id, checkpoint.States),
                [.. _coordinators.Select(coordinator => coordinator.Checkpoints[id])]);
            pending.Remove(id);
            Abort(job, pending, other => other.Id < id);

            // a message can get lost
            bool isNotified = checkpoint.IsSavepoint || _random.Next(8) > 0;
            Log($"  {id} complete{(isNotified ? "" : ", without a message")}");
            if (isNotified)
            {
                job.NotifyCheckpointComplete(id);
            }
        }

        private void Abort(
            LocalJob job,
            SortedDictionary<long, PendingCheckpoint> pending,
            Func<PendingCheckpoint, bool> isAborted)
        {
            foreach (long id in pending.Values.Where(isAborted).Select(checkpoint => checkpoint.Id).ToList())
            {
                pending.Remove(id);
                Log($"  {id} aborted");
                job.NotifyCheckpointAborted(id, _latest?.Tasks.Id ?? 0);
            }
        }

        private sealed class PendingCheckpoint(long id, bool isSavepoint, long expiration)
        {
            public long Id { get; } = id;

            public bool IsSavepoint { get; } = isSavepoint;

            public long Expiration { get; } = expiration;

            public Dictionary<ExecutionVertexID, TaskStateSnapshot> States { get; } = [];
        }

        /// <summary>The state of the whole job.</summary>
        private sealed record Snapshot(
            LocalJob.CompletedCheckpoint Tasks,
            IReadOnlyList<ICollection<NumberSequenceSplit>> Enumerators);
    }

    // ------------------------------------------------------------------------
    //  Faults
    // ------------------------------------------------------------------------

    private sealed class InjectedException(string place) : Exception($"injected into {place}");

    /// <summary>Lets one call of a function fail, or wait until the task is cancelled.</summary>
    private sealed class Faults
    {
        private static readonly (string Place, int MaxCountdown)[] Places =
        [
            ("read", 10_000), ("map", 10_000), ("process", 10_000), ("timer", 1_000), ("publish", 1_000),
            ("open", 3), ("close", 3), ("finish", 3), ("snapshot", 10), ("commit", 10),
        ];

        private string? _place;
        private int _countdown;
        private bool _waits;
        private volatile bool _isStuck;

        public bool IsStuck => _isStuck;

        public void Clear()
        {
            _place = null;
            _isStuck = false;
        }

        public void Prepare(Random random)
        {
            (_place, int maxCountdown) = Places[random.Next(Places.Length)];
            _countdown = 1 + random.Next(maxCountdown);
            _waits = random.Next(4) == 0;
        }

        public void Check(string place, CancellationToken cancellationToken = default)
        {
            if (place != _place || Interlocked.Decrement(ref _countdown) != 0)
            {
                return;
            }
            if (!_waits)
            {
                throw new InjectedException(place);
            }
            _isStuck = true;
            if (cancellationToken.CanBeCanceled)
            {
                cancellationToken.WaitHandle.WaitOne();
                cancellationToken.ThrowIfCancellationRequested();
            }
            Thread.Sleep(Timeout.Infinite);
        }

        public override string ToString() =>
            _place is null ? "no fault" : $"{(_waits ? "wait" : "fail")} at {_place} #{_countdown}";
    }

    // ------------------------------------------------------------------------
    //  The functions of the job
    // ------------------------------------------------------------------------

    private static class Entries
    {
        public static readonly TypeSerializer<Entry> Serializer =
            TypeInformation.Of<Entry>().CreateSerializer(new SerializerConfigImpl());

        public static readonly TestKeySelector<Entry, string> Key = new(entry => entry.F0!);
    }

    /// <summary>A source of numbers that now and then has nothing for a moment.</summary>
    private sealed class Numbers(
        int count, int numberOfSplits, int pauseInterval, SharedReference<Faults> faults)
        : NumberSequenceSource(0, count - 1)
    {
        protected override IList<NumberSequenceSplit> SplitNumberRange(long from, long to, int numSplits) =>
            base.SplitNumberRange(from, to, numberOfSplits);

        public override ISourceReader<long, NumberSequenceSplit> CreateReader(
            ISourceReaderContext readerContext) => new NumberReader(readerContext, pauseInterval, faults);
    }

    private sealed class NumberReader(
        ISourceReaderContext context, int pauseInterval, SharedReference<Faults> faults)
        : IteratorSourceReader<long, NumberSequenceIterator, NumberSequenceSplit>(context)
    {
        private int _count;
        private Task? _pause;

        public override InputStatus PollNext(IReaderOutput<long> output)
        {
            faults.Value.Check("read");
            if (++_count % pauseInterval == 0)
            {
                _pause = Task.Delay(1);
                return InputStatus.NothingAvailable;
            }
            _pause = null;
            return base.PollNext(output);
        }

        public override Task IsAvailable() => _pause ?? base.IsAvailable();
    }

    private sealed class KeyFunction(int numberOfKeys, int source, SharedReference<Faults> faults)
        : AbstractRichFunction, IMapFunction<long, Entry>
    {
        public static string GetKey(long number, int numberOfKeys)
        {
            long key = number % numberOfKeys;
            // some keys are longer than a small buffer
            return $"key{key}{(key % 5 == 0 ? new string('.', 100) : "")}";
        }

        public static long GetValue(long number, int source) => number + (source * 1_000_000L);

        public Entry Map(long value)
        {
            faults.Value.Check("map", RuntimeContext.CancellationToken);
            return new Entry(GetKey(value, numberOfKeys), GetValue(value, source));
        }
    }

    /// <summary>The sums of the current key.</summary>
    private sealed class Windows(IRuntimeContext context)
    {
        private const int Size = 100;

        private readonly IMapState<long, long> _sums = context.GetMapState(
            new MapStateDescriptor<long, long>("sums", LongSerializer.Instance, LongSerializer.Instance));

        public static string GetName(string key, long time) => $"{key}@{time / Size}";

        public void Add(long value, long time, ITimerService timerService)
        {
            long window = time / Size;
            _sums.Put(window, (_sums.Contains(window) ? _sums.Get(window) : 0) + value);
            timerService.RegisterEventTimeTimer(((window + 1) * Size) - 1);
        }

        public string Remove(string key, long time)
        {
            long window = time / Size;
            long sum = _sums.Get(window);
            _sums.Remove(window);
            return $"{GetName(key, time)}={sum}";
        }
    }

    private sealed class WindowFunction(SharedReference<Faults> faults)
        : KeyedProcessFunction<string, Entry, string>
    {
        [NonSerialized]
        private Windows _windows = null!;

        public override void Open(IOpenContext openContext)
        {
            faults.Value.Check("open", RuntimeContext.CancellationToken);
            _windows = new Windows(RuntimeContext);
        }

        public override void ProcessElement(Entry value, Context ctx, ICollector<string> output)
        {
            faults.Value.Check("process", RuntimeContext.CancellationToken);
            _windows.Add(value.F1, ctx.Timestamp!.Value, ctx.TimerService);
        }

        public override void OnTimer(long timestamp, OnTimerContext ctx, ICollector<string> output)
        {
            faults.Value.Check("timer", RuntimeContext.CancellationToken);
            output.Collect(_windows.Remove(ctx.CurrentKey, timestamp));
        }

        public override void Close() => faults.Value.Check("close", RuntimeContext.CancellationToken);
    }

    private sealed class CoWindowFunction(SharedReference<Faults> faults)
        : KeyedCoProcessFunction<string, Entry, Entry, string>
    {
        [NonSerialized]
        private Windows _windows = null!;

        public override void Open(IOpenContext openContext)
        {
            faults.Value.Check("open", RuntimeContext.CancellationToken);
            _windows = new Windows(RuntimeContext);
        }

        public override void ProcessElement1(Entry value, Context ctx, ICollector<string> output)
        {
            faults.Value.Check("process", RuntimeContext.CancellationToken);
            _windows.Add(value.F1, ctx.Timestamp!.Value, ctx.TimerService);
        }

        public override void ProcessElement2(Entry value, Context ctx, ICollector<string> output) =>
            ProcessElement1(value, ctx, output);

        public override void OnTimer(long timestamp, OnTimerContext ctx, ICollector<string> output)
        {
            faults.Value.Check("timer", RuntimeContext.CancellationToken);
            output.Collect(_windows.Remove(ctx.CurrentKey, timestamp));
        }

        public override void Close() => faults.Value.Check("close", RuntimeContext.CancellationToken);
    }

    /// <summary>Keeps the results since the last checkpoint, and publishes them as soon as the next one is
    /// complete. Sinks that write to other systems work in this way.</summary>
    private sealed class PublishingOperator(
        SharedReference<Publications> publications, SharedReference<Faults> faults)
        : AbstractStreamOperator<string>, IOneInputStreamOperator<string, string>
    {
        private readonly List<string> _results = [];
        private readonly SortedDictionary<long, string> _unpublished = [];

        [NonSerialized]
        private IListState<Tuple2<long, string>> _state = null!;

        public override void InitializeState(IStateInitializationContext context)
        {
            base.InitializeState(context);
            _state = context.OperatorStateStore.GetListState(new ListStateDescriptor<Tuple2<long, string>>(
                "unpublished", TypeInformation.Of<Tuple2<long, string>>()));
            // the restored checkpoint is complete
            foreach (Tuple2<long, string> results in _state.Get() ?? [])
            {
                Publish(results.F0, results.F1!);
            }
        }

        public void ProcessElement(StreamRecord<string> element)
        {
            faults.Value.Check("publish", RuntimeContext.CancellationToken);
            _results.Add(element.Value);
        }

        public override void SnapshotState(IStateSnapshotContext context)
        {
            base.SnapshotState(context);
            faults.Value.Check("snapshot", RuntimeContext.CancellationToken);
            _unpublished.Add(context.CheckpointId, string.Join('\n', _results));
            _results.Clear();
            _state.Update([.. _unpublished.Select(results => Tuple2.Of(results.Key, results.Value))]);
        }

        public override void NotifyCheckpointComplete(long checkpointId)
        {
            base.NotifyCheckpointComplete(checkpointId);
            foreach (long id in _unpublished.Keys.Where(id => id <= checkpointId).ToList())
            {
                Publish(id, _unpublished[id]);
                _unpublished.Remove(id);
                faults.Value.Check("commit", RuntimeContext.CancellationToken);
            }
        }

        public override void Finish()
        {
            base.Finish();
            faults.Value.Check("finish", RuntimeContext.CancellationToken);
        }

        private void Publish(long checkpointId, string results) => Assert.Equal(
            results,
            publications.Value.GetOrAdd(
                (RuntimeContext.GetTaskInfo().IndexOfThisSubtask, checkpointId), results));
    }
}
