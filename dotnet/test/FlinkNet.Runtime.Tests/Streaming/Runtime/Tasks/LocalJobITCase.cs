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
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.Tuples;
using FlinkNet.Configuration;
using FlinkNet.Runtime.Execution;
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
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

using Configuration = FlinkNet.Configuration.Configuration;
using Words = Tuple2<string, int>;

/// <summary>Not in Java: several tasks that run at the same time and pass records to each other. Java tests
/// this with a cluster in one process.</summary>
public class LocalJobITCase
{
    internal static readonly TypeSerializer<Words> WordSerializer =
        TypeInformation.Of<Words>().CreateSerializer(new SerializerConfigImpl());

    internal static readonly TestKeySelector<Words, string> WordKey = new(words => words.F0!);

    private readonly SharedReference<ConcurrentQueue<string>> _results = new(new());
    private readonly SharedReference<ConcurrentQueue<string>> _failWith = new(new());

    /// <summary>Counts words. The second case has so few buffers that the tasks have to wait for each
    /// other.</summary>
    [Theory]
    [InlineData(1024, 256)]
    [InlineData(80, 64)]
    public void TestPipeline(int numberOfBuffers, int bufferSize)
    {
        using var job = new LocalJob(numberOfBuffers, bufferSize);
        LocalJob.Source<string> source = AddWordCount(job);
        string[] sentences = CreateSentences(2_000);

        job.Start();
        Emit(source, sentences);
        source.EndData();
        source.Finish();
        job.WaitForSuccess();

        Assert.Equal(Count(sentences), _results.Value.Order(StringComparer.Ordinal));
    }

    /// <summary>A job fails and starts again from its last checkpoint. Every record counts exactly
    /// once.</summary>
    [Fact]
    public void TestRestartFromCheckpoint()
    {
        var jobConfiguration = new Configuration();
        jobConfiguration.Set(CheckpointingOptions.CheckpointingInterval, TimeSpan.FromSeconds(1));
        string[] sentences = CreateSentences(3_000);
        LocalJob.CompletedCheckpoint checkpoint;
        using (var job = new LocalJob { JobConfiguration = jobConfiguration })
        {
            LocalJob.Source<string> source = AddWordCount(job);
            job.Start();
            Emit(source, sentences.AsSpan(0, 1_000));
            source.EmitBarrier(1);
            Emit(source, sentences.AsSpan(1_000, 500));
            source.Flush();
            checkpoint = job.WaitForCheckpoint(1);
            job.NotifyCheckpointComplete(1);

            _failWith.Value.Enqueue("broken");
            source.Emit("this record is broken");
            source.Flush();
            job.WaitForEnd();

            Assert.Contains(job.Tasks, task => task.ExecutionState == ExecutionState.Failed);
            Assert.All(
                job.Tasks,
                task => Assert.True(task.ExecutionState is ExecutionState.Failed or ExecutionState.Canceled));
            job.AssertAllBuffersGivenBack();
        }

        Assert.Empty(_results.Value);

        using (var job = new LocalJob
        {
            JobConfiguration = jobConfiguration,
            RestoredCheckpoint = checkpoint,
        })
        {
            LocalJob.Source<string> source = AddWordCount(job);
            job.Start();
            Emit(source, sentences.AsSpan(1_000));
            source.EndData();
            // the tasks wait for a last checkpoint, in which their results are saved
            source.EmitBarrier(2);
            source.Finish();
            job.WaitForCheckpoint(2);
            Assert.All(job.Tasks, task => Assert.Equal(ExecutionState.Running, task.ExecutionState));
            job.NotifyCheckpointComplete(2);
            job.WaitForSuccess();
        }

        Assert.Equal(Count(sentences), _results.Value.Order(StringComparer.Ordinal));
    }

    /// <summary>Adds the name of the customer to each order, whichever arrives first.</summary>
    [Fact]
    public void TestTwoInputs()
    {
        const int NumberOfCustomers = 50;
        TypeSerializer<Tuple2<int, int>> orderSerializer =
            TypeInformation.Of<Tuple2<int, int>>().CreateSerializer(new SerializerConfigImpl());
        TypeSerializer<Tuple2<int, string>> customerSerializer =
            TypeInformation.Of<Tuple2<int, string>>().CreateSerializer(new SerializerConfigImpl());
        var customerKey = new TestKeySelector<Tuple2<int, string>, int>(customer => customer.F0);
        var orderKey = new TestKeySelector<Tuple2<int, int>, int>(order => order.F0);
        var chain = new TestChain();
        chain.Main(
                SimpleOperatorFactory.Of(
                    new KeyedCoProcessOperator<int, Tuple2<int, string>, Tuple2<int, int>, string>(
                        new NamingFunction())),
                StringSerializer.Instance,
                customerSerializer,
                orderSerializer)
            .With(config =>
            {
                config.SetStateKeySerializer(IntSerializer.Instance);
                config.SetStatePartitioner(0, customerKey);
                config.SetStatePartitioner(1, orderKey);
            })
            .Chain(new CollectingOperator(_results), StringSerializer.Instance);
        using var job = new LocalJob();
        LocalJob.Source<Tuple2<int, string>> customers = job.AddSource(
            customerSerializer,
            new KeyGroupStreamPartitioner<Tuple2<int, string>, int>(customerKey, LocalJob.MaxParallelism));
        LocalJob.Source<Tuple2<int, int>> orders = job.AddSource(
            orderSerializer,
            new KeyGroupStreamPartitioner<Tuple2<int, int>, int>(orderKey, LocalJob.MaxParallelism));
        job.AddStep(
            "join",
            typeof(TwoInputStreamTask<Tuple2<int, string>, Tuple2<int, int>, string>),
            chain,
            parallelism: 3,
            customers,
            orders);

        job.Start();
        for (int i = 0; i < 10 * NumberOfCustomers; i++)
        {
            orders.Emit(new Tuple2<int, int>(i % NumberOfCustomers, i));
            if (i % 10 == 0)
            {
                customers.Emit(new Tuple2<int, string>(i / 10, $"customer {i / 10}"));
            }
        }

        customers.EndData();
        customers.Finish();
        orders.EndData();
        orders.Finish();
        job.WaitForSuccess();

        Assert.Equal(
            Enumerable.Range(0, 10 * NumberOfCustomers)
                .Select(i => $"customer {i % NumberOfCustomers}: {i}")
                .Order(StringComparer.Ordinal),
            _results.Value.Order(StringComparer.Ordinal));
    }

    /// <summary>A job is cancelled while all of its tasks wait for each other, since the last one doesn't
    /// read any more.</summary>
    [Fact]
    public void TestCancelWithBackPressure()
    {
        using var job = new LocalJob(numberOfBuffers: 80, bufferSize: 64);
        LocalJob.Source<string> source = AddWordCount(job, new WaitingOperator());
        job.Start();
        job.WaitUntilRunning();
        TestThread producer = TestThread.Start(() =>
        {
            while (true)
            {
                Emit(source, ["the task waits"]);
                source.EmitWatermark(CountFunction.End);
            }
        });
        producer.WaitUntilBlocked();
        Assert.All(job.Tasks, task => Assert.Equal(ExecutionState.Running, task.ExecutionState));

        job.Cancel();
        job.WaitForEnd();

        Assert.Throws<CancelTaskException>(producer.Sync);
        Assert.All(
            job.Tasks,
            task => Assert.Equal((ExecutionState.Canceled, null), (task.ExecutionState, task.FailureCause)));
        job.AssertAllBuffersGivenBack();
    }

    /// <summary>A job can be cancelled at any time.</summary>
    [Fact]
    public void TestCancelAtAnyTime()
    {
        string[] sentences = CreateSentences(100);
        var random = new Random(42);
        for (int i = 0; i < 20; i++)
        {
            using var job = new LocalJob();
            LocalJob.Source<string> source = AddWordCount(job);
            job.Start();
            TestThread producer = TestThread.Start(() =>
            {
                Emit(source, sentences);
                source.EndData();
                source.Finish();
            });
            Thread.SpinWait(random.Next(200_000));

            job.Cancel();
            job.WaitForEnd();

            try
            {
                producer.Sync();
            }
            catch (CancelTaskException)
            {
                // the producer was cancelled, too
            }

            Assert.All(job.Tasks, task => Assert.Null(task.FailureCause));
            Assert.Empty(job.TaskManagerActions.FatalErrors);
            job.AssertAllBuffersGivenBack();
        }
    }

    // ------------------------------------------------------------------------
    //  Counting words
    // ------------------------------------------------------------------------

    /// <summary>Adds the steps of a job that counts words, and returns its source for sentences.</summary>
    /// <param name="job">The job.</param>
    /// <param name="sink">Gets the results, or null for the operator that collects them.</param>
    private LocalJob.Source<string> AddWordCount(
        LocalJob job, AbstractStreamOperator<string>? sink = null)
    {
        LocalJob.Source<string> source =
            job.AddSource(StringSerializer.Instance, new RebalancePartitioner(), parallelism: 2);

        var split = new TestChain();
        split.Main(
                SimpleOperatorFactory.Of(
                    new StreamFlatMap<string, Words>(new SplitFunction(_failWith))),
                WordSerializer,
                StringSerializer.Instance)
            .Send(
                partitioner: new KeyGroupStreamPartitioner<Words, string>(
                    WordKey, LocalJob.MaxParallelism));
        LocalJob.Step splitStep = job.AddStep(
            "split", typeof(OneInputStreamTask<string, Words>), split, parallelism: 2, source);
        AddCountStep(job, splitStep, sink ?? new CollectingOperator(_results));
        return source;
    }

    /// <summary>Adds the step that counts words. It has its results as soon as all words have
    /// arrived.</summary>
    /// <param name="job">The job.</param>
    /// <param name="words">The step whose words it counts.</param>
    /// <param name="sink">Gets the results.</param>
    internal static void AddCountStep(
        LocalJob job, LocalJob.Producer words, AbstractStreamOperator<string> sink)
    {
        var count = new TestChain();
        count.Main(
                SimpleOperatorFactory.Of(
                    new KeyedProcessOperator<string, Words, string>(new CountFunction())),
                StringSerializer.Instance,
                CountId,
                WordSerializer)
            .With(config =>
            {
                config.SetStateKeySerializer(StringSerializer.Instance);
                config.SetStatePartitioner(0, WordKey);
            })
            .Chain(sink, StringSerializer.Instance, SinkId);
        job.AddStep("count", typeof(OneInputStreamTask<Words, string>), count, parallelism: 3, words);
    }

    private static readonly FlinkNet.Runtime.JobGraphs.OperatorID CountId = new(1, 1);
    private static readonly FlinkNet.Runtime.JobGraphs.OperatorID SinkId = new(1, 2);

    private static string[] CreateSentences(int numberOfSentences)
    {
        var random = new Random(numberOfSentences);
        return
        [
            .. Enumerable.Range(0, numberOfSentences).Select(_ => string.Join(
                ' ', Enumerable.Range(0, random.Next(6)).Select(_ => $"word{random.Next(30)}"))),
        ];
    }

    private static void Emit(LocalJob.Source<string> source, ReadOnlySpan<string> sentences)
    {
        for (int i = 0; i < sentences.Length; i++)
        {
            source.Emit(sentences[i], timestamp: i, subtask: i % 2);
        }
    }

    private static IEnumerable<string> Count(string[] sentences) => sentences
        .SelectMany(sentence => sentence.Split(' ', StringSplitOptions.RemoveEmptyEntries))
        .GroupBy(word => word)
        .Select(group => $"{group.Key}: {group.Count()}")
        .Order(StringComparer.Ordinal);

    /// <summary>Splits sentences, and fails with those that contain a certain word.</summary>
    private sealed class SplitFunction(SharedReference<ConcurrentQueue<string>> failWith)
        : IFlatMapFunction<string, Words>
    {
        public void FlatMap(string value, ICollector<Words> output)
        {
            foreach (string word in value.Split(' ', StringSplitOptions.RemoveEmptyEntries))
            {
                if (failWith.Value.Contains(word))
                {
                    throw new FlinkException($"The word is {word}.");
                }

                output.Collect(new(word, 1));
            }
        }
    }

    /// <summary>Counts, and sends the result at the end.</summary>
    private sealed class CountFunction : KeyedProcessFunction<string, Words, string>
    {
        public const long End = 1_000_000;

        [NonSerialized]
        private IValueState<int> _count = null!;

        public override void Open(IOpenContext openContext) =>
            _count = RuntimeContext.GetState(new ValueStateDescriptor<int>("count", IntSerializer.Instance));

        public override void ProcessElement(Words value, Context ctx, ICollector<string> output)
        {
            _count.Update(_count.Value() + value.F1);
            ctx.TimerService.RegisterEventTimeTimer(End);
        }

        public override void OnTimer(long timestamp, OnTimerContext ctx, ICollector<string> output) =>
            output.Collect($"{ctx.CurrentKey}: {_count.Value()}");
    }

    /// <summary>Adds the name of the customer to an order. Orders wait for the name.</summary>
    private sealed class NamingFunction
        : KeyedCoProcessFunction<int, Tuple2<int, string>, Tuple2<int, int>, string>
    {
        [NonSerialized]
        private IValueState<string> _name = null!;

        [NonSerialized]
        private IListState<int> _waiting = null!;

        public override void Open(IOpenContext openContext)
        {
            _name = RuntimeContext.GetState(
                new ValueStateDescriptor<string>("name", StringSerializer.Instance));
            _waiting = RuntimeContext.GetListState(
                new ListStateDescriptor<int>("waiting", IntSerializer.Instance));
        }

        public override void ProcessElement1(
            Tuple2<int, string> value, Context ctx, ICollector<string> output)
        {
            _name.Update(value.F1!);
            foreach (int order in _waiting.Get() ?? [])
            {
                output.Collect($"{value.F1}: {order}");
            }

            _waiting.Clear();
        }

        public override void ProcessElement2(
            Tuple2<int, int> value, Context ctx, ICollector<string> output)
        {
            if (_name.Value() is { } name)
            {
                output.Collect($"{name}: {value.F1}");
            }
            else
            {
                _waiting.Add(value.F1);
            }
        }
    }

    internal sealed class CollectingOperator(SharedReference<ConcurrentQueue<string>> results)
        : AbstractStreamOperator<string>, IOneInputStreamOperator<string, string>
    {
        public void ProcessElement(StreamRecord<string> element) => results.Value.Enqueue(element.Value);
    }

    /// <summary>Waits forever with its first record.</summary>
    private sealed class WaitingOperator
        : AbstractStreamOperator<string>, IOneInputStreamOperator<string, string>
    {
        public void ProcessElement(StreamRecord<string> element) => Thread.Sleep(Timeout.Infinite);
    }
}
