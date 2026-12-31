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

using FlinkNet.Api.Common;
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.Common.Watermarks;
using FlinkNet.Metrics;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Metrics;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Runtime.Operators.Coordination;
using FlinkNet.Runtime.Plugable;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Hashmap;
using FlinkNet.Runtime.State.Memory;
using FlinkNet.Streaming.Api.Graph;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.Partitioner;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;
using FlinkNet.Tests.Runtime.Io.Network.Partition;
using FlinkNet.Tests.Runtime.Metrics.Util;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util;
using Xunit;
using Watermark = FlinkNet.Streaming.Api.Watermarks.Watermark;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>
/// This class tests the <see cref="OperatorChain"/>.
///
/// <para>PORT NOTE: Java only tests <see cref="TestPrepareCheckpointPreBarrier"/> here. Its other tests of
/// the chain need a whole task.</para>
/// </summary>
public class OperatorChainTest
{
    private static readonly OutputTag<string> SideOutput = new("side");

    private readonly SharedReference<List<string>> _calls = new([]);

    private readonly RecordingTaskOperatorEventGateway _events = new();

    private readonly Dictionary<(string Operator, string Metric), IMetric> _metrics = [];

    private readonly TaskMetricGroup _metricGroup;

    /// <summary>What the tasks receive that follow on the chain, one list for each output.</summary>
    private readonly List<List<object>> _received = [];

    public OperatorChainTest()
    {
        var registry = new TestingMetricRegistry
        {
            RegisterConsumer = (metric, name, group) =>
            {
                group.GetAllVariables().TryGetValue("<operator_name>", out string? @operator);
                _metrics[(@operator ?? "", name)] = metric;
            },
        };
        _metricGroup = new TaskManagerJobMetricGroup(
                registry,
                UnregisteredMetricGroups.CreateUnregisteredTaskManagerMetricGroup(),
                new JobID(),
                "job")
            .AddTask(ExecutionAttemptID.RandomId(), "task")!;
    }

    [Fact]
    public void TestPrepareCheckpointPreBarrier()
    {
        const long CheckpointId = 5765167L;
        OperatorChain chain = Create(Chain("one", "two", "three"));

        chain.PrepareSnapshotPreBarrier(CheckpointId);

        Assert.Equal(
            ["one: prepare 5765167", "two: prepare 5765167", "three: prepare 5765167"], _calls.Value);
    }

    // ------------------------------------------------------------------------
    //  Not in Java
    // ------------------------------------------------------------------------

    [Fact]
    public void TestLifeCycle()
    {
        OperatorChain<string, RecordingOperator> chain = Create(Chain("one", "two", "three"));

        chain.InitializeStateAndOpenOperators(CreateStateInitializer());
        AssertCalls(
            "three: initialize",
            "three: open",
            "two: initialize",
            "two: open",
            "one: initialize",
            "one: open");

        chain.MainOperator!.ProcessElement(new StreamRecord<string>("a"));
        AssertCalls("one: element a", "two: element a, one", "three: element a, one, two");

        // the task ends the inputs of the first operator
        chain.EndInput(1);
        chain.FinishOperators(StopMode.Drain);
        AssertCalls(
            "one: end of input",
            "one: finish",
            "two: end of input",
            "two: finish",
            "three: end of input",
            "three: finish");

        Assert.False(chain.IsClosed);
        chain.CloseAllOperators();
        Assert.True(chain.IsClosed);
        AssertCalls("three: close", "two: close", "one: close");

        // checkpoints don't reach operators that are already closed
        chain.PrepareSnapshotPreBarrier(1);
        chain.NotifyCheckpointComplete(1);
        chain.NotifyCheckpointSubsumed(1);
        Assert.Empty(Snapshot(chain));
        AssertCalls();
    }

    [Fact]
    public void TestNumberAndOrderOfOperators()
    {
        OperatorChain<string, RecordingOperator> chain = Create(Chain("one", "two", "three"));

        Assert.Equal(3, chain.NumberOfOperators);
        Assert.Equal(["one", "two", "three"], chain.GetAllOperators().Select(NameOf));
        Assert.Equal(["three", "two", "one"], chain.GetAllOperators(reverse: true).Select(NameOf));
        Assert.Equal("one", chain.MainOperator!.Name);

        static string NameOf(StreamOperatorWrapper wrapper) =>
            Assert.IsType<RecordingOperator>(wrapper.StreamOperator).Name;
    }

    [Fact]
    public void TestChainWithoutOperators()
    {
        var description = new TestChain();
        description.Main<string>(factory: null, StringSerializer.Instance).Send();
        OperatorChain<string, RecordingOperator> chain = Create(description);

        Assert.Null(chain.MainOperator);
        Assert.Equal(0, chain.NumberOfOperators);

        chain.MainOperatorOutput.Collect(new StreamRecord<string>("a"));
        Assert.Equal([new StreamRecord<string>("a")], _received[0]);
        Assert.Equal(1, _metricGroup.IOMetricGroup.NumRecordsOutCounter.Count);

        chain.InitializeStateAndOpenOperators(CreateStateInitializer());
        chain.EndInput(1);
        chain.FinishOperators(StopMode.Drain);
        chain.CloseAllOperators();
        Assert.Empty(Snapshot(chain));
    }

    /// <summary>All operators are told about a checkpoint, and all are closed, even if some of them
    /// fail.</summary>
    [Fact]
    public void TestAllOperatorsAreNotified()
    {
        var description = new TestChain();
        description
            .Main(Operator("one", failsAt: ["close", "completed 1", "aborted 2"]), StringSerializer.Instance)
            .Chain(Operator("two"), StringSerializer.Instance)
            .Chain(Operator("three", failsAt: ["close", "completed 1"]), StringSerializer.Instance);
        OperatorChain chain = Create(description);

        var e = Assert.Throws<AggregateException>(() => chain.NotifyCheckpointComplete(1));
        Assert.Equal(
            ["three: completed 1", "one: completed 1"], e.InnerExceptions.Select(inner => inner.Message));
        AssertCalls("three: completed 1", "two: completed 1", "one: completed 1");

        Assert.Equal(
            "one: aborted 2",
            Assert.Throws<IOException>(() => chain.NotifyCheckpointAborted(2)).Message);
        AssertCalls("three: aborted 2", "two: aborted 2", "one: aborted 2");

        Assert.Throws<AggregateException>(chain.CloseAllOperators);
        AssertCalls("three: close", "two: close", "one: close");
        Assert.True(chain.IsClosed);
    }

    /// <summary>The state per key can release what only older checkpoints need.</summary>
    [Fact]
    public void TestSubsumedCheckpointsReachStatePerKey()
    {
        var @operator = new SubsumedRecorder();
        var wrapper = new StreamOperatorWrapper(@operator, null, new TestMailbox(), true);
        var chain = new RegularOperatorChain<string, SubsumedRecorder>(
            [wrapper], [], new BroadcastingOutputCollector<string>([], new SimpleCounter(), false), wrapper);

        chain.NotifyCheckpointSubsumed(3);
        Assert.Equal([@operator.OperatorID], Snapshot(chain).Keys);
        chain.CloseAllOperators();
        chain.NotifyCheckpointSubsumed(4);

        Assert.Equal([3L], @operator.Subsumed);
    }

    /// <summary>An operator with several inputs learns which of them has ended.</summary>
    [Fact]
    public void TestEndOfSeveralInputs()
    {
        var @operator = new BoundedOperator();
        var wrapper = new StreamOperatorWrapper(@operator, null, new TestMailbox(), true);
        var chain = new RegularOperatorChain<string, BoundedOperator>(
            [wrapper], [], new BroadcastingOutputCollector<string>([], new SimpleCounter(), false), wrapper);

        chain.EndInput(2);
        chain.EndInput(1);

        Assert.Equal([2, 1], @operator.EndedInputs);
    }

    /// <summary>The threads that flush the outputs end together with the chain.</summary>
    [Fact]
    public void TestDisposeClosesOutputs()
    {
        var description = new TestChain();
        description.Main(Operator("one"), StringSerializer.Instance).Send().Send();
        FlushCountingResultPartitionWriter[] partitions = [new(), new()];
        var chain = new RegularOperatorChain<string, RecordingOperator>(
            CreateTask(description), FlushingWriters(partitions));
        Assert.All(partitions, partition => partition.WaitForFlush());

        chain.Dispose();

        Assert.All(partitions, partition => partition.AssertNoMoreFlushes());
    }

    /// <summary>If an operator can't be created, the outputs of those that follow it are closed.</summary>
    [Fact]
    public void TestFailureClosesOutputs()
    {
        var description = new TestChain();
        description
            .Main(new FailingFactory(), StringSerializer.Instance)
            .Send()
            .Chain(Operator("two"), StringSerializer.Instance)
            .Send();
        FlushCountingResultPartitionWriter[] partitions = [new(), new()];
        MockStreamTask task = CreateTask(description);
        IRecordWriterDelegate<SerializationDelegate<StreamElement>> writers = FlushingWriters(partitions);
        Assert.All(partitions, partition => partition.WaitForFlush());

        var e = Assert.Throws<IOException>(
            () => new RegularOperatorChain<string, IStreamOperator<string>>(task, writers));

        Assert.Equal("failing factory", e.Message);
        Assert.All(partitions, partition => partition.AssertNoMoreFlushes());
    }

    // ------------------------------------------------------------------------
    //  Snapshots and events
    // ------------------------------------------------------------------------

    [Fact]
    public void TestSnapshot()
    {
        var description = new TestChain();
        TestChain.Operator<string> one = description.Main(Operator("one"), StringSerializer.Instance);
        TestChain.Operator<string> two = one.Chain(Operator("two"), StringSerializer.Instance);
        OperatorChain chain = Create(description);

        Dictionary<OperatorID, OperatorSnapshotFutures> snapshots = Snapshot(chain);

        Assert.Equal(new HashSet<OperatorID> { one.Id, two.Id }, snapshots.Keys.ToHashSet());
        AssertCalls("two: snapshot 7 at 70", "one: snapshot 7 at 70");
        Assert.Empty(_events.Events);
    }

    /// <summary>The caller can then cancel the snapshots of the other operators.</summary>
    [Fact]
    public void TestFailedSnapshotKeepsThoseOfOtherOperators()
    {
        var description = new TestChain();
        TestChain.Operator<string> two = description
            .Main(Operator("one", failsAt: ["snapshot 7 at 70"]), StringSerializer.Instance)
            .Chain(Operator("two"), StringSerializer.Instance);
        OperatorChain chain = Create(description);
        Dictionary<OperatorID, OperatorSnapshotFutures> snapshots = [];

        var e = Assert.Throws<IOException>(() => Snapshot(chain, snapshots));

        Assert.Equal("one: snapshot 7 at 70", e.Message);
        Assert.Equal([two.Id], snapshots.Keys);
    }

    /// <summary>An operator with a coordinator gets its events, and tells it about each checkpoint.</summary>
    [Fact]
    public void TestOperatorEvents()
    {
        var description = new TestChain();
        TestChain.Operator<string> one = description.Main(Operator("one"), StringSerializer.Instance);
        TestChain.Operator<string> two = one.Chain(new EventFactory(_calls), StringSerializer.Instance);
        OperatorChain chain = Create(description);
        chain.InitializeStateAndOpenOperators(CreateStateInitializer());
        _calls.Value.Clear();

        chain.DispatchOperatorEvent(two.Id, new TestEvent("a"));
        AssertCalls("event a");
        Assert.Equal([(two.Id, new TestEvent("answer to a"))], _events.Events);

        var e = Assert.Throws<FlinkException>(
            () => chain.DispatchOperatorEvent(one.Id, new TestEvent("a")));
        Assert.StartsWith("Operator not registered for operator events", e.Message);

        _events.Events.Clear();
        Snapshot(chain);
        Assert.Equal([(two.Id, new AcknowledgeCheckpointEvent(7))], _events.Events);
    }

    // ------------------------------------------------------------------------
    //  Records, watermarks and metrics
    // ------------------------------------------------------------------------

    /// <summary>Each operator counts what it reads and sends, regardless of the outputs that get its
    /// records. The task counts a record once, even if several other tasks get it.</summary>
    [Fact]
    public void TestCountsRecords()
    {
        var description = new TestChain();
        TestChain.Operator<string> main = description
            .Main(Operator("one"), StringSerializer.Instance)
            .Send()
            .Send()
            .SendSideOutput(SideOutput);
        main.ChainSideOutput(SideOutput, Operator("two"), StringSerializer.Instance);
        main.Chain(Operator("three"), StringSerializer.Instance).Send();
        OperatorChain<string, RecordingOperator> chain = Create(description);

        // each record is sent to the main output, and every second one also to the side output
        foreach (string value in (string[])["a", "b!", "c", "d!"])
        {
            chain.MainOperator!.ProcessElement(new StreamRecord<string>(value));
        }

        Assert.Equal(["a, one", "b!, one", "c, one", "d!, one"], ValuesOf(_received[0]));
        Assert.Equal(["a, one", "b!, one", "c, one", "d!, one"], ValuesOf(_received[1]));
        Assert.Equal(["b!", "d!"], ValuesOf(_received[2]));
        Assert.Equal(
            ["a, one, three", "b!, one, three", "c, one, three", "d!, one, three"], ValuesOf(_received[3]));
        Assert.Equal(4 + 2, CountOf("operator 0", MetricNames.IoNumRecordsOut));
        Assert.Equal(2, CountOf("operator 1", MetricNames.IoNumRecordsIn));
        // this operator also has a side output, but no one reads it
        Assert.Equal(2 + 2, CountOf("operator 1", MetricNames.IoNumRecordsOut));
        Assert.Equal(4, CountOf("operator 2", MetricNames.IoNumRecordsIn));
        Assert.Equal(4, CountOf("operator 2", MetricNames.IoNumRecordsOut));
        Assert.Equal(4 + 2 + 4, _metricGroup.IOMetricGroup.NumRecordsOutCounter.Count);

        static IEnumerable<string> ValuesOf(IEnumerable<object> elements) =>
            elements.Select(element => Assert.IsType<StreamRecord<string>>(element).Value);
    }

    /// <summary>Records that stay in the chain are not sent by the task.</summary>
    [Fact]
    public void TestCountsRecordsThatStayInTheChain()
    {
        var description = new TestChain();
        TestChain.Operator<string> main = description.Main(Operator("one"), StringSerializer.Instance);
        main.Chain(Operator("two"), StringSerializer.Instance);
        main.ChainSideOutput(SideOutput, Operator("three"), StringSerializer.Instance);
        OperatorChain<string, RecordingOperator> chain = Create(description);

        chain.MainOperator!.ProcessElement(new StreamRecord<string>("a!"));

        AssertCalls("one: element a!", "three: element a!", "two: element a!, one");
        Assert.Equal(2, CountOf("operator 0", MetricNames.IoNumRecordsOut));
        Assert.Equal(1, CountOf("operator 1", MetricNames.IoNumRecordsIn));
        Assert.Equal(1, CountOf("operator 2", MetricNames.IoNumRecordsIn));
        Assert.Equal(0, _metricGroup.IOMetricGroup.NumRecordsOutCounter.Count);
    }

    /// <summary>Each output gets all elements that are not records, regardless of the number of
    /// outputs.</summary>
    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    public void TestOtherElementsReachAllOutputs(int numberOfOutputs)
    {
        var description = new TestChain();
        TestChain.Operator<string> main = description.Main(Operator("one"), StringSerializer.Instance);
        for (int i = 0; i < numberOfOutputs; i++)
        {
            main.Send();
        }

        FlushCountingResultPartitionWriter[] partitions =
            [.. Enumerable.Range(0, numberOfOutputs).Select(_ => new FlushCountingResultPartitionWriter())];
        var chain = new RegularOperatorChain<string, RecordingOperator>(
            CreateTask(description), FlushingWriters(partitions));
        IWatermarkGaugeExposingOutput<StreamRecord<string>> output = chain.MainOperatorOutput;

        output.EmitWatermark(new Watermark(1));
        output.EmitWatermarkStatus(WatermarkStatus.Idle);
        output.EmitRecordAttributes(new RecordAttributesBuilder([]).SetBacklog(true).Build());
        output.EmitWatermark(new WatermarkEvent(new LongWatermark(1, "id"), false));
        output.EmitLatencyMarker(new LatencyMarker(1, new OperatorID(), 0));

        Assert.Equal(1, output.WatermarkGauge.GetValue());
        Assert.All(partitions, partition => Assert.Equal(1, partition.Events));
        // only one of the outputs gets the latency marker
        Assert.Equal(numberOfOutputs == 0 ? 0 : numberOfOutputs * 3 + 1, partitions.Sum(p => p.Records));

        output.Close();
        Assert.All(partitions, partition => partition.AssertNoMoreFlushes());
    }

    /// <summary>The next operator gets no watermarks of an input that is idle, and each status only
    /// once.</summary>
    [Fact]
    public void TestStatusInsideOfTheChain()
    {
        var next = new RecordingOutput<string>();
        var output = new ChainingOutput<string>(
            new ForwardingInput(next),
            null,
            null,
            UnregisteredMetricGroups.CreateUnregisteredOperatorMetricGroup());

        output.EmitWatermark(new Watermark(1));
        output.EmitWatermarkStatus(WatermarkStatus.Active);
        output.EmitWatermarkStatus(WatermarkStatus.Idle);
        output.EmitWatermarkStatus(WatermarkStatus.Idle);
        output.EmitWatermark(new Watermark(2));
        output.EmitWatermarkStatus(WatermarkStatus.Active);
        output.EmitWatermark(new Watermark(3));

        Assert.Equal(
            [new Watermark(1), WatermarkStatus.Idle, WatermarkStatus.Active, new Watermark(3)],
            next.Elements);
        Assert.Equal(3, output.WatermarkGauge.GetValue());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestWatermarks(bool withSecondOutput)
    {
        var description = new TestChain();
        TestChain.Operator<string> one = description.Main(Operator("one"), StringSerializer.Instance);
        if (withSecondOutput)
        {
            one.Send();
        }

        one.Chain(Operator("two"), StringSerializer.Instance).Send();
        OperatorChain<string, RecordingOperator> chain = Create(description);
        Assert.Equal(long.MinValue, GaugeOf("operator 1", MetricNames.IoCurrentInputWatermark));

        chain.MainOperator!.ProcessWatermark(new Watermark(5));
        chain.MainOperator.ProcessWatermarkStatus(WatermarkStatus.Idle);
        chain.MainOperator.ProcessWatermarkStatus(WatermarkStatus.Active);
        chain.MainOperator.ProcessWatermark(new Watermark(6));

        Assert.Equal(withSecondOutput ? 2 : 1, _received.Count);
        object[] expected =
            [new Watermark(5), WatermarkStatus.Idle, WatermarkStatus.Active, new Watermark(6)];
        Assert.All(_received, elements => Assert.Equal(expected, elements));
        Assert.Equal(6, GaugeOf("operator 0", MetricNames.IoCurrentOutputWatermark));
        Assert.Equal(6, GaugeOf("operator 1", MetricNames.IoCurrentInputWatermark));
        Assert.Equal(6, GaugeOf("operator 1", MetricNames.IoCurrentOutputWatermark));
    }

    /// <summary>A latency marker follows one of the outputs only.</summary>
    [Fact]
    public void TestLatencyMarkers()
    {
        var description = new TestChain();
        description.Main(Operator("one"), StringSerializer.Instance).Send().Send().Send();
        OperatorChain<string, RecordingOperator> chain = Create(description);

        for (int i = 0; i < 100; i++)
        {
            chain.MainOperator!.ProcessLatencyMarker(new LatencyMarker(i, new OperatorID(), 0));
        }

        Assert.Equal(100, _received.Sum(elements => elements.Count));
        Assert.All(_received, Assert.NotEmpty);
    }

    [Fact]
    public void TestEventsReachAllOutputs()
    {
        var description = new TestChain();
        description
            .Main(Operator("one"), StringSerializer.Instance)
            .Send()
            .Chain(Operator("two"), StringSerializer.Instance)
            .Send();
        RecordingResultPartitionWriter[] partitions = [new(), new()];
        OperatorChain chain = Create(description, partitions);

        chain.BroadcastEvent(EndOfPartitionEvent.Instance);
        chain.AlignedBarrierTimeout(3);
        chain.AbortCheckpoint(4, new CheckpointException(CheckpointFailureReason.CheckpointDeclined));
        chain.FlushOutputs();

        Assert.All(
            partitions,
            partition => Assert.Equal(
                ["EndOfPartitionEvent", "timeout 3", "abort 4: CheckpointDeclined", "flush all"],
                partition.Calls));
        chain.Dispose();
    }

    // ------------------------------------------------------------------------
    //  Exceptions
    // ------------------------------------------------------------------------

    /// <summary>A function that handles its own exceptions must not catch those of the next function, or the
    /// record would be lost.</summary>
    [Fact]
    public void TestFunctionDoesNotCatchExceptionsOfTheNextOne()
    {
        var description = new TestChain();
        description
            .Main(
                new StreamFlatMap<string, string>(new IgnoresInvalidNumbers()), StringSerializer.Instance)
            .Chain(Operator("two"), StringSerializer.Instance)
            .Chain(
                new StreamMap<string, string>(new ThrowingMap(new FormatException("failure"))),
                StringSerializer.Instance);
        var chain = Create<StreamFlatMap<string, string>>(description);
        foreach (StreamOperatorWrapper wrapper in chain.GetAllOperators())
        {
            wrapper.StreamOperator.Open();
        }

        // this one is ignored
        chain.MainOperator!.ProcessElement(new StreamRecord<string>("a"));

        var e = Assert.Throws<ExceptionInChainedOperatorException>(
            () => chain.MainOperator.ProcessElement(new StreamRecord<string>("1")));
        Assert.Equal("Could not forward element to next operator", e.Message);
        // it has passed two operators, but it is wrapped only once
        Assert.Equal("failure", Assert.IsType<FormatException>(e.InnerException).Message);
    }

    [Theory]
    [InlineData("watermark")]
    [InlineData("status")]
    [InlineData("latency marker")]
    [InlineData("attributes")]
    [InlineData("generalized watermark")]
    public void TestExceptionsOfOtherElements(string element)
    {
        var description = new TestChain();
        description
            .Main(Operator("one"), StringSerializer.Instance)
            .Chain(Operator("two", failsAt: [element]), StringSerializer.Instance);
        OperatorChain<string, RecordingOperator> chain = Create(description);
        IOutput output = chain.MainOperatorOutput;

        var e = Assert.Throws<ExceptionInChainedOperatorException>(
            () =>
            {
                switch (element)
                {
                    case "watermark":
                        output.EmitWatermark(new Watermark(1));
                        break;
                    case "status":
                        output.EmitWatermarkStatus(WatermarkStatus.Idle);
                        break;
                    case "latency marker":
                        output.EmitLatencyMarker(new LatencyMarker(1, new OperatorID(), 0));
                        break;
                    case "attributes":
                        output.EmitRecordAttributes(new RecordAttributesBuilder([]).SetBacklog(true).Build());
                        break;
                    default:
                        output.EmitWatermark(new WatermarkEvent(new LongWatermark(1, "id"), false));
                        break;
                }
            });
        Assert.Equal("two: " + element, Assert.IsType<IOException>(e.InnerException).Message);
    }

    /// <summary>Side outputs with the same id and different types are a mistake in the program.</summary>
    [Fact]
    public void TestWrongTypeOfSideOutput()
    {
        var description = new TestChain();
        description
            .Main(Operator("one"), StringSerializer.Instance)
            .ChainSideOutput(SideOutput, Operator("two"), StringSerializer.Instance);
        OperatorChain<string, RecordingOperator> chain = Create(description);

        chain.MainOperatorOutput.Collect(new OutputTag<int>("other"), new StreamRecord<int>(1));
        AssertCalls();

        var e = Assert.Throws<ExceptionInChainedOperatorException>(
            () => chain.MainOperatorOutput.Collect(new OutputTag<int>("side"), new StreamRecord<int>(1)));
        Assert.StartsWith(
            "Failed to push OutputTag with id 'side' to operator. This can occur when multiple OutputTags "
                + "with different types but identical names are being used",
            Assert.IsType<InvalidCastException>(e.InnerException).Message);
    }

    // ------------------------------------------------------------------------
    //  Invalid configurations
    // ------------------------------------------------------------------------

    [Fact]
    public void TestWrongInputTypeOfChainedOperator()
    {
        var description = new TestChain();
        description
            .Main(Operator("one"), StringSerializer.Instance)
            .Chain(new StreamMap<int, string>(new NumberToString()), StringSerializer.Instance);

        AssertInvalid(
            "The operator 'operator 1' can't be chained to 'operator 0', since "
                + typeof(StreamMap<int, string>) + " has no input for records of the type System.String.",
            description);
    }

    [Fact]
    public void TestMissingSerializers()
    {
        var withoutSerializer = new TestChain();
        withoutSerializer.Main(SimpleOperatorFactory.Of(Operator("one")), null).Send();
        AssertInvalid(
            "The operator 'operator 0' sends records to other tasks, but has no serializer for them.",
            withoutSerializer);

        var withoutSideSerializer = new TestChain();
        withoutSideSerializer
            .Main(Operator("one"), StringSerializer.Instance)
            .SendSideOutput(SideOutput)
            .With(config => config.SetTypeSerializerSideOut(SideOutput, null!));
        AssertInvalid(
            "The operator 'operator 0' sends records to other tasks, but has no serializer for them.",
            withoutSideSerializer);
    }

    [Fact]
    public void TestInconsistentConfiguration()
    {
        var output = new NonChainedOutput(
            true,
            0,
            1,
            1,
            0,
            false,
            new IntermediateDataSetID(),
            null,
            new ForwardPartitioner(),
            ResultPartitionType.Pipelined);
        var withUnknownOutput = new TestChain();
        withUnknownOutput
            .Main(Operator("one"), StringSerializer.Instance)
            .With(config => config.SetOperatorNonChainedOutputs([output]));
        AssertInvalid(
            $"The operator 'operator 0' sends records to {output.DataSetId}, which is not an output of the "
                + "task.",
            withUnknownOutput);

        var withUnusedOutput = new TestChain();
        withUnusedOutput
            .Main(Operator("one"), StringSerializer.Instance)
            .Send()
            .With(config => config.SetOperatorNonChainedOutputs([]));
        AssertInvalid("No operator sends its records to the output ", withUnusedOutput);

        var edge = new StreamEdge(
            new StreamNode(0, "one"), new StreamNode(5, "missing"), 0, new ForwardPartitioner(), null);
        var withUnknownOperator = new TestChain();
        withUnknownOperator
            .Main(Operator("one"), StringSerializer.Instance)
            .With(config => config.SetChainedOutputs([edge]));
        AssertInvalid(
            $"There is no configuration for the operator that is chained by the edge {edge}.",
            withUnknownOperator);

        var withoutOperator = new TestChain();
        withoutOperator
            .Main(Operator("one"), StringSerializer.Instance)
            .Chain<string>((IStreamOperatorFactory<string>)null!, StringSerializer.Instance);
        AssertInvalid("The configuration of 'operator 1' has no operator.", withoutOperator);
    }

    private void AssertInvalid(string expectedMessage, TestChain description) =>
        Assert.StartsWith(
            expectedMessage, Assert.Throws<StreamTaskException>(() => Create(description)).Message);

    // ------------------------------------------------------------------------
    //  Tasks that had already finished in the checkpoint
    // ------------------------------------------------------------------------

    [Fact]
    public void TestFinishedChain()
    {
        var description = new TestChain();
        TestChain.Operator<string> one = description
            .Main(
                SimpleOperatorFactory.Of(Operator("one")),
                StringSerializer.Instance,
                StringSerializer.Instance,
                StringSerializer.Instance)
            .Send();
        TestChain.Operator<string> three = one
            .Chain(Operator("two"), StringSerializer.Instance)
            .Chain(new EventFactory(_calls), StringSerializer.Instance)
            .Send();
        var chain = new FinishedOperatorChain<string, RecordingOperator>(CreateTask(description), Writers(2));

        Assert.True(chain.IsTaskDeployedAsFinished);
        chain.InitializeStateAndOpenOperators(CreateStateInitializer());
        chain.PrepareSnapshotPreBarrier(7);
        chain.NotifyCheckpointComplete(7);
        chain.NotifyCheckpointAborted(7);
        chain.NotifyCheckpointSubsumed(7);
        chain.EndInput(1);
        chain.FinishOperators(StopMode.Drain);

        // the checkpoint coordinator only has to know that the first and the last operator are part of the
        // checkpoint
        Assert.Equal(new HashSet<OperatorID> { one.Id, three.Id }, Snapshot(chain).Keys.ToHashSet());
        Assert.Equal([(three.Id, new AcknowledgeCheckpointEvent(7))], _events.Events);
        Assert.Throws<NotSupportedException>(
            () => chain.DispatchOperatorEvent(three.Id, new TestEvent("a")));
        chain.CloseAllOperators();
        AssertCalls();

        // the end of time is sent once all inputs have reached it
        IInput<string> input = chain.GetFinishedOnRestoreInputOrDefault(chain.MainOperator!);
        input.ProcessWatermark(Watermark.MaxWatermark);
        Assert.All(_received, Assert.Empty);
        input.ProcessWatermark(Watermark.MaxWatermark);
        Assert.All(_received, elements => Assert.Equal([Watermark.MaxWatermark], elements));
        Assert.Throws<InvalidOperationException>(() => input.ProcessWatermark(new Watermark(1)));
        Assert.Throws<InvalidOperationException>(() => input.ProcessElement(new StreamRecord<string>("a")));
        Assert.Throws<InvalidOperationException>(
            () => input.SetKeyContextElement(new StreamRecord<string>("a")));
        Assert.Throws<InvalidOperationException>(() => input.ProcessWatermarkStatus(WatermarkStatus.Idle));
        Assert.Throws<InvalidOperationException>(
            () => input.ProcessLatencyMarker(new LatencyMarker(1, new OperatorID(), 0)));
    }

    [Fact]
    public void TestOutputOfFinishedChain()
    {
        var description = new TestChain();
        description.Main(Operator("one"), StringSerializer.Instance).Send().Send();
        var chain = new FinishedOperatorChain<string, RecordingOperator>(CreateTask(description), Writers(2));
        IWatermarkGaugeExposingOutput<StreamRecord<string>> output = chain.MainOperatorOutput;
        var attributes = new RecordAttributesBuilder([]).SetBacklog(true).Build();

        var generalizedWatermark = new WatermarkEvent(new LongWatermark(1, "id"), false);

        output.EmitWatermark(Watermark.MaxWatermark);
        output.EmitRecordAttributes(attributes);
        output.EmitWatermark(generalizedWatermark);

        object[] expected = [Watermark.MaxWatermark, attributes, generalizedWatermark];
        Assert.All(_received, elements => Assert.Equal(expected, elements));
        Assert.Equal(long.MaxValue, output.WatermarkGauge.GetValue());
        Assert.Throws<InvalidOperationException>(() => output.Collect(new StreamRecord<string>("a")));
        Assert.Throws<InvalidOperationException>(
            () => output.Collect(SideOutput, new StreamRecord<string>("a")));
        Assert.Throws<InvalidOperationException>(() => output.EmitWatermarkStatus(WatermarkStatus.Idle));
        Assert.Throws<InvalidOperationException>(
            () => output.EmitLatencyMarker(new LatencyMarker(1, new OperatorID(), 0)));
    }

    [Fact]
    public void TestRunningChainUsesItsMainOperator()
    {
        OperatorChain<string, RecordingOperator> chain = Create(Chain("one"));

        Assert.False(chain.IsTaskDeployedAsFinished);
        Assert.Same(chain.MainOperator, chain.GetFinishedOnRestoreInputOrDefault(chain.MainOperator!));
    }

    // ------------------------------------------------------------------------
    //  Operator Chain Setup Utils
    // ------------------------------------------------------------------------

    private RecordingOperator Operator(string name, params string[] failsAt) => new(name, _calls, failsAt);

    private TestChain Chain(params string[] names)
    {
        var description = new TestChain();
        TestChain.Operator<string> @operator =
            description.Main(Operator(names[0]), StringSerializer.Instance);
        foreach (string name in names.Skip(1))
        {
            @operator = @operator.Chain(Operator(name), StringSerializer.Instance);
        }

        return description;
    }

    private OperatorChain<string, RecordingOperator> Create(TestChain description) =>
        Create<RecordingOperator>(description);

    private RegularOperatorChain<string, TOperator> Create<TOperator>(TestChain description)
        where TOperator : class, IStreamOperator<string>
    {
        MockStreamTask task = CreateTask(description);
        return new(task, Writers(task.Configuration.GetVertexNonChainedOutputs().Count));
    }

    private OperatorChain Create(TestChain description, MockResultPartitionWriter[] partitions) =>
        new RegularOperatorChain<string, RecordingOperator>(CreateTask(description), Writers(partitions));

    private MockStreamTask CreateTask(TestChain description)
    {
        var configuration = new Configuration();
        description.WriteTo(configuration);
        return new(
            new TestEnvironment
            {
                TaskConfiguration = configuration,
                MetricGroup = _metricGroup,
                OperatorCoordinatorEventGateway = _events,
            },
            new TestProcessingTimeService());
    }

    private IRecordWriterDelegate<SerializationDelegate<StreamElement>> Writers(int count)
    {
        var serializer = new StreamElementSerializer<string>(StringSerializer.Instance);
        _received.AddRange(Enumerable.Range(0, count).Select(_ => new List<object>()));
        return Writers(
            [
                .. _received.Select(
                    elements => new RecordOrEventCollectingResultPartitionWriter(elements, serializer)),
            ]);
    }

    private static MultipleRecordWriters<SerializationDelegate<StreamElement>> Writers(
        MockResultPartitionWriter[] partitions) =>
        new(
            [
                .. partitions.Select(
                    partition =>
                        new RecordWriterBuilder<SerializationDelegate<StreamElement>>().Build(partition)),
            ]);

    /// <summary>Creates writers with a thread that flushes the partition all the time.</summary>
    private static MultipleRecordWriters<SerializationDelegate<StreamElement>> FlushingWriters(
        FlushCountingResultPartitionWriter[] partitions) =>
        new(
            [
                .. partitions.Select(
                    partition => partition.CreateWriter<SerializationDelegate<StreamElement>>()),
            ]);

    private static StreamTaskStateInitializerImpl CreateStateInitializer() =>
        new(new TestEnvironment(), new HashMapStateBackend());

    private static Dictionary<OperatorID, OperatorSnapshotFutures> Snapshot(
        OperatorChain chain, Dictionary<OperatorID, OperatorSnapshotFutures>? snapshots = null)
    {
        snapshots ??= [];
        chain.SnapshotState(
            snapshots,
            new CheckpointMetaData(7, 70),
            CheckpointOptions.ForCheckpointWithDefaultLocation(),
            () => true,
            new MemCheckpointStreamFactory(1000));
        return snapshots;
    }

    /// <summary>Checks the calls since the last check.</summary>
    private void AssertCalls(params string[] expected)
    {
        Assert.Equal(expected, _calls.Value);
        _calls.Value.Clear();
    }

    private long CountOf(string operatorName, string metric) =>
        Assert.IsAssignableFrom<ICounter>(_metrics[(operatorName, metric)]).Count;

    private long GaugeOf(string operatorName, string metric) =>
        Assert.IsAssignableFrom<IGauge<long>>(_metrics[(operatorName, metric)]).GetValue();

    // ------------------------------------------------------------------------
    //  Test Operator Implementations
    // ------------------------------------------------------------------------

    /// <summary>Records what happens to it.</summary>
    /// <param name="name">The name of the operator, which it adds to each record.</param>
    /// <param name="calls">Gets the calls.</param>
    /// <param name="failsAt">The calls at which the operator throws an exception.</param>
    private sealed class RecordingOperator(
        string name, SharedReference<List<string>> calls, params string[] failsAt)
        : AbstractStreamOperator<string>, IOneInputStreamOperator<string, string>, IBoundedOneInput
    {
        public string Name => name;

        private void Record(string call)
        {
            calls.Value.Add($"{name}: {call}");
            FailAt(call);
        }

        private void FailAt(string call)
        {
            if (failsAt.Contains(call))
            {
                throw new IOException($"{name}: {call}");
            }
        }

        public override void InitializeState(IStateInitializationContext context) => Record("initialize");

        public override void Open() => Record("open");

        public void ProcessElement(StreamRecord<string> element)
        {
            Record("element " + element.Value);
            if (element.Value.EndsWith('!'))
            {
                Output.Collect(SideOutput, new StreamRecord<string>(element.Value));
            }

            Output.Collect(new StreamRecord<string>($"{element.Value}, {name}"));
        }

        public override void ProcessWatermark(Watermark mark)
        {
            FailAt("watermark");
            base.ProcessWatermark(mark);
        }

        public override void ProcessWatermarkStatus(WatermarkStatus watermarkStatus)
        {
            FailAt("status");
            base.ProcessWatermarkStatus(watermarkStatus);
        }

        public override void ProcessLatencyMarker(LatencyMarker latencyMarker)
        {
            FailAt("latency marker");
            base.ProcessLatencyMarker(latencyMarker);
        }

        public override void ProcessRecordAttributes(RecordAttributes recordAttributes)
        {
            FailAt("attributes");
            base.ProcessRecordAttributes(recordAttributes);
        }

        public override void ProcessWatermark(WatermarkEvent watermark) => FailAt("generalized watermark");

        public void EndInput() => Record("end of input");

        public override void Finish() => Record("finish");

        public override void Close()
        {
            base.Close();
            Record("close");
        }

        public override void PrepareSnapshotPreBarrier(long checkpointId) =>
            Record($"prepare {checkpointId}");

        public override OperatorSnapshotFutures SnapshotState(
            long checkpointId,
            long timestamp,
            CheckpointOptions checkpointOptions,
            ICheckpointStreamFactory factory)
        {
            Record($"snapshot {checkpointId} at {timestamp}");
            return new();
        }

        public override void NotifyCheckpointComplete(long checkpointId) =>
            Record($"completed {checkpointId}");

        public override void NotifyCheckpointAborted(long checkpointId) => Record($"aborted {checkpointId}");
    }

    private sealed class SubsumedRecorder : AbstractStreamOperator<string>, IInternalCheckpointListener
    {
        public List<long> Subsumed { get; } = [];

        public override OperatorID OperatorID { get; } = new();

        public override OperatorSnapshotFutures SnapshotState(
            long checkpointId,
            long timestamp,
            CheckpointOptions checkpointOptions,
            ICheckpointStreamFactory factory) => new();

        void IInternalCheckpointListener.NotifyCheckpointSubsumed(long checkpointId) =>
            Subsumed.Add(checkpointId);
    }

    private sealed class BoundedOperator : AbstractStreamOperator<string>, IBoundedMultiInput
    {
        public List<int> EndedInputs { get; } = [];

        public void EndInput(int inputId) => EndedInputs.Add(inputId);
    }

    /// <summary>An input that sends everything to an output.</summary>
    private sealed class ForwardingInput(IOutput<StreamRecord<string>> output) : IInput<string>
    {
        public void ProcessElement(StreamRecord<string> element) => output.Collect(element);

        public void ProcessWatermark(Watermark mark) => output.EmitWatermark(mark);

        public void ProcessWatermarkStatus(WatermarkStatus watermarkStatus) =>
            output.EmitWatermarkStatus(watermarkStatus);

        public void ProcessLatencyMarker(LatencyMarker latencyMarker) =>
            output.EmitLatencyMarker(latencyMarker);

        public void SetKeyContextElement(StreamRecord<string> record)
        {
        }
    }

    private sealed class IgnoresInvalidNumbers : IFlatMapFunction<string, string>
    {
        public void FlatMap(string value, ICollector<string> output)
        {
            try
            {
                output.Collect(int.Parse(value).ToString());
            }
            catch (FormatException)
            {
            }
        }
    }

    private sealed class ThrowingMap(Exception exception) : IMapFunction<string, string>
    {
        public string Map(string value) => throw exception;
    }

    private sealed class NumberToString : IMapFunction<int, string>
    {
        public string Map(int value) => "";
    }

    private sealed record TestEvent(string Text) : IOperatorEvent;

    private sealed class FailingFactory
        : AbstractStreamOperatorFactory<string>, IOneInputStreamOperatorFactory<string, string>
    {
        public override Type StreamOperatorClass => typeof(RecordingOperator);

        public override IStreamOperator<string> CreateStreamOperator(
            StreamOperatorParameters<string> parameters) => throw new IOException("failing factory");
    }

    /// <summary>Creates an operator that answers the events of its coordinator.</summary>
    private sealed class EventFactory(SharedReference<List<string>> calls)
        : AbstractStreamOperatorFactory<string>, IOneInputStreamOperatorFactory<string, string>
    {
        public override Type StreamOperatorClass => typeof(EventOperator);

        public override IStreamOperator<string> CreateStreamOperator(
            StreamOperatorParameters<string> parameters)
        {
            OperatorID id = parameters.StreamConfig.OperatorID;
            var @operator = new EventOperator(
                parameters, calls, parameters.OperatorEventDispatcher.GetOperatorEventGateway(id));
            parameters.OperatorEventDispatcher.RegisterEventHandler(id, @operator);
            return @operator;
        }
    }

    private sealed class EventOperator : AbstractStreamOperator<string>,
        IOneInputStreamOperator<string, string>,
        IOperatorEventHandler
    {
        private readonly SharedReference<List<string>> _calls;

        private readonly IOperatorEventGateway _gateway;

        public EventOperator(
            StreamOperatorParameters<string> parameters,
            SharedReference<List<string>> calls,
            IOperatorEventGateway gateway)
            : base(parameters)
        {
            _calls = calls;
            _gateway = gateway;
        }

        public void ProcessElement(StreamRecord<string> element) => Output.Collect(element);

        public void HandleOperatorEvent(IOperatorEvent @event)
        {
            string text = Assert.IsType<TestEvent>(@event).Text;
            _calls.Value.Add($"event {text}");
            _gateway.SendEventToCoordinator(new TestEvent($"answer to {text}"));
        }
    }
}
