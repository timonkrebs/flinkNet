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

using System.Reflection;
using FlinkNet.Api.Common;
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.Operators;
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Configuration;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Hashmap;
using FlinkNet.Streaming.Api.Graph;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>This test secures the lifecycle of <see cref="AbstractUdfStreamOperator{TOut, TFunction}"/>,
/// including it's UDF handling. Java's test runs a source in a task, whereas the port uses an operator with
/// one input and its harness until there are tasks.</summary>
public class AbstractUdfStreamOperatorLifecycleTest
{
    private static readonly string[] ExpectedCallOrderFull =
    [
        "OPERATOR::Setup",
        "UDF::RuntimeContext",
        "OPERATOR::InitializeState",
        "OPERATOR::Open",
        "UDF::Open",
        "OPERATOR::ProcessElement",
        "UDF::Map",
        "OPERATOR::PrepareSnapshotPreBarrier",
        "OPERATOR::SnapshotState",
        "OPERATOR::NotifyCheckpointComplete",
        "UDF::NotifyCheckpointComplete",
        "OPERATOR::NotifyCheckpointAborted",
        "UDF::NotifyCheckpointAborted",
        "OPERATOR::Finish",
        "OPERATOR::Close",
        "UDF::Close",
    ];

    private readonly List<string> _actualOrder = [];

    [Fact]
    public void TestAllMethodsRegisteredInTest()
    {
        // If this fails, new members have been introduced. Please register them with this test and ensure to
        // document their position in the lifecycle (if applicable).
        Assert.Equal(
            new[]
            {
                "Close()",
                "Finish()",
                "InitializeState(IStreamTaskStateInitializer)",
                "NotifyCheckpointAborted(Int64)",
                "NotifyCheckpointComplete(Int64)",
                "Open()",
                "PrepareSnapshotPreBarrier(Int64)",
                "SetCurrentKey(Object)",
                "SetKeyContextElement1(StreamRecord)",
                "SetKeyContextElement2(StreamRecord)",
                "SnapshotState(Int64, Int64, CheckpointOptions, ICheckpointStreamFactory)",
                "get_CurrentKey()",
                "get_MetricGroup()",
                "get_OperatorAttributes()",
                "get_OperatorID()",
            },
            GetMethods(typeof(IStreamOperator<int>)));
        Assert.Equal(
            new[]
            {
                "Close()",
                "Open(IOpenContext)",
                "UseInterruptibleTimers(IReadableConfig)",
                "get_RuntimeContext()",
                "set_RuntimeContext(IRuntimeContext)",
            },
            GetMethods(typeof(IRichFunction)));

        static IEnumerable<string> GetMethods(Type type) =>
            type.GetInterfaces()
                .Append(type)
                .SelectMany(declaringType => declaringType.GetMethods(
                    BindingFlags.Instance | BindingFlags.Public | BindingFlags.DeclaredOnly))
                .Select(method =>
                    $"{method.Name}({string.Join(", ", method.GetParameters()
                        .Select(parameter => parameter.ParameterType.Name))})")
                .Order(StringComparer.Ordinal);
    }

    [Fact]
    public void TestLifeCycleFull()
    {
        using var testHarness = new OneInputStreamOperatorTestHarness<int, int>(
            new LifecycleTrackingOperator(new TrackingFunction(_actualOrder), _actualOrder));

        testHarness.Open();
        testHarness.ProcessElement(5, 0);
        testHarness.PrepareSnapshotPreBarrier(1);
        testHarness.Snapshot(1, 0);
        testHarness.NotifyOfCompletedCheckpoint(1);
        testHarness.Operator.NotifyCheckpointAborted(2);
        testHarness.Close();

        Assert.Equal(ExpectedCallOrderFull, _actualOrder);
    }

    /// <summary>Not in Java: an operator can also get everything that it needs in its constructor. In Java,
    /// its function doesn't get a runtime context then.</summary>
    [Fact]
    public void TestLifeCycleOfOperatorWithParameters()
    {
        var function = new TrackingFunction(_actualOrder);
        using var testHarness =
            new OneInputStreamOperatorTestHarness<int, int>(new TrackingFactory(function, _actualOrder));

        testHarness.Open();
        testHarness.ProcessElement(5, 0);
        testHarness.PrepareSnapshotPreBarrier(1);
        testHarness.Snapshot(1, 0);
        testHarness.NotifyOfCompletedCheckpoint(1);
        testHarness.Operator.NotifyCheckpointAborted(2);

        Assert.Same(testHarness.Operator.RuntimeContext, function.RuntimeContext);
        Assert.Same(
            testHarness.ProcessingTimeService, testHarness.Operator.RuntimeContext.ProcessingTimeService);

        testHarness.Close();

        Assert.Equal(ExpectedCallOrderFull, _actualOrder);
    }

    /// <summary>Not in Java, which doesn't close the function in this case.</summary>
    [Fact]
    public void TestFunctionIsClosedIfStateCannotBeReleased()
    {
        var failure = new IOException("Expected exception.");
        var function = new TrackingFunction(_actualOrder);
        var testHarness = new OneInputStreamOperatorTestHarness<int, int>(new StreamMap<int, int>(function))
        {
            StateBackend = new FailingStateBackend(failure),
        };
        testHarness.Open();

        Assert.Same(failure, Assert.Throws<IOException>(testHarness.Close));

        Assert.Equal("UDF::Close", _actualOrder[^1]);
    }

    /// <summary>Not in Java: both failures are visible.</summary>
    [Fact]
    public void TestStateAndFunctionFailToClose()
    {
        var failure = new IOException("Expected exception.");
        var functionFailure = new InvalidOperationException("Expected exception of the function.");
        var testHarness = new OneInputStreamOperatorTestHarness<int, int>(
            new StreamMap<int, int>(new TrackingFunction(_actualOrder, functionFailure)))
        {
            StateBackend = new FailingStateBackend(failure),
        };
        testHarness.Open();

        Assert.Equal(
            new Exception[] { failure, functionFailure },
            Assert.Throws<AggregateException>(testHarness.Close).InnerExceptions);
    }

    /// <summary>Not in Java: only a rich function is opened and closed.</summary>
    [Fact]
    public void TestFunctionWithoutLifeCycle()
    {
        using var testHarness = new OneInputStreamOperatorTestHarness<int, int>(
            new StreamMap<int, int>(new PlusOne()));

        testHarness.Open();
        testHarness.ProcessElement(5, 0);
        testHarness.Snapshot(1, 0);
        testHarness.NotifyOfCompletedCheckpoint(1);
        testHarness.Close();

        Assert.Equal(new[] { 6 }, testHarness.ExtractOutputValues());
    }

    /// <summary>Not in Java</summary>
    [Fact]
    public void TestOutputTypeIsPassedToFunction()
    {
        var config = new ExecutionConfig();
        var function = new NeedsOutputType();

        SimpleOperatorFactory<int> factory =
            SimpleOperatorFactory.Of(new StreamMap<int, int>(new Wrapper(new Wrapper(function))));
        Assert.True(factory.IsOutputTypeConfigurable);
        factory.SetOutputType(BasicTypeInfo.IntTypeInfo, config);

        Assert.Equal((BasicTypeInfo.IntTypeInfo, config), function.OutputType);
    }

    /// <summary>Not in Java: with interruptible timers, a mail is executed between two timers, and the
    /// watermark follows after the last one. This needs the setting, unaligned checkpoints, and a function
    /// that allows it.</summary>
    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public void TestInterruptibleTimers(bool enabled, bool supported)
    {
        var jobConfiguration = new Configuration();
        jobConfiguration.Set(CheckpointingOptions.CheckpointingInterval, TimeSpan.FromSeconds(1));
        jobConfiguration.Set(CheckpointingOptions.EnableUnaligned, true);
        jobConfiguration.Set(CheckpointingOptions.EnableUnalignedInterruptibleTimers, enabled);
        using var testHarness = new KeyedOneInputStreamOperatorTestHarness<int, int, string>(
            new TimerOperator(new Interruptible(supported)),
            value => value,
            BasicTypeInfo.IntTypeInfo,
            new TestEnvironment { JobConfiguration = jobConfiguration });
        testHarness.Open();
        testHarness.ProcessElement(1, 0);
        testHarness.ProcessElement(2, 0);
        IMailboxExecutor mailbox = testHarness.TaskMailbox;
        mailbox.Execute(() => testHarness.Output.Enqueue("mail"), "Checkpoint");

        testHarness.ProcessWatermark(10);
        testHarness.TaskMailbox.RunAll();

        object[] expected = enabled && supported
            ? [new StreamRecord<string>("1"), "mail", new StreamRecord<string>("2"), new Watermark(10)]
            : [new StreamRecord<string>("1"), new StreamRecord<string>("2"), new Watermark(10), "mail"];
        Assert.Equal(expected, testHarness.Output);
    }

    private class TrackingFunction(List<string> actualOrder, Exception? closeFailure = null)
        : RichMapFunction<int, int>, ICheckpointListener
    {
        public override IRuntimeContext RuntimeContext
        {
            get => base.RuntimeContext;
            set
            {
                actualOrder.Add("UDF::RuntimeContext");
                base.RuntimeContext = value;
            }
        }

        public override void Open(IOpenContext openContext)
        {
            actualOrder.Add("UDF::Open");
            base.Open(openContext);
        }

        public override int Map(int value)
        {
            actualOrder.Add("UDF::Map");
            return value;
        }

        public void NotifyCheckpointComplete(long checkpointId)
        {
            Assert.Equal(1, checkpointId);
            actualOrder.Add("UDF::NotifyCheckpointComplete");
        }

        public void NotifyCheckpointAborted(long checkpointId)
        {
            Assert.Equal(2, checkpointId);
            actualOrder.Add("UDF::NotifyCheckpointAborted");
        }

        public override void Close()
        {
            actualOrder.Add("UDF::Close");
            base.Close();
            if (closeFailure is not null)
            {
                throw closeFailure;
            }
        }
    }

    private sealed class LifecycleTrackingOperator
        : AbstractUdfStreamOperator<int, TrackingFunction>, IOneInputStreamOperator<int, int>
    {
        private readonly List<string>? _actualOrder;

        public LifecycleTrackingOperator(TrackingFunction function, List<string> actualOrder)
            : base(function)
        {
            _actualOrder = actualOrder;
        }

        public LifecycleTrackingOperator(
            StreamOperatorParameters<int> parameters, TrackingFunction function, List<string> actualOrder)
            : base(parameters, function)
        {
            _actualOrder = actualOrder;
        }

        protected internal override void Setup(
            StreamTask containingTask, StreamConfig config, IOutput<StreamRecord<int>> output)
        {
            // the constructor of the base class calls this method before the list is set
            _actualOrder?.Add("OPERATOR::Setup");
            base.Setup(containingTask, config, output);
        }

        public override void InitializeState(IStateInitializationContext context)
        {
            _actualOrder!.Add("OPERATOR::InitializeState");
            base.InitializeState(context);
        }

        public override void Open()
        {
            _actualOrder!.Add("OPERATOR::Open");
            base.Open();
        }

        public void ProcessElement(StreamRecord<int> element)
        {
            _actualOrder!.Add("OPERATOR::ProcessElement");
            Output.Collect(element.Replace(UserFunction.Map(element.Value)));
        }

        public override void PrepareSnapshotPreBarrier(long checkpointId)
        {
            _actualOrder!.Add("OPERATOR::PrepareSnapshotPreBarrier");
            base.PrepareSnapshotPreBarrier(checkpointId);
        }

        public override void SnapshotState(IStateSnapshotContext context)
        {
            _actualOrder!.Add("OPERATOR::SnapshotState");
            base.SnapshotState(context);
        }

        public override void NotifyCheckpointComplete(long checkpointId)
        {
            _actualOrder!.Add("OPERATOR::NotifyCheckpointComplete");
            base.NotifyCheckpointComplete(checkpointId);
        }

        public override void NotifyCheckpointAborted(long checkpointId)
        {
            _actualOrder!.Add("OPERATOR::NotifyCheckpointAborted");
            base.NotifyCheckpointAborted(checkpointId);
        }

        public override void Finish()
        {
            _actualOrder!.Add("OPERATOR::Finish");
            base.Finish();
        }

        public override void Close()
        {
            _actualOrder!.Add("OPERATOR::Close");
            base.Close();
        }
    }

    private sealed class TrackingFactory(TrackingFunction function, List<string> actualOrder)
        : AbstractStreamOperatorFactory<int>, IOneInputStreamOperatorFactory<int, int>
    {
        public override Type StreamOperatorClass => typeof(LifecycleTrackingOperator);

        public override IStreamOperator<int> CreateStreamOperator(StreamOperatorParameters<int> parameters)
        {
            actualOrder.Add("OPERATOR::Setup");
            return new LifecycleTrackingOperator(parameters, function, actualOrder);
        }
    }

    /// <summary>The state of its operators can't be released.</summary>
    private sealed class FailingStateBackend(Exception failure) : HashMapStateBackend
    {
        public override IOperatorStateBackend CreateOperatorStateBackend(
            OperatorStateBackendParameters parameters)
        {
            IOperatorStateBackend backend = base.CreateOperatorStateBackend(parameters);
            var failingBackend = DispatchProxy.Create<IOperatorStateBackend, FailingOperatorStateBackend>();
            ((FailingOperatorStateBackend)failingBackend).Initialize(backend, failure);
            return failingBackend;
        }
    }

    public class FailingOperatorStateBackend : DispatchProxy
    {
        private IOperatorStateBackend _backend = null!;

        private Exception _failure = null!;

        public void Initialize(IOperatorStateBackend backend, Exception failure)
        {
            _backend = backend;
            _failure = failure;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            object? result = targetMethod!.Invoke(_backend, args);
            return targetMethod.Name == nameof(IDisposable.Dispose) ? throw _failure : result;
        }
    }

    private sealed class PlusOne : IMapFunction<int, int>
    {
        public int Map(int value) => value + 1;
    }

    private sealed class Wrapper(IMapFunction<int, int> wrappedFunction)
        : WrappingFunction<IMapFunction<int, int>>(wrappedFunction), IMapFunction<int, int>
    {
        public int Map(int value) => WrappedFunction.Map(value);
    }

    private sealed class NeedsOutputType : IMapFunction<int, int>, IOutputTypeConfigurable<int>
    {
        public (TypeInformation<int> Type, ExecutionConfig Config) OutputType { get; private set; }

        public int Map(int value) => value;

        public void SetOutputType(TypeInformation<int> outTypeInfo, ExecutionConfig executionConfig) =>
            OutputType = (outTypeInfo, executionConfig);
    }

    private sealed class Interruptible(bool supported) : AbstractRichFunction
    {
        public override bool UseInterruptibleTimers(IReadableConfig config) => supported;
    }

    /// <summary>Sets a timer for each element, and emits its key when it fires.</summary>
    private sealed class TimerOperator(Interruptible function)
        : AbstractUdfStreamOperator<string, Interruptible>(function),
            IOneInputStreamOperator<int, string>,
            ITriggerable<int, VoidNamespace>
    {
        private IInternalTimerService<VoidNamespace> _timerService = null!;

        public override void Open()
        {
            base.Open();
            _timerService = GetInternalTimerService("timers", VoidNamespaceSerializer.Instance, this);
        }

        public void ProcessElement(StreamRecord<int> element) =>
            _timerService.RegisterEventTimeTimer(VoidNamespace.Instance, element.Value);

        public void OnEventTime(IInternalTimer<int, VoidNamespace> timer) =>
            Output.Collect(new StreamRecord<string>(CurrentKey!.ToString()!));

        public void OnProcessingTime(IInternalTimer<int, VoidNamespace> timer) =>
            throw new NotSupportedException();
    }
}
