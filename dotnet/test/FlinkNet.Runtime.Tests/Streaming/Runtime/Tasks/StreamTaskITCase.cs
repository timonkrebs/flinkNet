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

using System.Collections;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Configuration;
using FlinkNet.Core.Fs;
using FlinkNet.Metrics;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Deployment;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.Io.Network;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Shuffle;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.TaskManager;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.Partitioner;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Streaming.Runtime.Tasks.Mailbox;
using FlinkNet.Tests.Runtime.Io.Network;
using FlinkNet.Tests.Runtime.TaskManager;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util;
using FlinkNet.Util.Concurrent;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

using Configuration = FlinkNet.Configuration.Configuration;
using IProcessingTimeService = FlinkNet.Streaming.Runtime.Tasks.IProcessingTimeService;
using StringTask = OneInputStreamTask<string, string>;

/// <summary>
/// Tests for <see cref="StreamTask"/>s that run in a <see cref="RuntimeTask"/>, as in a TaskManager.
///
/// <para>Apart from the tests of Java's class of this name, these are the ones of <c>StreamTaskTest</c> and
/// <c>StreamTaskCancellationTest</c> that need such a task.</para>
/// </summary>
public sealed class StreamTaskITCase : IDisposable
{
    private readonly NettyShuffleEnvironment _shuffleEnvironment =
        new NettyShuffleEnvironmentBuilder().Build();

    public void Dispose() => _shuffleEnvironment.Dispose();

    // ------------------------------------------------------------------------
    //  Java's StreamTaskITCase
    // ------------------------------------------------------------------------

    /// <summary>PORT NOTE: Java's test also has the state DEPLOYING, but a task never reports it. The task of
    /// this case fails since its operator can't be created, which is the next test here.</summary>
    [Theory]
    [InlineData(ExecutionState.Initializing)]
    [InlineData(ExecutionState.Running)]
    public void TestRecordWriterClosedOnTransitStateError(ExecutionState executionState)
    {
        // Throw the exception when the state updating to the expected one.
        var taskManagerActions = new FailingTaskManagerActions(executionState);
        Exception failure = TestRecordWriterClosedOnError(taskManagerActions: taskManagerActions);
        Assert.Same(taskManagerActions.Failure, failure);
    }

    [Fact]
    public void TestRecordWriterClosedIfOperatorCannotBeCreated()
    {
        Exception failure = TestRecordWriterClosedOnError(new FailingOperatorFactory());
        Assert.NotNull(ExceptionUtils.FindException<NotSupportedException>(failure));
    }

    [Fact]
    public void TestFailInEndOfConstructor()
    {
        var configuration = new Configuration();
        // Set the wrong setting type for forcing the fail during read.
        configuration.SetString(TaskManagerOptions.BufferDebloatPeriod.Key, "a");
        Exception failure = TestRecordWriterClosedOnError(taskManagerConfiguration: configuration);
        Assert.Contains("Could not parse value 'a'", failure.Message);
    }

    /// <summary>Not in Java: if the writer of another output can't be created.</summary>
    [Fact]
    public void TestRecordWriterClosedIfNextOneCannotBeCreated()
    {
        Exception failure = TestRecordWriterClosedOnError(timeoutOfNextOutput: -2);
        Assert.NotNull(ExceptionUtils.FindException<ArgumentOutOfRangeException>(failure));
    }

    private static Exception TestRecordWriterClosedOnError(
        IStreamOperatorFactory<string>? operatorFactory = null,
        Configuration? taskManagerConfiguration = null,
        ITaskManagerActions? taskManagerActions = null,
        long timeoutOfNextOutput = 1)
    {
        var chain = new TestChain();
        // The thread that flushes the output is only started if there is a timeout.
        chain.Main(
                operatorFactory ?? SimpleOperatorFactory.Of(new StreamTaskTest.IdentityOperator()),
                StringSerializer.Instance)
            .Send(bufferTimeout: 1)
            .Send(bufferTimeout: timeoutOfNextOutput);
        var writer = new StreamTaskTest.FlushCountingWriter();
        var nextWriter = new StreamTaskTest.FlushCountingWriter();
        RuntimeTask task = new TestTaskBuilder(new FixedWriters(writer, nextWriter))
        {
            Invokable = typeof(NoOpStreamTask),
            TaskConfiguration = chain.CreateTaskConfiguration(),
            TaskManagerConfiguration = taskManagerConfiguration ?? new Configuration(),
            TaskManagerActions = taskManagerActions ?? new RecordingTaskManagerActions(),
        }.Build();

        task.StartTaskThread();
        task.WaitForEnd();

        Assert.Equal(ExecutionState.Failed, task.ExecutionState);
        writer.AssertNoMoreFlushes();
        nextWriter.AssertNoMoreFlushes();
        return task.FailureCause!;
    }

    // ------------------------------------------------------------------------
    //  Java's StreamTaskTest
    // ------------------------------------------------------------------------

    /// <summary>This test checks that cancel calls that are issued before the operator is instantiated still
    /// lead to proper canceling.</summary>
    [Fact]
    public void TestEarlyCanceling()
    {
        var latches = new SharedReference<InvokableBehavior>(new InvokableBehavior());
        var chain = new TestChain();
        chain.Main(new SlowOperatorFactory(latches), StringSerializer.Instance);
        RuntimeTask task = CreateTask<StringTask>(chain);
        task.StartTaskThread();
        latches.Value.WaitUntilReached();

        // send a cancel. because the operator takes a long time to create, this hits the task before the
        // operator is there
        task.CancelExecution();
        latches.Value.Continue.Set();

        task.WaitForEnd();
        Assert.Equal(ExecutionState.Canceled, task.ExecutionState);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestStateBackendLoadingAndClosing(bool fail)
    {
        var stateBackend = new RecordingStateBackend();
        var taskManagerConfiguration = new Configuration();
        taskManagerConfiguration.Set(
            StateBackendOptions.StateBackend,
            InstantiationUtil.GetPortableTypeName(typeof(TestStateBackendFactory)));
        TestStateBackendFactory.Register(taskManagerConfiguration, stateBackend);
        var chain = new TestChain();
        chain.Main(new StreamTaskTest.IdentityOperator(), StringSerializer.Instance)
            .With(config => config.SetStateKeySerializer(StringSerializer.Instance));
        var behavior = new InvokableBehavior();
        if (fail)
        {
            behavior.Continue.Set();
        }

        RuntimeTask task = CreateTask<StateBackendTestTask>(chain, taskManagerConfiguration, behavior);
        task.StartTaskThread();
        // wait for clean termination
        task.WaitForEnd();

        // ensure that the state backends and stream iterables are closed ...
        // ... and disposed
        Assert.Equal(["Close", "Dispose"], stateBackend.OperatorStateBackendCalls);
        Assert.Equal(["Close", "Dispose"], stateBackend.Calls);
        Assert.Equal(["operator", "keyed"], StateBackendTestTask.ClosedRawInputs[task.ExecutionId]);
        Assert.Equal(fail ? ExecutionState.Failed : ExecutionState.Finished, task.ExecutionState);
    }

    /// <summary>The task doesn't hang if an operator can't save its state.</summary>
    [Fact]
    public void TestTaskAvoidHangingAfterSnapshotStateThrownException()
    {
        var failure = new IOException("Expected");
        var chain = new TestChain();
        chain.Main(
            new StreamTaskTest.SnapshotOperator(new(() => throw failure)), StringSerializer.Instance);
        var behavior = new InvokableBehavior();
        RuntimeTask task = CreateTask<WaitingStreamTask>(chain, behavior: behavior);
        task.StartTaskThread();
        // wait for the task starts doing the work.
        behavior.WaitUntilReached();

        // Checkpoint is triggered which should lead to exception
        task.TriggerCheckpointBarrier(42, 1, CheckpointOptions.ForCheckpointWithDefaultLocation());

        // The task doesn't hang but finished with FAILED state.
        task.WaitForEnd();
        Assert.Equal(ExecutionState.Failed, task.ExecutionState);
        Assert.Contains("Could not perform checkpoint 42", task.FailureCause!.Message);
        Assert.Same(failure, ExceptionUtils.FindException<IOException>(task.FailureCause));
    }

    // ------------------------------------------------------------------------
    //  Java's StreamTaskCancellationTest
    // ------------------------------------------------------------------------

    [Fact]
    public void TestCanceleablesCanceledOnCancelTaskError()
    {
        var behavior = new InvokableBehavior();
        RuntimeTask task = CreateTask<CancelFailingTask>(CreateIdentityChain(), behavior: behavior);

        // start the task and wait until it runs
        // execution state RUNNING is not enough, we need to wait until the stream task's method is entered
        task.StartTaskThread();
        behavior.WaitUntilReached();

        // cancel the execution - this should lead to smooth shutdown
        task.CancelExecution();
        task.WaitForEnd();
        Assert.Equal(ExecutionState.Canceled, task.ExecutionState);
    }

    /// <summary>CancelTaskException can be thrown in a down stream task, for example if an upstream task was
    /// cancelled first and those two tasks were connected via a <see cref="LocalInputChannel"/>.
    /// <see cref="StreamTask"/> should be able to correctly handle such situation.</summary>
    [Fact]
    public void TestCancelTaskExceptionHandling()
    {
        RuntimeTask task = CreateTask<CancelThrowingTask>(CreateIdentityChain());

        task.StartTaskThread();
        task.WaitForEnd();

        Assert.Equal(ExecutionState.Canceled, task.ExecutionState);
    }

    // ------------------------------------------------------------------------
    //  Not in Java
    // ------------------------------------------------------------------------

    /// <summary>A function that waits for another computer ends right away if it uses its cancellation token.
    /// An interruption doesn't end such a call.</summary>
    [Fact]
    public void TestFunctionUsesCancellationToken()
    {
        using var server = new TcpListener(IPAddress.Loopback, 0);
        server.Start();
        var chain = new TestChain();
        chain.Main(
            new StreamMap<string, string>(new QueryFunction(((IPEndPoint)server.LocalEndpoint).Port)),
            StringSerializer.Instance);
        using var job = new LocalJob();
        LocalJob.Source<string> source = job.AddSource(StringSerializer.Instance, new BroadcastPartitioner());
        job.AddStep("query", typeof(StringTask), chain, parallelism: 1, source);
        job.Start();
        source.Emit("a");
        source.Flush();
        using Socket connection = server.AcceptSocket();
        connection.Receive(new byte[1]);

        job.Cancel();
        job.WaitForEnd();

        RuntimeTask task = Assert.Single(job.Tasks);
        Assert.Equal((ExecutionState.Canceled, null), (task.ExecutionState, task.FailureCause));
    }

    // ------------------------------------------------------------------------
    //  Test Utilities
    // ------------------------------------------------------------------------

    private static TestChain CreateIdentityChain()
    {
        var chain = new TestChain();
        chain.Main(new StreamTaskTest.IdentityOperator(), StringSerializer.Instance);
        return chain;
    }

    private RuntimeTask CreateTask<TTask>(
        TestChain chain, Configuration? taskManagerConfiguration = null, InvokableBehavior? behavior = null)
        where TTask : StreamTask =>
        new TestTaskBuilder(_shuffleEnvironment)
        {
            Invokable = typeof(TTask),
            TaskConfiguration = chain.CreateTaskConfiguration(),
            TaskManagerConfiguration = taskManagerConfiguration ?? new Configuration(),
            Behavior = behavior ?? new InvokableBehavior(),
        }.Build();

    /// <summary>Task that does nothing.</summary>
    private sealed class NoOpStreamTask(IEnvironment environment)
        : StreamTask<string, IStreamOperator<string>>(environment)
    {
        protected override void Init() => InputProcessor = new StreamTaskTest.EmptyInputProcessor();
    }

    /// <summary>A task without data that runs until it fails or is cancelled.</summary>
    private sealed class WaitingStreamTask(IEnvironment environment)
        : StreamTask<string, IStreamOperator<string>>(environment)
    {
        protected override void Init()
        {
        }

        protected override void ProcessInput(MailboxDefaultAction.IController controller)
        {
            InvokableBehavior.Get(Environment.ExecutionId).Reach();
            controller.SuspendDefaultAction();
        }
    }

    /// <summary>
    /// A task that locks for ever, fail in <see cref="CancelTask"/>. It can be only shut down cleanly if
    /// <see cref="StreamTask.Cancelables"/> are closed properly.
    /// </summary>
    private sealed class CancelFailingTask(IEnvironment environment)
        : StreamTask<string, IStreamOperator<string>>(environment)
    {
        protected override void Init()
        {
        }

        protected override void ProcessInput(MailboxDefaultAction.IController controller)
        {
            var @lock = new object();
            using (var holder = new LockHolder(@lock))
            {
                // cancellation should try and cancel this
                Cancelables.RegisterCloseable(holder);

                // wait till the lock holder has the lock
                holder.WaitForLock();

                // we are at the point where cancelling can happen
                InvokableBehavior.Get(Environment.ExecutionId).Reach();

                // try to acquire the lock - this is not possible as long as the lock holder thread lives
                using (Synchronized.On(@lock))
                {
                    // nothing
                }
            }

            controller.SuspendDefaultAction();
            MailboxProcessor.Suspend();
        }

        protected override void CancelTask() => throw new FlinkException("test exception");

        /// <summary>A thread that holds a lock as long as it lives.</summary>
        private sealed class LockHolder : IDisposable
        {
            private readonly ManualResetEventSlim _hasLock = new();
            private readonly ManualResetEventSlim _canceled = new();

            public LockHolder(object @lock) =>
                TestThread.Start(() =>
                {
                    lock (@lock)
                    {
                        _hasLock.Set();
                        // basically freeze this thread
                        _canceled.Wait();
                    }
                });

            public void WaitForLock() => _hasLock.Wait();

            public void Dispose() => _canceled.Set();
        }
    }

    /// <summary>A task that throws <see cref="CancelTaskException"/>.</summary>
    private sealed class CancelThrowingTask(IEnvironment environment)
        : StreamTask<string, IStreamOperator<string>>(environment)
    {
        protected override void Init()
        {
        }

        protected override void ProcessInput(MailboxDefaultAction.IController controller) =>
            throw new CancelTaskException();
    }

    /// <summary>Takes its time to create an operator, whether it is interrupted or not. In Java's test, the
    /// operator is slow to be deserialized.</summary>
    private sealed class SlowOperatorFactory(SharedReference<InvokableBehavior> latches)
        : AbstractStreamOperatorFactory<string>
    {
        public override Type StreamOperatorClass => typeof(StreamTaskTest.IdentityOperator);

        public override IStreamOperator<string> CreateStreamOperator(
            StreamOperatorParameters<string> parameters)
        {
            latches.Value.WaitForContinueUninterruptibly();
            return new StreamTaskTest.IdentityOperator();
        }
    }

    private sealed class FailingOperatorFactory : AbstractStreamOperatorFactory<string>
    {
        public override Type StreamOperatorClass => throw new NotSupportedException();

        public override IStreamOperator<string> CreateStreamOperator(
            StreamOperatorParameters<string> parameters) => throw new NotSupportedException();
    }

    /// <summary>Opens a connection for each record, and waits for an answer.</summary>
    private sealed class QueryFunction(int port) : AbstractRichFunction, IMapFunction<string, string>
    {
        public string Map(string value)
        {
            using var socket = new Socket(SocketType.Stream, ProtocolType.Tcp);
            socket.Connect(IPAddress.Loopback, port);
            using CancellationTokenRegistration registration =
                RuntimeContext.CancellationToken.Register(socket.Dispose);
            socket.Send([0]);
            socket.Receive(new byte[1]);
            return value;
        }
    }

    /// <summary>Gives a task the outputs of a test.</summary>
    private sealed class FixedWriters(params IResultPartitionWriter[] writers)
        : IShuffleEnvironment<IResultPartitionWriter, IndexedInputGate>
    {
        public int Start() => -1;

        public ShuffleIOOwnerContext CreateShuffleIOOwnerContext(
            string ownerName, ExecutionAttemptID executionAttemptID, IMetricGroup parentGroup) =>
            new(ownerName, executionAttemptID, parentGroup, parentGroup, parentGroup);

        public IReadOnlyList<IResultPartitionWriter> CreateResultPartitionWriters(
            ShuffleIOOwnerContext ownerContext,
            IReadOnlyList<ResultPartitionDeploymentDescriptor> resultPartitionDeploymentDescriptors) =>
            writers;

        public void ReleasePartitionsLocally(IReadOnlyCollection<ResultPartitionID> partitionIds)
        {
        }

        public IReadOnlyCollection<ResultPartitionID> GetPartitionsOccupyingLocalResources() => [];

        public IReadOnlyList<IndexedInputGate> CreateInputGates(
            ShuffleIOOwnerContext ownerContext,
            IReadOnlyList<InputGateDeploymentDescriptor> inputGateDeploymentDescriptors) => [];

        public void Dispose()
        {
        }
    }

    /// <summary>Creates the state backend of a test, whose name is in the configuration.</summary>
    internal sealed class TestStateBackendFactory : IStateBackendFactory<IStateBackend>
    {
        private static readonly ConcurrentDictionary<string, IStateBackend> StateBackends = [];

        private static readonly ConfigOption<string> Name =
            ConfigOptions.Key("test.state.backend").StringType().NoDefaultValue();

        public static void Register(Configuration configuration, IStateBackend stateBackend)
        {
            string name = Guid.NewGuid().ToString();
            StateBackends[name] = stateBackend;
            configuration.Set(Name, name);
        }

        public IStateBackend CreateFromConfig(IReadableConfig config) => StateBackends[config.Get(Name)!];
    }

    /// <summary>Ends as soon as it runs, or fails if the test wants it. It records what is closed.</summary>
    private sealed class StateBackendTestTask(IEnvironment environment)
        : StreamTask<string, IStreamOperator<string>>(environment)
    {
        public static readonly ConcurrentDictionary<ExecutionAttemptID, List<string>> ClosedRawInputs = [];

        protected override void Init()
        {
        }

        protected override void ProcessInput(MailboxDefaultAction.IController controller)
        {
            if (InvokableBehavior.Get(Environment.ExecutionId).Continue.IsSet)
            {
                throw new FlinkException("test");
            }

            controller.SuspendDefaultAction();
            MailboxProcessor.Suspend();
        }

        public override IStreamTaskStateInitializer CreateStreamTaskStateInitializer(
            SubTaskInitializationMetricsBuilder initializationMetrics) =>
            new StateInitializer(
                base.CreateStreamTaskStateInitializer(initializationMetrics),
                ClosedRawInputs.GetOrAdd(Environment.ExecutionId, _ => []));

        private sealed class StateInitializer(IStreamTaskStateInitializer initializer, List<string> closed)
            : IStreamTaskStateInitializer
        {
            public IStreamOperatorStateContext StreamOperatorStateContext(
                OperatorID operatorID,
                string operatorClassName,
                IProcessingTimeService processingTimeService,
                TypeSerializer? keySerializer,
                CloseableRegistry streamTaskCloseableRegistry,
                IMetricGroup metricGroup,
                double managedMemoryFraction,
                bool isUsingCustomRawKeyedState) =>
                new StateContext(
                    initializer.StreamOperatorStateContext(
                        operatorID,
                        operatorClassName,
                        processingTimeService,
                        keySerializer,
                        streamTaskCloseableRegistry,
                        metricGroup,
                        managedMemoryFraction,
                        isUsingCustomRawKeyedState),
                    streamTaskCloseableRegistry,
                    closed);
        }

        private sealed class StateContext(
            IStreamOperatorStateContext context, CloseableRegistry closeableRegistry, List<string> closed)
            : IStreamOperatorStateContext
        {
            public long? RestoredCheckpointId => context.RestoredCheckpointId;

            public IOperatorStateBackend OperatorStateBackend => context.OperatorStateBackend;

            public TypeSerializer? KeySerializer => context.KeySerializer;

            public ICheckpointableKeyedStateBackend? KeyedStateBackend => context.KeyedStateBackend;

            public IInternalTimeServiceManager? InternalTimerServiceManager =>
                context.InternalTimerServiceManager;

            public ICloseableIterable<StatePartitionStreamProvider> RawOperatorStateInputs { get; } =
                Replace(context.RawOperatorStateInputs, closeableRegistry, () => closed.Add("operator"));

            public ICloseableIterable<KeyGroupStatePartitionStreamProvider> RawKeyedStateInputs { get; } =
                Replace(context.RawKeyedStateInputs, closeableRegistry, () => closed.Add("keyed"));

            private static RecordingIterable<T> Replace<T>(
                ICloseableIterable<T> inputs, CloseableRegistry closeableRegistry, Action onDispose)
            {
                var replacement = new RecordingIterable<T>(inputs, onDispose);
                if (closeableRegistry.UnregisterCloseable(inputs))
                {
                    closeableRegistry.RegisterCloseable(replacement);
                }

                return replacement;
            }
        }

        private sealed class RecordingIterable<T>(ICloseableIterable<T> elements, Action onDispose)
            : ICloseableIterable<T>
        {
            public IEnumerator<T> GetEnumerator() => elements.GetEnumerator();

            IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

            public void Dispose()
            {
                onDispose();
                elements.Dispose();
            }
        }
    }
}
