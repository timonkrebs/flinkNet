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
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.JobGraphs.Tasks;
using FlinkNet.Runtime.Operators.Coordination;
using FlinkNet.Runtime.Plugable;
using FlinkNet.Runtime.Scheduler.Strategy;
using FlinkNet.Runtime.TaskManager;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.Partitioner;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Tests.Runtime.Deployment;
using FlinkNet.Tests.Runtime.Io.Network;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util.Clocks;
using Xunit;

namespace FlinkNet.Tests.Runtime.TaskManager;

using Configuration = FlinkNet.Configuration.Configuration;
using TaskExtensions = FlinkNet.Tests.TestUtils.TaskExtensions;

/// <summary>
/// A job whose tasks all run in this process and pass records to each other. The test takes over what the
/// JobManager does: it starts and cancels the tasks, triggers checkpoints and restores them.
/// </summary>
public sealed class LocalJob : IDisposable
{
    /// <summary>The number of key groups, which the partitions of <see cref="DeploymentTestUtils"/>
    /// use.</summary>
    public const int MaxParallelism = 128;

    private readonly LocalExchange _exchange;
    private readonly JobID _jobId = new();
    private readonly ExecutionGraphID _executionGraphId = new();
    private readonly List<Step> _steps = [];
    private readonly List<ResultPartition> _sourcePartitions = [];
    private readonly JobActions _actions;

    private volatile bool _isCancelled;

    public LocalJob(int numberOfBuffers = 1024, int bufferSize = 256)
    {
        _exchange = new LocalExchange(numberOfBuffers, bufferSize);
        _actions = new JobActions(this);
    }

    public Configuration JobConfiguration { get; init; } = new();

    public Configuration TaskManagerConfiguration { get; init; } = new();

    public ExecutionConfig ExecutionConfig { get; init; } = new();

    /// <summary>The checkpoint that the tasks restore, or null for a job that starts without state.</summary>
    public CompletedCheckpoint? RestoredCheckpoint { get; init; }

    public TestCheckpointResponder CheckpointResponder { get; } = new();

    /// <summary>What the tasks have reported to the TaskManager.</summary>
    public RecordingTaskManagerActions TaskManagerActions => _actions;

    /// <summary>The failure for which all tasks were cancelled, or null if no task has failed.</summary>
    public Exception? FirstFailure => _actions.FirstFailure;

    /// <summary>The tasks of all steps, in the order in which the steps were added.</summary>
    public IReadOnlyList<RuntimeTask> Tasks { get; private set; } = [];

    /// <summary>Adds a step whose records come from the test.</summary>
    /// <param name="serializer">Serializes the records.</param>
    /// <param name="partitioner">Chooses who gets a record.</param>
    /// <param name="parallelism">The number of partitions to which the test can write.</param>
    public Source<T> AddSource<T>(
        TypeSerializer<T> serializer, StreamPartitioner partitioner, int parallelism = 1) =>
        new(this, serializer, partitioner, parallelism);

    /// <summary>Adds a step.</summary>
    /// <param name="name">The name of the step.</param>
    /// <param name="invokable">The class of its tasks.</param>
    /// <param name="chain">The operators of each task. The first step that reads this one gets the records
    /// of the first output of the chain, and so on.</param>
    /// <param name="parallelism">The number of tasks.</param>
    /// <param name="inputs">The steps to read. Every task reads all of their tasks.</param>
    public Step AddStep(
        string name, Type invokable, TestChain chain, int parallelism, params Producer[] inputs)
    {
        var step = new Step(
            name, invokable, chain, parallelism, [.. inputs.Select(input => input.Connect(parallelism))]);
        _steps.Add(step);
        return step;
    }

    /// <summary>Starts all tasks.</summary>
    public void Start()
    {
        foreach (Step step in _steps)
        {
            step.Tasks =
                [.. Enumerable.Range(0, step.Parallelism).Select(subtask => CreateTask(step, subtask))];
        }
        Tasks = [.. _steps.SelectMany(step => step.Tasks)];
        foreach (RuntimeTask task in Tasks)
        {
            task.StartTaskThread();
        }
    }

    /// <summary>Waits until all tasks run.</summary>
    public void WaitUntilRunning()
    {
        Assert.True(
            SpinWait.SpinUntil(
                () => HasFailed || Tasks.All(task => task.ExecutionState == ExecutionState.Running),
                TaskExtensions.Limit),
            "The job does not start.");
        AssertNotFailed();
    }

    /// <summary>Starts a checkpoint in the tasks that read no other ones.</summary>
    /// <param name="checkpointId">The id of the checkpoint.</param>
    /// <param name="checkpointOptions">What kind of checkpoint this is, or null for a normal one.</param>
    public void TriggerCheckpoint(long checkpointId, CheckpointOptions? checkpointOptions = null)
    {
        checkpointOptions ??= CheckpointOptions.ForCheckpointWithDefaultLocation();
        foreach (Step step in _steps.Where(step => step.Inputs.Count == 0))
        {
            // with the time from the clock, since the tasks measure how long the checkpoint takes to start
            long timestamp = SystemClock.Instance.AbsoluteTimeMillis();
            if (step.Coordinator is null)
            {
                TriggerTasks();
            }
            else
            {
                step.Coordinator.Checkpoint(checkpointId, TriggerTasks);
            }

            void TriggerTasks()
            {
                foreach (RuntimeTask task in step.Tasks)
                {
                    task.TriggerCheckpointBarrier(checkpointId, timestamp, checkpointOptions);
                }
            }
        }
    }

    /// <summary>Waits until all tasks have saved their state for a checkpoint.</summary>
    /// <param name="checkpointId">The id of the checkpoint.</param>
    public CompletedCheckpoint WaitForCheckpoint(long checkpointId)
    {
        IReadOnlyList<TestCheckpointResponder.Acknowledgement> acknowledgements = [];
        Assert.True(
            SpinWait.SpinUntil(
                () =>
                {
                    acknowledgements =
                    [
                        .. CheckpointResponder.Acknowledged.Where(
                            acknowledgement => acknowledgement.CheckpointId == checkpointId),
                    ];
                    return acknowledgements.Count == Tasks.Count || HasFailed;
                },
                TaskExtensions.Limit),
            $"Checkpoint {checkpointId} does not complete.");
        AssertNotFailed();
        return new CompletedCheckpoint(
            checkpointId,
            acknowledgements.ToDictionary(
                acknowledgement => acknowledgement.Task.ExecutionVertexId,
                acknowledgement => acknowledgement.State ?? new TaskStateSnapshot()));
    }

    /// <summary>Tells all tasks that a checkpoint is complete.</summary>
    public void NotifyCheckpointComplete(long checkpointId)
    {
        EndCheckpoint(checkpointId);
        foreach (RuntimeTask task in Tasks)
        {
            task.NotifyCheckpointComplete(checkpointId);
        }
    }

    /// <summary>Tells all tasks that a checkpoint will not complete.</summary>
    /// <param name="checkpointId">The id of the checkpoint.</param>
    /// <param name="latestCompletedCheckpointId">The last checkpoint that is complete, or 0.</param>
    public void NotifyCheckpointAborted(long checkpointId, long latestCompletedCheckpointId)
    {
        EndCheckpoint(checkpointId);
        foreach (RuntimeTask task in Tasks)
        {
            task.NotifyCheckpointAborted(checkpointId, latestCompletedCheckpointId);
        }
    }

    private void EndCheckpoint(long checkpointId)
    {
        foreach (Step step in _steps)
        {
            step.Coordinator?.EndCheckpoint(checkpointId);
        }
    }

    /// <summary>Cancels all tasks. What the test sends afterwards fails.</summary>
    public void Cancel()
    {
        _isCancelled = true;
        foreach (ResultPartition partition in _sourcePartitions)
        {
            partition.Fail(null);
        }

        foreach (RuntimeTask task in Tasks)
        {
            task.CancelExecution();
        }
    }

    /// <summary>Waits until all tasks have ended. After a cancellation, some of them may have finished
    /// before, and nobody has started to read their results. The JobManager releases them then.</summary>
    public void WaitForEnd()
    {
        foreach (RuntimeTask task in Tasks)
        {
            task.WaitForEnd();
        }

        if (_isCancelled)
        {
            _exchange.Environment.ReleasePartitionsLocally(
                _exchange.Environment.GetPartitionsOccupyingLocalResources());
        }
    }

    /// <summary>Waits until all tasks have ended without a failure, and checks that they have released
    /// everything.</summary>
    public void WaitForSuccess()
    {
        WaitForEnd();
        AssertNotFailed();
        Assert.All(Tasks, task => Assert.Equal(ExecutionState.Finished, task.ExecutionState));
        AssertAllBuffersGivenBack();
    }

    /// <summary>Checks that no buffer got lost. The test must not send anything any more.</summary>
    public void AssertAllBuffersGivenBack()
    {
        // only the thread that writes to a partition may do this
        _sourcePartitions.ForEach(partition => partition.Dispose());
        // the results of finished tasks are released in the background
        SpinWait.SpinUntil(() => _exchange.AreAllBuffersGivenBack, TimeSpan.FromSeconds(5));
        _exchange.AssertAllBuffersGivenBack();
    }

    public void Dispose()
    {
        Cancel();
        WaitForEnd();
        _exchange.Dispose();
    }

    private bool HasFailed => _actions.FirstFailure is not null;

    private void AssertNotFailed()
    {
        if (_actions.FirstFailure is { } failure)
        {
            throw new AggregateException("The job has failed.", failure);
        }
    }

    private RuntimeTask CreateTask(Step step, int subtask)
    {
        var vertexId = new ExecutionVertexID(step.VertexId, subtask);
        return new TestTaskBuilder(_exchange.Environment)
        {
            JobId = _jobId,
            JobConfiguration = JobConfiguration,
            TaskManagerConfiguration = TaskManagerConfiguration,
            ExecutionConfig = ExecutionConfig,
            ExecutionAttemptId = new ExecutionAttemptID(_executionGraphId, vertexId, 0),
            TaskName = step.Name,
            NumberOfSubtasks = step.Parallelism,
            MaxNumberOfSubtasks = MaxParallelism,
            Invokable = step.Invokable,
            TaskConfiguration = step.Chain.CreateTaskConfiguration(
                [.. Enumerable.Range(1, step.Inputs.Count)]),
            ResultPartitions =
            [
                .. step.Outputs.Select(output => DeploymentTestUtils.CreatePartitionDescriptor(
                    _exchange.Location, output.NumberOfConsumers, output.PartitionIds[subtask])),
            ],
            InputGates =
            [
                .. step.Inputs.Select(input => DeploymentTestUtils.CreateGateDescriptor(
                    _exchange.Location, new IndexRange(subtask, subtask), input.PartitionIds)),
            ],
            TaskEventDispatcher = _exchange.TaskEventDispatcher,
            TaskRestore = RestoredCheckpoint is null
                ? null
                : new JobManagerTaskRestore(RestoredCheckpoint.Id, RestoredCheckpoint.States[vertexId]),
            CheckpointResponder = CheckpointResponder,
            TaskManagerActions = _actions,
            OperatorEventGateway = new OperatorEventGateway(step, subtask),
        }.Build();
    }

    /// <summary>The part of the JobManager that belongs to the main operator of a step.</summary>
    public interface ICoordinator
    {
        /// <summary>Handles an event of an operator, in the thread of its task.</summary>
        void HandleEvent(int subtask, IOperatorEvent @event);

        /// <summary>Saves the state of the coordinator, and starts the checkpoint of the tasks.</summary>
        void Checkpoint(long checkpointId, Action triggerTasks);

        /// <summary>Is called when a checkpoint is complete or aborted.</summary>
        void EndCheckpoint(long checkpointId);
    }

    private sealed class OperatorEventGateway(Step step, int subtask) : ITaskOperatorEventGateway
    {
        public void SendOperatorEventToCoordinator(OperatorID @operator, IOperatorEvent @event) =>
            step.Coordinator!.HandleEvent(subtask, @event);

        public Task<ICoordinationResponse> SendRequestToCoordinator(
            OperatorID @operator, ICoordinationRequest request) => throw new NotSupportedException();
    }

    /// <summary>The state of all tasks at a checkpoint.</summary>
    public sealed record CompletedCheckpoint(
        long Id, IReadOnlyDictionary<ExecutionVertexID, TaskStateSnapshot> States);

    /// <summary>The partitions through which the tasks of a step send records to those of another
    /// one.</summary>
    internal sealed record Connection(IReadOnlyList<ResultPartitionID> PartitionIds, int NumberOfConsumers);

    /// <summary>A step whose records others read.</summary>
    public abstract class Producer(int parallelism)
    {
        private readonly List<Connection> _outputs = [];

        public int Parallelism { get; } = parallelism;

        internal IReadOnlyList<Connection> Outputs => _outputs;

        internal virtual Connection Connect(int numberOfConsumers)
        {
            var output = new Connection(
                [.. Enumerable.Range(0, Parallelism).Select(_ => new ResultPartitionID())],
                numberOfConsumers);
            _outputs.Add(output);
            return output;
        }
    }

    /// <summary>A step of the job.</summary>
    public sealed class Step : Producer
    {
        internal Step(
            string name, Type invokable, TestChain chain, int parallelism, IReadOnlyList<Connection> inputs)
            : base(parallelism)
        {
            Name = name;
            Invokable = invokable;
            Chain = chain;
            Inputs = inputs;
            // a job that starts again has the same ids
            VertexId = new JobVertexID(0, name.Aggregate(0L, (hash, character) => (hash * 31) + character));
        }

        public string Name { get; }

        public JobVertexID VertexId { get; }

        internal Type Invokable { get; }

        internal TestChain Chain { get; }

        internal IReadOnlyList<Connection> Inputs { get; }

        /// <summary>The tasks, as soon as the job has been started.</summary>
        public IReadOnlyList<RuntimeTask> Tasks { get; internal set; } = [];

        /// <summary>The coordinator of the main operator, or null if it doesn't need one.</summary>
        public ICoordinator? Coordinator { get; set; }
    }

    /// <summary>A step whose records come from the test.</summary>
    public sealed class Source<T> : Producer
    {
        private readonly LocalJob _job;
        private readonly StreamPartitioner _partitioner;
        private readonly SerializationDelegate<StreamElement> _serializationDelegate;
        private readonly List<ResultPartition> _partitions = [];
        private readonly List<RecordWriter<SerializationDelegate<StreamElement>>> _writers = [];

        internal Source(
            LocalJob job, TypeSerializer<T> serializer, StreamPartitioner partitioner, int parallelism)
            : base(parallelism)
        {
            _job = job;
            _partitioner = partitioner;
            _serializationDelegate = new(new StreamElementSerializer<T>(serializer));
        }

        internal override Connection Connect(int numberOfConsumers)
        {
            for (int i = 0; i < Parallelism; i++)
            {
                ResultPartition partition = _job._exchange.CreatePartition(numberOfConsumers);
                _partitions.Add(partition);
                _job._sourcePartitions.Add(partition);
                _writers.Add(
                    new RecordWriterBuilder<SerializationDelegate<StreamElement>>()
                        .SetChannelSelector(_partitioner.Copy())
                        .Build(partition));
            }

            return new Connection(
                [.. _partitions.Select(partition => partition.PartitionId)], numberOfConsumers);
        }

        /// <summary>Sends a record.</summary>
        /// <param name="value">The value of the record.</param>
        /// <param name="timestamp">The time of the record, or null for a record without one.</param>
        /// <param name="subtask">The partition to which the record goes first.</param>
        public void Emit(T value, long? timestamp = null, int subtask = 0)
        {
            _serializationDelegate.Instance = timestamp is { } time
                ? new StreamRecord<T>(value, time)
                : new StreamRecord<T>(value);
            _writers[subtask].Emit(_serializationDelegate);
        }

        /// <summary>Sends a watermark through all partitions.</summary>
        public void EmitWatermark(long timestamp)
        {
            _serializationDelegate.Instance = new Watermark(timestamp);
            foreach (RecordWriter<SerializationDelegate<StreamElement>> writer in _writers)
            {
                writer.BroadcastEmit(_serializationDelegate);
            }
        }

        /// <summary>Sends an event through all partitions.</summary>
        public void EmitEvent(AbstractEvent @event)
        {
            foreach (RecordWriter<SerializationDelegate<StreamElement>> writer in _writers)
            {
                writer.BroadcastEvent(@event);
            }
        }

        /// <summary>Starts a checkpoint.</summary>
        public void EmitBarrier(long checkpointId) =>
            EmitEvent(new CheckpointBarrier(
                checkpointId, checkpointId, CheckpointOptions.ForCheckpointWithDefaultLocation()));

        /// <summary>Makes sure that the tasks get everything that has been sent so far.</summary>
        public void Flush()
        {
            foreach (RecordWriter<SerializationDelegate<StreamElement>> writer in _writers)
            {
                writer.FlushAll();
            }
        }

        /// <summary>Ends the data: time goes on to its end, and the tasks flush their results. Only
        /// checkpoints can follow.</summary>
        public void EndData()
        {
            EmitWatermark(Watermark.MaxWatermark.Timestamp);
            foreach (ResultPartition partition in _partitions)
            {
                partition.NotifyEndOfData(StopMode.Drain);
            }
        }

        /// <summary>Ends the partitions.</summary>
        public void Finish()
        {
            foreach (ResultPartition partition in _partitions)
            {
                partition.Finish();
            }
        }
    }

    /// <summary>Cancels all tasks as soon as one has failed, as the JobManager does.</summary>
    private sealed class JobActions(LocalJob job) : RecordingTaskManagerActions
    {
        private Exception? _firstFailure;

        public Exception? FirstFailure => Volatile.Read(ref _firstFailure);

        public override void UpdateTaskExecutionState(TaskExecutionState taskExecutionState)
        {
            base.UpdateTaskExecutionState(taskExecutionState);
            if (taskExecutionState is { ExecutionState: ExecutionState.Failed, Error: { } failure }
                && Interlocked.CompareExchange(ref _firstFailure, failure, null) is null)
            {
                job.Cancel();
            }
        }
    }
}
