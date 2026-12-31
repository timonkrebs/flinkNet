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
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Streaming.Api.Graph;
using FlinkNet.Streaming.Runtime.Partitioner;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Tests.Runtime.Io.Network.Partition;
using FlinkNet.Tests.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>
/// Describes a task for a test: its operators, its inputs, to which the test sends records, and its outputs,
/// whose records the test gets. Port of Java's <c>StreamTaskMailboxTestHarnessBuilder</c>.
/// </summary>
/// <param name="chain">The operators of the task.</param>
public sealed class StreamTaskTestHarnessBuilder(TestChain chain)
{
    private readonly List<StreamTestSingleInputGate> _inputGates = [];
    private readonly List<StreamEdge> _inputEdges = [];
    private readonly Dictionary<int, IResultPartitionWriter> _writers = [];

    public Configuration JobConfiguration { get; init; } = new();

    public Configuration TaskManagerConfiguration { get; init; } = new();

    public ExecutionConfig ExecutionConfig { get; init; } = new();

    public ITaskInfo TaskInfo { get; init; } = new TaskInfoImpl("Test Task", 1, 0, 1, 0);

    public TestTaskStateManager TaskStateManager { get; init; } = new();

    public TaskMetricGroup MetricGroup { get; init; } =
        UnregisteredMetricGroups.CreateUnregisteredTaskMetricGroup();

    public RecordingTaskManagerActions TaskManagerActions { get; init; } = new();

    /// <summary>Inputs that the test controls without the harness. The operators don't read them.</summary>
    public IReadOnlyList<IndexedInputGate> OtherInputGates { get; init; } = [];

    /// <summary>Whether the outputs also contain the events that the task has sent.</summary>
    public bool CollectNetworkEvents { get; init; }

    /// <summary>What happens when the task declines a checkpoint, in addition to recording this.</summary>
    public Action<long, CheckpointException>? OnDeclineCheckpoint { get; init; }

    /// <summary>Changes the configuration of the task.</summary>
    public Action<StreamConfig>? Configure { get; init; }

    /// <summary>Adds an input.</summary>
    /// <param name="serializer">Serializes the records of the input.</param>
    /// <param name="numChannels">The number of tasks that send records to the input.</param>
    /// <param name="typeNumber">The input of the main operator to which the records go: 1 or 2. By default,
    /// every input of the task belongs to another input of the operator.</param>
    public StreamTaskTestHarnessBuilder AddInput<T>(
        TypeSerializer<T> serializer, int numChannels = 1, int? typeNumber = null) =>
        AddInput(new StreamTestSingleInputGate<T>(numChannels, serializer, _inputGates.Count), typeNumber);

    /// <summary>Adds an input.</summary>
    /// <param name="inputGate">Reads the records.</param>
    /// <param name="typeNumber">The input of the main operator to which the records go: 1 or 2. By default,
    /// every input of the task belongs to another input of the operator.</param>
    public StreamTaskTestHarnessBuilder AddInput(StreamTestSingleInputGate inputGate, int? typeNumber = null)
    {
        _inputGates.Add(inputGate);
        _inputEdges.Add(
            new StreamEdge(
                new StreamNode(-_inputGates.Count, "source"),
                new StreamNode(0, "main"),
                typeNumber ?? _inputGates.Count,
                new BroadcastPartitioner(),
                null));
        return this;
    }

    /// <summary>Replaces an output, whose records the test doesn't get from the harness then.</summary>
    /// <param name="index">The index of the output.</param>
    /// <param name="writer">Gets the records.</param>
    public StreamTaskTestHarnessBuilder SetOutput(int index, IResultPartitionWriter writer)
    {
        _writers.Add(index, writer);
        return this;
    }

    /// <summary>Creates a task that runs in the current thread, and restores it.</summary>
    /// <param name="createTask">Creates the task.</param>
    public StreamTaskMailboxTestHarness<TTask> Build<TTask>(Func<IEnvironment, TTask> createTask)
        where TTask : StreamTask
    {
        StreamTaskMailboxTestHarness<TTask> harness = BuildUnrestored(createTask);
        harness.Task.Restore();
        return harness;
    }

    /// <summary>Creates a task that runs in the current thread.</summary>
    /// <param name="createTask">Creates the task.</param>
    public StreamTaskMailboxTestHarness<TTask> BuildUnrestored<TTask>(Func<IEnvironment, TTask> createTask)
        where TTask : StreamTask
    {
        List<object>[] outputs = CreateOutputs();
        TestEnvironment environment = CreateEnvironment(outputs);
        return new(createTask(environment), environment, _inputGates, outputs);
    }

    /// <summary>Runs a task in a thread of its own.</summary>
    /// <param name="createTask">Creates the task.</param>
    public RunningTask<TTask> Run<TTask>(Func<IEnvironment, TTask> createTask)
        where TTask : StreamTask
    {
        List<object>[] outputs = CreateOutputs();
        return new(createTask, CreateEnvironment(outputs), _inputGates, outputs);
    }

    private List<object>[] CreateOutputs() => [.. chain.OutputSerializers.Select(_ => new List<object>())];

    private TestEnvironment CreateEnvironment(List<object>[] outputs)
    {
        var configuration = new Configuration();
        chain.WriteTo(configuration);
        var streamConfig = new StreamConfig(configuration) { NumberOfNetworkInputs = _inputGates.Count };
        streamConfig.SetInPhysicalEdges(_inputEdges);
        Configure?.Invoke(streamConfig);

        return new TestEnvironment
        {
            JobConfiguration = JobConfiguration,
            TaskConfiguration = configuration,
            ExecutionConfig = ExecutionConfig,
            TaskManagerInfo = new TestTaskManagerRuntimeInfo(TaskManagerConfiguration),
            TaskInfo = TaskInfo,
            TaskStateManager = TaskStateManager,
            MetricGroup = MetricGroup,
            OnDeclineCheckpoint = OnDeclineCheckpoint,
            TaskManagerActions = TaskManagerActions,
            AllInputGates = [.. _inputGates.Select(gate => gate.InputGate), .. OtherInputGates],
            AllWriters =
            [
                .. outputs.Select(
                    (output, index) => _writers.GetValueOrDefault(index)
                        ?? new RecordOrEventCollectingResultPartitionWriter(
                            output, chain.OutputSerializers[index]!, CollectNetworkEvents)),
            ],
        };
    }
}
