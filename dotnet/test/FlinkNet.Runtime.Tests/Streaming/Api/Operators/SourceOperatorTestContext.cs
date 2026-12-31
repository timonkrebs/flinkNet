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
using FlinkNet.Api.Common.EventTime;
using FlinkNet.Api.Connector.Source;
using FlinkNet.Configuration;
using FlinkNet.Core.Fs;
using FlinkNet.Core.Io;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Hashmap;
using FlinkNet.Streaming.Api.Graph;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Tests.Api.Connector.Source.Mocks;
using FlinkNet.Tests.Runtime.Operators.Coordination;
using FlinkNet.Tests.Streaming.Runtime.Tasks;
using FlinkNet.Tests.TestUtils;

namespace FlinkNet.Tests.Streaming.Api.Operators;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>
/// Helper class for testing <see cref="SourceOperator{TOut,TSplit}"/>. The operator is created when it is
/// used for the first time.
///
/// <para>Also stands in for Java's <c>TestingSourceOperator</c>.</para>
/// </summary>
public sealed class SourceOperatorTestContext : IDisposable
{
    public const int SubtaskIndex = 1;

    public const int Parallelism = 5;

    private readonly Lazy<SourceOperator<int, MockSourceSplit>> _operator;

    public SourceOperatorTestContext() => _operator = new(CreateOperator);

    /// <summary>The split that is restored by default. Each caller gets its own, because splits can be
    /// changed.</summary>
    public static MockSourceSplit MockSplit => new(1234, 10);

    public ISourceReader<int, MockSourceSplit> Reader { get; init; } = new MockSourceReader();

    /// <summary>Creates the reader. By default, this is <see cref="Reader"/>.</summary>
    public Func<ISourceReaderContext, ISourceReader<int, MockSourceSplit>>? CreateReader { get; init; }

    /// <summary>The reader, if it is a mock.</summary>
    public MockSourceReader SourceReader => (MockSourceReader)Reader;

    public IWatermarkStrategy<int> WatermarkStrategy { get; init; } =
        FlinkNet.Api.Common.EventTime.WatermarkStrategy.NoWatermarks<int>();

    public bool EmitProgressiveWatermarks { get; init; } = true;

    public Func<bool> CanEmitBatchOfRecords { get; init; } = () => false;

    public bool SupportsSplitReassignmentOnRecovery { get; init; }

    public bool PauseSourcesUntilFirstCheckpoint { get; init; }

    /// <summary>The configuration of the TaskManager.</summary>
    public Configuration Configuration { get; init; } = new();

    public int WatermarkBufferSize
    {
        init => Configuration.Set(PipelineOptions.WatermarkAlignmentBufferSize, value);
    }

    public IStateBackend StateBackend { get; init; } = new HashMapStateBackend();

    public OperatorID OperatorID { get; } = new();

    public string OperatorName => "Test Source";

    public TestEnvironment Environment { get; init; } = CreateEnvironment();

    public TestProcessingTimeService TimeService { get; } = new();

    public MockOperatorEventGateway Gateway { get; } = new();

    /// <summary>The output of the operator, which only gets what the operator doesn't send to the output of
    /// <see cref="SourceOperator{TOut}.EmitNext"/>.</summary>
    public RecordingOutput<int> Output { get; } = new();

    public SourceOperator<int, MockSourceSplit> Operator => _operator.Value;

    public static TestEnvironment CreateEnvironment(
        ExecutionConfig? executionConfig = null,
        Configuration? taskManagerConfiguration = null,
        TaskMetricGroup? metricGroup = null,
        CancellationToken cancellationToken = default)
    {
        executionConfig ??= new ExecutionConfig();
        executionConfig.SetAutoWatermarkInterval(100);
        return new TestEnvironment
        {
            ExecutionConfig = executionConfig,
            TaskInfo = new TaskInfoImpl("Test Task", Parallelism, SubtaskIndex, Parallelism, 0),
            TaskManagerInfo = new TestTaskManagerRuntimeInfo(taskManagerConfiguration ?? new Configuration()),
            MetricGroup = metricGroup ?? UnregisteredMetricGroups.CreateUnregisteredTaskMetricGroup(),
            CancellationToken = cancellationToken,
        };
    }

    private SourceOperator<int, MockSourceSplit> CreateOperator()
    {
        var streamConfig = new StreamConfig(new Configuration())
        {
            OperatorID = OperatorID,
            OperatorName = OperatorName,
        };
        var @operator = new SourceOperator<int, MockSourceSplit>(
            new StreamOperatorParameters<int>(
                new SourceOperatorStreamTask<int>(Environment),
                streamConfig,
                Output,
                () => TimeService,
                null!,
                null!),
            CreateReader ?? (_ => Reader),
            Gateway,
            new MockSourceSplitSerializer(),
            WatermarkStrategy,
            TimeService,
            Configuration,
            "localhost",
            EmitProgressiveWatermarks,
            CanEmitBatchOfRecords,
            SupportsSplitReassignmentOnRecovery,
            PauseSourcesUntilFirstCheckpoint);
        @operator.InitializeState(new StreamTaskStateInitializerImpl(Environment, StateBackend));
        return @operator;
    }

    /// <summary>Restores splits, and opens the operator.</summary>
    /// <param name="initialSplits">The splits, or none.</param>
    /// <returns>the operator</returns>
    public SourceOperator<int, MockSourceSplit> Open(params MockSourceSplit[] initialSplits)
    {
        Operator.InitializeState(CreateStateContext(initialSplits));
        Operator.Open();
        return Operator;
    }

    /// <summary>Creates a state with splits.</summary>
    public IStateInitializationContext CreateStateContext(params MockSourceSplit[] initialSplits)
    {
        IOperatorStateBackend operatorStateStore = new HashMapStateBackend().CreateOperatorStateBackend(
            new OperatorStateBackendParameters(
                new ExecutionConfig(), "test-operator", [], new CloseableRegistry()));
        var stateContext = new StateInitializationContextImpl(null, operatorStateStore, null, [], []);
        var serializer = new MockSourceSplitSerializer();
        stateContext.OperatorStateStore.GetListState(SourceOperator<int, MockSourceSplit>.SplitsStateDesc)
            .Update(
            [
                .. initialSplits.Select(
                    split => SimpleVersionedSerialization.WriteVersionAndSerialize(serializer, split)),
            ]);
        return stateContext;
    }

    /// <summary>Closes the operator, if there is one.</summary>
    public void Dispose()
    {
        if (_operator.IsValueCreated)
        {
            Operator.Close();
        }
    }
}
