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

using System.Diagnostics.CodeAnalysis;
using FlinkNet.Metrics.Groups;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

/// <summary>A one-input or two-input operator that had already finished in the checkpoint from which its task
/// starts. Nobody may use it.</summary>
/// <param name="operatorId">The id of the operator.</param>
public sealed class TestFinishedOnRestoreStreamOperator(OperatorID operatorId)
    : IOneInputStreamOperator<string, string>,
        ITwoInputStreamOperator<string, string, string>,
        IBoundedOneInput,
        IBoundedMultiInput
{
    public TestFinishedOnRestoreStreamOperator()
        : this(new OperatorID())
    {
    }

    // TODO: Should this be allowed to access for finished tasks?
    public IOperatorMetricGroup MetricGroup { get; } =
        UnregisteredMetricGroups.CreateUnregisteredOperatorMetricGroup();

    public OperatorID OperatorID => operatorId;

    public object? CurrentKey
    {
        get
        {
            Fail();
            return null;
        }
    }

    public void SetCurrentKey(object key) => Fail();

    public void Open() => Fail();

    public void Finish() => Fail();

    public void Close() => Fail();

    public void PrepareSnapshotPreBarrier(long checkpointId) => Fail();

    public OperatorSnapshotFutures SnapshotState(
        long checkpointId,
        long timestamp,
        CheckpointOptions checkpointOptions,
        ICheckpointStreamFactory storageLocation)
    {
        Fail();
        return null;
    }

    public void InitializeState(IStreamTaskStateInitializer streamTaskStateManager) => Fail();

    public void SetKeyContextElement1(StreamRecord record) => Fail();

    public void SetKeyContextElement2(StreamRecord record) => Fail();

    public void NotifyCheckpointComplete(long checkpointId) => Fail();

    public void NotifyCheckpointAborted(long checkpointId) => Fail();

    public void EndInput() => Fail();

    public void EndInput(int inputId) => Fail();

    public void ProcessElement(StreamRecord<string> element) => Fail();

    public void ProcessWatermark(Watermark mark) => Fail();

    public void ProcessWatermarkStatus(WatermarkStatus watermarkStatus) => Fail();

    public void ProcessLatencyMarker(LatencyMarker latencyMarker) => Fail();

    public void ProcessElement1(StreamRecord<string> element) => Fail();

    public void ProcessElement2(StreamRecord<string> element) => Fail();

    public void ProcessWatermark1(Watermark mark) => Fail();

    public void ProcessWatermark2(Watermark mark) => Fail();

    public void ProcessLatencyMarker1(LatencyMarker latencyMarker) => Fail();

    public void ProcessLatencyMarker2(LatencyMarker latencyMarker) => Fail();

    public void ProcessWatermarkStatus1(WatermarkStatus watermarkStatus) => Fail();

    public void ProcessWatermarkStatus2(WatermarkStatus watermarkStatus) => Fail();

    [DoesNotReturn]
    private static void Fail() => throw new InvalidOperationException("This should never be called");
}
