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

using FlinkNet.Annotations;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Operators.Coordination;
using FlinkNet.Runtime.Plugable;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.StreamRecords;

namespace FlinkNet.Streaming.Runtime.Tasks;

/// <summary>The <see cref="OperatorChain{TOut, TOperator}"/> that is used for restoring tasks that had
/// already finished in the checkpoint.</summary>
/// <param name="containingTask">The task that contains the operators.</param>
/// <param name="recordWriterDelegate">The writers of the outputs, in the order of
/// <see cref="Api.Graph.StreamConfig.GetVertexNonChainedOutputs"/>.</param>
/// <typeparam name="TOut">The type of elements that the main operator sends to the chain.</typeparam>
/// <typeparam name="TOperator">The type of the main operator.</typeparam>
[Internal]
public class FinishedOperatorChain<TOut, TOperator>(
    StreamTask containingTask,
    IRecordWriterDelegate<SerializationDelegate<StreamElement>> recordWriterDelegate)
    : OperatorChain<TOut, TOperator>(containingTask, recordWriterDelegate)
    where TOperator : class, IStreamOperator<TOut>
{
    public override bool IsTaskDeployedAsFinished => true;

    public override IWatermarkGaugeExposingOutput<StreamRecord<TOut>> MainOperatorOutput =>
        new FinishedOnRestoreMainOperatorOutput<StreamRecord<TOut>>(StreamOutputs);

    public override void DispatchOperatorEvent(OperatorID @operator, IOperatorEvent @event) =>
        throw new NotSupportedException();

    public override void PrepareSnapshotPreBarrier(long checkpointId)
    {
    }

    public override void EndInput(int inputId)
    {
    }

    public override void InitializeStateAndOpenOperators(
        IStreamTaskStateInitializer streamTaskStateInitializer)
    {
    }

    public override void FinishOperators(StopMode stopMode)
    {
    }

    public override void NotifyCheckpointComplete(long checkpointId)
    {
    }

    public override void NotifyCheckpointAborted(long checkpointId)
    {
    }

    public override void NotifyCheckpointSubsumed(long checkpointId)
    {
    }

    public override void SnapshotState(
        IDictionary<OperatorID, OperatorSnapshotFutures> operatorSnapshotsInProgress,
        CheckpointMetaData checkpointMetaData,
        CheckpointOptions checkpointOptions,
        Func<bool> isRunning,
        ICheckpointStreamFactory storage)
    {
        foreach (StreamOperatorWrapper operatorWrapper in GetAllOperators(reverse: true))
        {
            if (operatorWrapper == MainOperatorWrapper || operatorWrapper == TailOperatorWrapper)
            {
                operatorSnapshotsInProgress[operatorWrapper.StreamOperator.OperatorID] = new();
            }
        }

        SendAcknowledgeCheckpointEvent(checkpointMetaData.CheckpointId);
    }
}
