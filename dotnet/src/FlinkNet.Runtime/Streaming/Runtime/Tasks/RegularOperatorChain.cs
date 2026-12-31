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
using FlinkNet.Streaming.Runtime.Io;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Util;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Streaming.Runtime.Tasks;

/// <summary>A regular non finished on restore <see cref="OperatorChain{TOut, TOperator}"/>.</summary>
/// <typeparam name="TOut">The type of elements that the main operator sends to the chain.</typeparam>
/// <typeparam name="TOperator">The type of the main operator.</typeparam>
[Internal]
public class RegularOperatorChain<TOut, TOperator> : OperatorChain<TOut, TOperator>
    where TOperator : class, IStreamOperator<TOut>
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(RegularOperatorChain<,>));

    /// <inheritdoc cref="OperatorChain{TOut, TOperator}(StreamTask,
    /// IRecordWriterDelegate{SerializationDelegate{StreamElement}})"/>
    public RegularOperatorChain(
        StreamTask containingTask,
        IRecordWriterDelegate<SerializationDelegate<StreamElement>> recordWriterDelegate)
        : base(containingTask, recordWriterDelegate)
    {
    }

    [VisibleForTesting]
    internal RegularOperatorChain(
        IReadOnlyList<StreamOperatorWrapper> allOperatorWrappers,
        IReadOnlyList<RecordWriterOutput> streamOutputs,
        IWatermarkGaugeExposingOutput<StreamRecord<TOut>> mainOperatorOutput,
        StreamOperatorWrapper mainOperatorWrapper)
        : base(allOperatorWrappers, streamOutputs, mainOperatorOutput, mainOperatorWrapper, null)
    {
    }

    public override bool IsTaskDeployedAsFinished => false;

    public override void DispatchOperatorEvent(OperatorID @operator, IOperatorEvent @event) =>
        DispatchEventToHandlers(@operator, @event);

    public override void PrepareSnapshotPreBarrier(long checkpointId)
    {
        // go forward through the operator chain and tell each operator
        // to prepare the checkpoint
        foreach (StreamOperatorWrapper operatorWrapper in GetAllOperators())
        {
            if (!operatorWrapper.IsClosed)
            {
                operatorWrapper.StreamOperator.PrepareSnapshotPreBarrier(checkpointId);
            }
        }
    }

    public override void EndInput(int inputId) => MainOperatorWrapper?.EndOperatorInput(inputId);

    public override void InitializeStateAndOpenOperators(
        IStreamTaskStateInitializer streamTaskStateInitializer)
    {
        foreach (StreamOperatorWrapper operatorWrapper in GetAllOperators(reverse: true))
        {
            IStreamOperator @operator = operatorWrapper.StreamOperator;
            @operator.InitializeState(streamTaskStateInitializer);
            @operator.Open();
        }
    }

    public override void FinishOperators(StopMode stopMode) => MainOperatorWrapper?.Finish(stopMode);

    public override void CloseAllOperators()
    {
        base.CloseAllOperators();
        RunForAllOperators(operatorWrapper => operatorWrapper.Close());
    }

    public override void NotifyCheckpointComplete(long checkpointId) =>
        RunForAllOperators(operatorWrapper => operatorWrapper.NotifyCheckpointComplete(checkpointId));

    public override void NotifyCheckpointAborted(long checkpointId) =>
        RunForAllOperators(
            operatorWrapper => operatorWrapper.StreamOperator.NotifyCheckpointAborted(checkpointId));

    public override void NotifyCheckpointSubsumed(long checkpointId) =>
        RunForAllOperators(operatorWrapper => operatorWrapper.NotifyCheckpointSubsumed(checkpointId));

    /// <summary>Does something for all operators from tail to head, also if one of them fails. The exceptions
    /// are thrown after that.</summary>
    private void RunForAllOperators(Action<StreamOperatorWrapper> action) =>
        IOUtils.RunAll(
            GetAllOperators(reverse: true)
                .Select(operatorWrapper => (Action)(() => action(operatorWrapper))));

    public override void SnapshotState(
        IDictionary<OperatorID, OperatorSnapshotFutures> operatorSnapshotsInProgress,
        CheckpointMetaData checkpointMetaData,
        CheckpointOptions checkpointOptions,
        Func<bool> isRunning,
        ICheckpointStreamFactory storage)
    {
        foreach (StreamOperatorWrapper operatorWrapper in GetAllOperators(reverse: true))
        {
            if (!operatorWrapper.IsClosed)
            {
                IStreamOperator @operator = operatorWrapper.StreamOperator;
                operatorSnapshotsInProgress[@operator.OperatorID] = CheckpointStreamOperator(
                    @operator, checkpointMetaData, checkpointOptions, storage, isRunning);
            }
        }

        SendAcknowledgeCheckpointEvent(checkpointMetaData.CheckpointId);
    }

    private static OperatorSnapshotFutures CheckpointStreamOperator(
        IStreamOperator @operator,
        CheckpointMetaData checkpointMetaData,
        CheckpointOptions checkpointOptions,
        ICheckpointStreamFactory storageLocation,
        Func<bool> isRunning)
    {
        try
        {
            return @operator.SnapshotState(
                checkpointMetaData.CheckpointId,
                checkpointMetaData.Timestamp,
                checkpointOptions,
                storageLocation);
        }
        catch (Exception e)
        {
            if (isRunning())
            {
                Log.LogInformation(e, "{Message}", e.Message);
            }

            throw;
        }
    }
}
