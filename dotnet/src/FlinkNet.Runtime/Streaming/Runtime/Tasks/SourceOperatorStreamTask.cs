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
using FlinkNet.Api.Connector.Source;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Metrics;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.Io;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;

namespace FlinkNet.Streaming.Runtime.Tasks;

/// <summary>A subclass of <see cref="StreamTask"/> for executing the
/// <see cref="SourceOperator{TOut,TSplit}"/>.</summary>
/// <typeparam name="T">The type of the records.</typeparam>
/// <param name="environment">The task environment for this task.</param>
[Internal]
public class SourceOperatorStreamTask<T>(IEnvironment environment)
    : StreamTask<T, SourceOperator<T>>(environment)
{
    private AsyncDataOutputToOutput _output = null!;

    /// <summary>Contains information about all checkpoints where RPC from checkpoint coordinator arrives
    /// before the source reader triggers it. (Common case)</summary>
    private readonly Dictionary<long, UntriggeredCheckpoint> _untriggeredCheckpoints = [];

    /// <summary>Contains the checkpoints that are triggered by the source but the RPC from checkpoint
    /// coordinator has yet to arrive. This may happen if the barrier is inserted as an event into the data
    /// plane by the source coordinator and the (distributed) source reader reads that event before receiving
    /// Flink's checkpoint RPC. (Rare case)</summary>
    private readonly HashSet<long> _triggeredCheckpoints = [];

    /// <summary>
    /// Contains the checkpoints that the checkpoint coordinator has aborted before the source reader has
    /// triggered them, until a later one starts.
    ///
    /// <para>PORT NOTE: Java forgets that they were aborted. If the reader still triggers one of them, for
    /// example because it lags behind and the checkpoint has expired, Java waits for an RPC that never comes,
    /// and doesn't read the source any more.</para>
    /// </summary>
    private readonly HashSet<long> _abortedCheckpoints = [];

    /// <summary>Blocks input until the RPC call has been received that corresponds to the triggered
    /// checkpoint. It is null if the input isn't blocked, and must only be accessed and completed in the
    /// mailbox thread.</summary>
    private TaskCompletionSource? _waitForRpc;

    /// <summary>Only set for externally induced sources, i.e. those with an
    /// <see cref="IExternallyInducedSourceReader{T,TSplit}"/>.</summary>
    private StreamTaskExternallyInducedSourceInput<T>? _externallyInducedSourceInput;

    protected override void Init()
    {
        SourceOperator<T> sourceOperator = MainOperator!;
        StreamTaskSourceInput<T> input;
        if (OperatorChain!.IsTaskDeployedAsFinished)
        {
            // PORT NOTE: Java creates a reader nevertheless, but neither starts nor closes it.
            input = new StreamTaskFinishedOnRestoreSourceInput<T>(sourceOperator, 0);
        }
        else
        {
            // reader initialization, which cannot happen in the constructor due to the lazy metric group
            // initialization. We do this here now, rather than later (in Open()) so that we can access the
            // reader when setting up the input processors
            sourceOperator.InitReader();
            if (sourceOperator.IsExternallyInduced)
            {
                _externallyInducedSourceInput = new StreamTaskExternallyInducedSourceInput<T>(
                    sourceOperator, TriggerCheckpointForExternallyInducedSource, 0);
                input = _externallyInducedSourceInput;
            }
            else
            {
                input = new StreamTaskSourceInput<T>(sourceOperator, 0);
            }
        }

        // The SourceOperatorStreamTask doesn't have any inputs, so there is no need for a WatermarkGauge on
        // the input.
        _output = new AsyncDataOutputToOutput(
            OperatorChain.MainOperatorOutput, sourceOperator.SourceMetricGroup);
        InputProcessor = new StreamOneInputProcessor<T>(input, _output, OperatorChain);

        Environment.MetricGroup.IOMetricGroup.Gauge(
            MetricNames.CheckpointStartDelayTime, new FuncGauge<long>(() => AsyncCheckpointStartDelayNanos));
    }

    public override Task<bool> TriggerCheckpointAsync(
        CheckpointMetaData checkpointMetaData, CheckpointOptions checkpointOptions)
    {
        if (_externallyInducedSourceInput is null)
        {
            return TriggerCheckpointNowAsync(checkpointMetaData, checkpointOptions);
        }

        // Code that waits for the result must not go on in the thread of the task.
        var result = new TaskCompletionSource<Task<bool>>(TaskCreationOptions.RunContinuationsAsynchronously);
        // immediately move RPC to mailbox so we don't need to synchronize fields
        MainMailboxExecutor.Execute(
            () => FutureUtils.Complete(
                result, TriggerCheckpointOnExternallyInducedSource(checkpointMetaData, checkpointOptions)),
            "SourceOperatorStreamTask.TriggerCheckpointAsync({0}, {1})",
            checkpointMetaData,
            checkpointOptions);
        return result.Task.Unwrap();
    }

    private Task<bool> TriggerCheckpointOnExternallyInducedSource(
        CheckpointMetaData checkpointMetaData, CheckpointOptions checkpointOptions)
    {
        long checkpointId = checkpointMetaData.CheckpointId;
        if (!_triggeredCheckpoints.Remove(checkpointId))
        {
            // common case: RPC is received before source reader triggers checkpoint
            // store metadata and options for later
            _untriggeredCheckpoints[checkpointId] =
                new UntriggeredCheckpoint(checkpointMetaData, checkpointOptions);
            return Task.FromResult(IsRunning);
        }

        // trigger already received (rare case)
        Task<bool> triggered = TriggerCheckpointNowAsync(checkpointMetaData, checkpointOptions);
        CleanUpOldCheckpoints(checkpointId);
        return triggered;
    }

    private Task<bool> TriggerCheckpointNowAsync(
        CheckpointMetaData checkpointMetaData, CheckpointOptions checkpointOptions) =>
        checkpointOptions.CheckpointType is SavepointType { IsSynchronous: true } savepointType
            ? TriggerStopWithSavepointAsync(checkpointMetaData, checkpointOptions, savepointType)
            : base.TriggerCheckpointAsync(checkpointMetaData, checkpointOptions);

    private Task<bool> TriggerStopWithSavepointAsync(
        CheckpointMetaData checkpointMetaData,
        CheckpointOptions checkpointOptions,
        SavepointType savepointType)
    {
        // The thread of the task completes this future and the one for the end of the source, so it is also
        // the one that goes on with the savepoint.
        var stopping = new TaskCompletionSource<Task>();
        MainMailboxExecutor.Execute(
            () =>
            {
                SetSynchronousSavepoint(checkpointMetaData.CheckpointId);
                FutureUtils.Complete(
                    stopping,
                    MainOperator!.Stop(savepointType.ShouldDrain ? StopMode.Drain : StopMode.NoDrain));
            },
            "stop Flip-27 source for stop-with-savepoint");
        return TriggerCheckpointWhenStopped();

        async Task<bool> TriggerCheckpointWhenStopped()
        {
            Task stopped = await stopping.Task.ConfigureAwait(false);
            await stopped.ConfigureAwait(false);
            return await base.TriggerCheckpointAsync(checkpointMetaData, checkpointOptions)
                .ConfigureAwait(false);
        }
    }

    protected override void AdvanceToEndOfEventTime() => _output.EmitWatermark(Watermark.MaxWatermark);

    protected override void DeclineCheckpoint(long checkpointId)
    {
        CleanUpCheckpoint(checkpointId);
        base.DeclineCheckpoint(checkpointId);
    }

    public override Task NotifyCheckpointAbortAsync(long checkpointId, long latestCompletedCheckpointId)
    {
        MainMailboxExecutor.Execute(
            () =>
            {
                if (_externallyInducedSourceInput is not null
                    && !_triggeredCheckpoints.Contains(checkpointId))
                {
                    _abortedCheckpoints.Add(checkpointId);
                }
                CleanUpCheckpoint(checkpointId);
            },
            "Cleanup checkpoint {0}",
            checkpointId);
        return base.NotifyCheckpointAbortAsync(checkpointId, latestCompletedCheckpointId);
    }

    public override Task NotifyCheckpointSubsumedAsync(long checkpointId)
    {
        MainMailboxExecutor.Execute(
            () => CleanUpCheckpoint(checkpointId), "Cleanup checkpoint {0}", checkpointId);
        return base.NotifyCheckpointSubsumedAsync(checkpointId);
    }

    // --------------------------

    private void TriggerCheckpointForExternallyInducedSource(long checkpointId)
    {
        if (_untriggeredCheckpoints.Remove(checkpointId, out UntriggeredCheckpoint? checkpoint))
        {
            // common case: RPC before external sources induces it
            TriggerCheckpointNowAsync(checkpoint.MetaData, checkpoint.Options);
            CleanUpOldCheckpoints(checkpointId);
        }
        else if (!_abortedCheckpoints.Remove(checkpointId))
        {
            // rare case: external source induced first
            _triggeredCheckpoints.Add(checkpointId);
            if (_waitForRpc is null)
            {
                _waitForRpc = new TaskCompletionSource();
                _externallyInducedSourceInput!.BlockUntil(_waitForRpc.Task);
            }
        }
    }

    /// <summary>Cleanup any orphaned checkpoint before the given currently triggered checkpoint. These
    /// checkpoint may occur when the checkpoint is cancelled but the RPC is lost. Note, to be safe,
    /// checkpoint X is only removed when both RPC and trigger for a checkpoint Y>X is received.</summary>
    private void CleanUpOldCheckpoints(long checkpointId)
    {
        _triggeredCheckpoints.RemoveWhere(id => id < checkpointId);
        _abortedCheckpoints.RemoveWhere(id => id < checkpointId);
        foreach (long id in _untriggeredCheckpoints.Keys)
        {
            if (id < checkpointId)
            {
                _untriggeredCheckpoints.Remove(id);
            }
        }
        MaybeResumeProcessing();
    }

    /// <summary>Resumes processing if it was blocked before or else is a no-op.</summary>
    private void MaybeResumeProcessing()
    {
        if (_triggeredCheckpoints.Count == 0)
        {
            TaskCompletionSource? waitForRpc = _waitForRpc;
            _waitForRpc = null;
            FutureUtils.Complete(waitForRpc);
        }
    }

    /// <summary>Remove temporary data about a canceled checkpoint.</summary>
    private void CleanUpCheckpoint(long checkpointId)
    {
        _triggeredCheckpoints.Remove(checkpointId);
        _untriggeredCheckpoints.Remove(checkpointId);
        MaybeResumeProcessing();
    }

    // ---------------------------

    /// <summary>Implementation of <see cref="IDataOutput{T}"/> that wraps the output of the source
    /// operator.</summary>
    private sealed class AsyncDataOutputToOutput(
        IOutput<StreamRecord<T>> output, InternalSourceReaderMetricGroup metricGroup) : IDataOutput<T>
    {
        public void EmitRecord(StreamRecord<T> streamRecord)
        {
            metricGroup.RecordEmitted(streamRecord.Timestamp);
            output.Collect(streamRecord);
        }

        public void EmitLatencyMarker(LatencyMarker latencyMarker) => output.EmitLatencyMarker(latencyMarker);

        public void EmitRecordAttributes(RecordAttributes recordAttributes) =>
            output.EmitRecordAttributes(recordAttributes);

        public void EmitWatermark(WatermarkEvent watermark) => output.EmitWatermark(watermark);

        public void EmitWatermark(Watermark watermark)
        {
            metricGroup.WatermarkEmitted(watermark.Timestamp);
            output.EmitWatermark(watermark);
        }

        public void EmitWatermarkStatus(WatermarkStatus watermarkStatus) =>
            output.EmitWatermarkStatus(watermarkStatus);
    }

    private sealed record UntriggeredCheckpoint(CheckpointMetaData MetaData, CheckpointOptions Options);
}
