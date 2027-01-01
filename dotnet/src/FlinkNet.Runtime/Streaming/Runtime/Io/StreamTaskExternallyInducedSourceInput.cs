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
using FlinkNet.Streaming.Api.Operators;

namespace FlinkNet.Streaming.Runtime.Io;

/// <summary>A subclass of <see cref="StreamTaskSourceInput{T}"/> for
/// <see cref="IExternallyInducedSourceReader{T,TSplit}"/>.</summary>
/// <typeparam name="T">The type of the records.</typeparam>
/// <param name="sourceOperator">Reads the records.</param>
/// <param name="checkpointTriggeringHook">Is called when the reader wants to have a checkpoint, with its
/// ID.</param>
/// <param name="inputIndex">The index of the input in the task.</param>
[Internal]
public class StreamTaskExternallyInducedSourceInput<T>(
    SourceOperator<T> sourceOperator, Action<long> checkpointTriggeringHook, int inputIndex)
    : StreamTaskSourceInput<T>(sourceOperator, inputIndex)
{
    private Task _blockFuture = Task.CompletedTask;

    /// <summary>Reads no records until a future is completed.</summary>
    public void BlockUntil(Task blockFuture) => _blockFuture = blockFuture;

    public override DataInputStatus EmitNext(IDataOutput<T> output)
    {
        if (!_blockFuture.IsCompleted)
        {
            return DataInputStatus.NothingAvailable;
        }

        DataInputStatus status = base.EmitNext(output);
        if (status == DataInputStatus.NothingAvailable
            && SourceOperator.ShouldTriggerCheckpoint() is { } checkpointId)
        {
            checkpointTriggeringHook(checkpointId);
        }
        return status;
    }

    public override Task GetAvailableFuture() =>
        _blockFuture.IsCompleted ? base.GetAvailableFuture() : _blockFuture;
}
