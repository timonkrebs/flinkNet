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
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Streaming.Api.Operators;

namespace FlinkNet.Streaming.Runtime.Io;

/// <summary>
/// Implementation of <see cref="IStreamTaskInput{T}"/> that reads data from the
/// <see cref="SourceOperator{TOut}"/> and returns the <see cref="DataInputStatus"/> to indicate whether the
/// source state is available, unavailable or finished.
///
/// <para>PORT NOTE: the methods that block the source during a checkpoint are missing. They are only needed
/// for tasks that also read from other tasks, which can't have sources yet.</para>
/// </summary>
/// <typeparam name="T">The type of the records.</typeparam>
/// <param name="sourceOperator">Reads the records.</param>
/// <param name="inputIndex">The index of the input in the task.</param>
[Internal]
public class StreamTaskSourceInput<T>(SourceOperator<T> sourceOperator, int inputIndex) : IStreamTaskInput<T>
{
    protected SourceOperator<T> SourceOperator { get; } = sourceOperator;

    public int InputIndex => inputIndex;

    public virtual DataInputStatus EmitNext(IDataOutput<T> output) => SourceOperator.EmitNext(output);

    public virtual Task GetAvailableFuture() => SourceOperator.GetAvailableFuture();

    public Task PrepareSnapshot(IChannelStateWriter channelStateWriter, long checkpointId) =>
        Task.CompletedTask;

    /// <summary>The source operator is closed via the operator chain.</summary>
    public void Dispose() => GC.SuppressFinalize(this);
}
