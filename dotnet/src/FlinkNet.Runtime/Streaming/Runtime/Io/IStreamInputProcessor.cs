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
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Io;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.Tasks;

namespace FlinkNet.Streaming.Runtime.Io;

/// <summary>Interface for processing records by <see cref="StreamTask"/>.</summary>
[Internal]
public interface IStreamInputProcessor : IAvailabilityProvider, IDisposable
{
    /// <summary>In case of two and more input processors this method must call
    /// <see cref="IInputSelectable.NextSelection"/> to choose which input to consume from next.</summary>
    /// <returns>input status to estimate whether more records can be processed immediately or not. If there
    /// are no more records available at the moment and the caller should check finished state and/or
    /// <see cref="IAvailabilityProvider.GetAvailableFuture"/>.</returns>
    DataInputStatus ProcessInput();

    /// <summary>Prepares to spill the in-flight input buffers as checkpoint snapshot.</summary>
    /// <exception cref="CheckpointException">If the buffers cannot be read.</exception>
    Task PrepareSnapshot(IChannelStateWriter channelStateWriter, long checkpointId);
}
