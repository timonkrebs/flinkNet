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

namespace FlinkNet.Api.Connector.Sink2;

/// <summary>
/// An <see cref="ISinkWriter{TInput}"/> whose state needs to be checkpointed.
/// </summary>
/// <typeparam name="TInput">The type of the sink writer's input.</typeparam>
/// <typeparam name="TWriterState">The type of the writer's state.</typeparam>
[Public]
public interface IStatefulSinkWriter<in TInput, TWriterState> : ISinkWriter<TInput>
{
    /// <summary>Returns the writer's state.</summary>
    /// <exception cref="IOException">Thrown if fail to snapshot writer's state.</exception>
    IList<TWriterState> SnapshotState(long checkpointId);
}
