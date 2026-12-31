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

using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Runtime.State;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>This interface represents a context from which a stream operator can initialize everything
/// connected to state such as e.g. backends, raw state, and timer service manager.</summary>
public interface IStreamOperatorStateContext
{
    /// <summary>True if the states provided by this context are restored from a
    /// checkpoint/savepoint.</summary>
    bool IsRestored => RestoredCheckpointId is not null;

    /// <summary>The checkpoint, if the states provided by this context are restored from a
    /// checkpoint/savepoint, otherwise null.</summary>
    long? RestoredCheckpointId { get; }

    /// <summary>The operator state backend for the stream operator.</summary>
    IOperatorStateBackend OperatorStateBackend { get; }

    /// <summary>The key serializer for keyed state backends. It is null for non-keyed operators.</summary>
    TypeSerializer? KeySerializer { get; }

    /// <summary>The keyed state backend for the stream operator. It is null for non-keyed
    /// operators.</summary>
    ICheckpointableKeyedStateBackend? KeyedStateBackend { get; }

    /// <summary>The internal timer service manager for the stream operator. It is null for non-keyed
    /// operators.</summary>
    IInternalTimeServiceManager? InternalTimerServiceManager { get; }

    /// <summary>Input streams for previously stored operator state partitions that are assigned to this
    /// stream operator.</summary>
    ICloseableIterable<StatePartitionStreamProvider> RawOperatorStateInputs { get; }

    /// <summary>Input streams for previously stored keyed state partitions that are assigned to this
    /// operator.</summary>
    ICloseableIterable<KeyGroupStatePartitionStreamProvider> RawKeyedStateInputs { get; }
}
