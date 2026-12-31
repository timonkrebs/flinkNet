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

using FlinkNet.Api.Common.State;

namespace FlinkNet.Runtime.State;

/// <summary>
/// This interface provides a context in which operators can initialize by registering to managed state (i.e.
/// state that is managed by state backends).
///
/// <para>Operator state is available to all operators, while keyed state is only available for operators
/// after keyBy.</para>
///
/// <para>For the purpose of initialization, the context signals if the state is empty (new operator) or was
/// restored from a previous execution of this operator.</para>
/// </summary>
public interface IManagedInitializationContext
{
    /// <summary>True, if state was restored from the snapshot of a previous execution.</summary>
    bool IsRestored => RestoredCheckpointId is not null;

    /// <summary>The id of the restored checkpoint, if state was restored from the snapshot of a previous
    /// execution, otherwise null.</summary>
    long? RestoredCheckpointId { get; }

    /// <summary>Allows for registering operator state with the backend.</summary>
    IOperatorStateStore OperatorStateStore { get; }

    /// <summary>
    /// Allows for registering keyed state with the backend.
    ///
    /// <para>PORT NOTE: Java returns null if the operator is not keyed.</para>
    /// </summary>
    /// <exception cref="InvalidOperationException">If the operator is not keyed.</exception>
    IKeyedStateStore KeyedStateStore { get; }
}
