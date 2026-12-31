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

namespace FlinkNet.Runtime.State;

/// <summary>This interface provides a context in which operators that use managed (i.e. state that is managed
/// by state backends) or raw (i.e. the operator can write it's state streams) state can perform a
/// snapshot.</summary>
[PublicEvolving]
public interface IStateSnapshotContext : IFunctionSnapshotContext
{
    /// <summary>Returns an output stream for keyed state. The first call opens it.</summary>
    /// <exception cref="InvalidOperationException">If the operator is not keyed.</exception>
    KeyedStateCheckpointOutputStream GetRawKeyedOperatorStateOutput();

    /// <summary>Returns an output stream for operator state. The first call opens it.</summary>
    OperatorStateCheckpointOutputStream GetRawOperatorStateOutput();
}
