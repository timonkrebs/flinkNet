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
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Runtime.Io;

/// <summary>Utility for dealing with input gates. This will either just return the single
/// <see cref="InputGate"/> that was passed in or create a <see cref="UnionInputGate"/> if several
/// <see cref="InputGate">input gates</see> are given.</summary>
[Internal]
public static class InputGateUtil
{
    /// <exception cref="FlinkRuntimeException">If there are no input gates.</exception>
    public static InputGate CreateInputGate(IReadOnlyList<IndexedInputGate> inputGates) =>
        inputGates.Count switch
        {
            0 => throw new FlinkRuntimeException("No such input gate."),
            1 => inputGates[0],
            _ => new UnionInputGate([.. inputGates]),
        };
}
