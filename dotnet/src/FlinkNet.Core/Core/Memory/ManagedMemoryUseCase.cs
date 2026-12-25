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

namespace FlinkNet.Core.Memory;

/// <summary>Use cases of managed memory.</summary>
[Internal]
public enum ManagedMemoryUseCase
{
    /// <summary>Currently, weights are defined as mebibyte values.</summary>
    Operator,

    StateBackend,

    Python,
}

/// <summary>Operations on <see cref="ManagedMemoryUseCase"/>, ported from the Java enum's
/// members.</summary>
[Internal]
public static class ManagedMemoryUseCases
{
    /// <summary>Scope at which memory is managed for a use case.</summary>
    public enum Scope
    {
        Slot,
        Operator,
    }

    /// <summary>Returns the scope at which memory is managed for the use case.</summary>
    public static Scope GetScope(this ManagedMemoryUseCase useCase) =>
        useCase switch
        {
            ManagedMemoryUseCase.Operator => Scope.Operator,
            ManagedMemoryUseCase.StateBackend or ManagedMemoryUseCase.Python => Scope.Slot,
            _ => throw new ArgumentOutOfRangeException(nameof(useCase), useCase, "Unknown use case."),
        };
}
