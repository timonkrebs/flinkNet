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
using FlinkNet.Configuration;

namespace FlinkNet.Api.Common.Functions;

/// <summary>
/// An abstract stub implementation for rich user-defined functions. Rich functions have additional methods
/// for initialization (<see cref="Open"/>) and teardown (<see cref="Close"/>), as well as access to their
/// runtime execution context via <see cref="RuntimeContext"/>.
/// </summary>
[Public]
public abstract class AbstractRichFunction : IRichFunction
{
    [NonSerialized]
    private IRuntimeContext? _runtimeContext;

    // ------------------------------------------------------------------------
    //  Runtime context access
    // ------------------------------------------------------------------------

    /// <inheritdoc/>
    /// <exception cref="InvalidOperationException">Thrown if the context has not been set.</exception>
    public virtual IRuntimeContext RuntimeContext
    {
        get => _runtimeContext
            ?? throw new InvalidOperationException("The runtime context has not been initialized.");
        set => _runtimeContext = value;
    }

    /// <inheritdoc/>
    [Internal]
    public virtual bool UseInterruptibleTimers(IReadableConfig config) => false;

    // ------------------------------------------------------------------------
    //  Default life cycle methods
    // ------------------------------------------------------------------------

    /// <inheritdoc/>
    public virtual void Open(IOpenContext openContext)
    {
    }

    /// <inheritdoc/>
    public virtual void Close()
    {
    }
}
