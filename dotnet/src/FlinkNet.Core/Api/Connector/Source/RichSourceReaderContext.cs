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
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.Watermarks;
using FlinkNet.Metrics.Groups;

namespace FlinkNet.Api.Connector.Source;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>An abstract stub implementation for <see cref="ISourceReaderContext"/>. Rich formats have access
/// to their runtime execution context via <see cref="RuntimeContext"/>.</summary>
[Experimental]
public abstract class RichSourceReaderContext : ISourceReaderContext
{
    [NonSerialized]
    private IRuntimeContext? _runtimeContext;

    /// <summary>The runtime context of the source.</summary>
    /// <exception cref="InvalidOperationException">Thrown if the context has not been set.</exception>
    public virtual IRuntimeContext RuntimeContext
    {
        get => _runtimeContext
            ?? throw new InvalidOperationException("The runtime context has not been initialized.");
        set => _runtimeContext = value;
    }

    /// <inheritdoc/>
    public abstract ISourceReaderMetricGroup GetMetricGroup();

    /// <inheritdoc/>
    public abstract Configuration GetConfiguration();

    /// <inheritdoc/>
    public abstract string LocalHostName { get; }

    /// <inheritdoc/>
    public abstract int IndexOfSubtask { get; }

    /// <inheritdoc/>
    public abstract void SendSplitRequest();

    /// <inheritdoc/>
    public abstract void SendSourceEventToCoordinator(ISourceEvent sourceEvent);

    /// <inheritdoc/>
    public virtual int CurrentParallelism => throw new NotSupportedException();

    /// <inheritdoc/>
    public virtual void EmitWatermark(IWatermark watermark) => throw new NotSupportedException();
}
