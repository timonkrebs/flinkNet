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
using FlinkNet.Api.Common;
using FlinkNet.Configuration;
using FlinkNet.Core.Execution;

namespace FlinkNet.Runtime.State;

/// <summary>
/// An abstract base implementation of the <see cref="IStateBackend"/> interface.
///
/// <para>PORT NOTE: compressed checkpoints and the metrics about the latency and size of state are
/// missing.</para>
/// </summary>
[PublicEvolving]
public abstract class AbstractStateBackend : IStateBackend
{
    /// <inheritdoc/>
    public virtual string Name => GetType().Name;

    /// <inheritdoc cref="IStateBackend.CreateKeyedStateBackend"/>
    public abstract AbstractKeyedStateBackend<TKey> CreateKeyedStateBackend<TKey>(
        KeyedStateBackendParameters<TKey> parameters);

    ICheckpointableKeyedStateBackend<TKey> IStateBackend.CreateKeyedStateBackend<TKey>(
        KeyedStateBackendParameters<TKey> parameters) => CreateKeyedStateBackend(parameters);

    /// <inheritdoc/>
    public abstract IOperatorStateBackend CreateOperatorStateBackend(
        OperatorStateBackendParameters parameters);

    /// <inheritdoc/>
    public virtual bool UseManagedMemory => false;

    /// <inheritdoc/>
    public virtual bool SupportsNoClaimRestoreMode => false;

    /// <inheritdoc/>
    public virtual bool SupportsSavepointFormat(SavepointFormatType formatType) =>
        formatType == SavepointFormatType.Canonical;

    /// <summary>Checks that checkpoints should not be compressed, which is not supported yet.</summary>
    protected static void CheckCompressionNotEnabled(ExecutionConfig executionConfig)
    {
        if (executionConfig.IsUseSnapshotCompression)
        {
            throw new NotSupportedException(
                "Compressed checkpoints are not supported yet. Please disable the option"
                    + $" '{ExecutionOptions.SnapshotCompression.Key}'.");
        }
    }
}
