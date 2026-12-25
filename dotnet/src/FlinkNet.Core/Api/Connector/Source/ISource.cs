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
using FlinkNet.Api.Common.Watermarks;
using FlinkNet.Core.Io;

namespace FlinkNet.Api.Connector.Source;

/// <summary>
/// The interface for a source. It acts like a factory class that helps construct the
/// <see cref="ISplitEnumerator{TSplit, TCheckpoint}"/> and <see cref="ISourceReader{T, TSplit}"/> and
/// corresponding serializers.
/// </summary>
/// <typeparam name="T">The type of records produced by the source.</typeparam>
/// <typeparam name="TSplit">The type of splits handled by the source.</typeparam>
/// <typeparam name="TEnumChk">The type of the enumerator checkpoints.</typeparam>
[Public]
public interface ISource<T, TSplit, TEnumChk> : ISourceReaderFactory<T, TSplit>
    where TSplit : ISourceSplit
{
    /// <summary>The boundedness of this source.</summary>
    Boundedness Boundedness { get; }

    /// <summary>
    /// Creates a new split enumerator for this source, starting a new input.
    /// </summary>
    /// <param name="enumContext">The context for the split enumerator.</param>
    /// <returns>A new split enumerator.</returns>
    /// <exception cref="Exception">The implementor is free to forward all exceptions directly. Exceptions
    /// thrown from this method cause JobManager failure/recovery.</exception>
    ISplitEnumerator<TSplit, TEnumChk> CreateEnumerator(ISplitEnumeratorContext<TSplit> enumContext);

    /// <summary>
    /// Restores an enumerator from a checkpoint.
    /// </summary>
    /// <param name="enumContext">The context for the restored split enumerator.</param>
    /// <param name="checkpoint">The checkpoint to restore the split enumerator from.</param>
    /// <returns>A split enumerator restored from the given checkpoint.</returns>
    /// <exception cref="Exception">The implementor is free to forward all exceptions directly. Exceptions
    /// thrown from this method cause JobManager failure/recovery.</exception>
    ISplitEnumerator<TSplit, TEnumChk> RestoreEnumerator(
        ISplitEnumeratorContext<TSplit> enumContext, TEnumChk checkpoint);

    // ------------------------------------------------------------------------
    //  serializers for the metadata
    // ------------------------------------------------------------------------

    /// <summary>
    /// Creates a serializer for the source splits. Splits are serialized when sending them from enumerator to
    /// reader, and when checkpointing the reader's current state.
    /// </summary>
    /// <returns>The serializer for the split type.</returns>
    ISimpleVersionedSerializer<TSplit> GetSplitSerializer();

    /// <summary>
    /// Creates the serializer for the checkpoint of the split enumerator. The serializer is used for the
    /// result of the method <see cref="ISplitEnumerator{TSplit, TCheckpoint}.SnapshotState"/>.
    /// </summary>
    /// <returns>The serializer for the checkpoint of the split enumerator.</returns>
    ISimpleVersionedSerializer<TEnumChk> GetEnumeratorCheckpointSerializer();

    /// <summary>
    /// Explicitly declare watermarks upfront. Each specific watermark must be declared in this method before
    /// it can be used.
    /// </summary>
    /// <returns>All watermark declarations used by this application.</returns>
    IReadOnlySet<IWatermarkDeclaration> DeclareWatermarks() => new HashSet<IWatermarkDeclaration>();
}
