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
using FlinkNet.Core.Io;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.State.Metainfo;
using FlinkNet.Util;

namespace FlinkNet.Runtime.State;

/// <summary>Serialization proxy for all meta data in keyed state backends.</summary>
public sealed class KeyedBackendSerializationProxy : VersionedIOReadableWritable
{
    /// <summary>The version of the format that this class writes.</summary>
    public const int CurrentVersion = 6;

    private TypeSerializerSnapshot? _keySerializerSnapshot;

    private IReadOnlyList<StateMetaInfoSnapshot> _stateMetaInfoSnapshots = [];

    /// <summary>Creates a proxy that can be read.</summary>
    public KeyedBackendSerializationProxy()
    {
    }

    /// <summary>Creates a proxy that can be written.</summary>
    /// <param name="keySerializerSnapshot">The snapshot of the serializer of the key.</param>
    /// <param name="stateMetaInfoSnapshots">The meta information of all states.</param>
    /// <param name="compression">Whether the key groups are compressed.</param>
    public KeyedBackendSerializationProxy(
        TypeSerializerSnapshot keySerializerSnapshot,
        IReadOnlyList<StateMetaInfoSnapshot> stateMetaInfoSnapshots,
        bool compression)
    {
        ArgumentNullException.ThrowIfNull(keySerializerSnapshot);
        ArgumentNullException.ThrowIfNull(stateMetaInfoSnapshots);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(stateMetaInfoSnapshots.Count, short.MaxValue);
        _keySerializerSnapshot = keySerializerSnapshot;
        _stateMetaInfoSnapshots = stateMetaInfoSnapshots;
        IsUsingKeyGroupCompression = compression;
    }

    /// <summary>Reads the meta data of a checkpoint or savepoint, and checks its serializer of the
    /// key.</summary>
    /// <param name="input">the start of the checkpoint</param>
    /// <param name="keySerializerProvider">the new serializer of the key</param>
    /// <param name="isKeySerializerChecked">whether the serializer was already checked, since all files of a
    /// checkpoint have the same one</param>
    /// <exception cref="StateMigrationException">If the new serializer cannot read the old keys.</exception>
    internal static KeyedBackendSerializationProxy ReadAndCheckKeySerializer<TKey>(
        IDataInputView input,
        StateSerializerProvider<TKey> keySerializerProvider,
        ref bool isKeySerializerChecked)
    {
        var serializationProxy = new KeyedBackendSerializationProxy();
        serializationProxy.Read(input);
        StateUtil.CheckNotCompressed(serializationProxy.IsUsingKeyGroupCompression);

        if (!isKeySerializerChecked)
        {
            // fetch current serializer now because if it is incompatible, we can't access it anymore to
            // improve the error message
            TypeSerializer<TKey> currentSerializer = keySerializerProvider.CurrentSchemaSerializer();

            // check for key serializer compatibility; this also reconfigures the key serializer to be
            // compatible, if it is required and is possible
            TypeSerializerSchemaCompatibility<TKey> compatibility =
                serializationProxy.KeySerializerSnapshot is TypeSerializerSnapshot<TKey> previousSnapshot
                    ? keySerializerProvider.SetPreviousSerializerSnapshotForRestoredState(previousSnapshot)
                    : TypeSerializerSchemaCompatibility<TKey>.Incompatible();
            if (compatibility.IsCompatibleAfterMigration() || compatibility.IsIncompatible())
            {
                throw new StateMigrationException(
                    $"The new key serializer ({currentSerializer}) must be compatible with the previous "
                        + "key serializer "
                        + $"({serializationProxy.KeySerializerSnapshot.RestoreSerializerUntyped()}).");
            }
            isKeySerializerChecked = true;
        }
        return serializationProxy;
    }

    /// <summary>The meta information of all states.</summary>
    public IReadOnlyList<StateMetaInfoSnapshot> StateMetaInfoSnapshots => _stateMetaInfoSnapshots;

    /// <summary>The snapshot of the serializer of the key.</summary>
    public TypeSerializerSnapshot KeySerializerSnapshot =>
        _keySerializerSnapshot ?? throw new InvalidOperationException("Nothing was read yet.");

    /// <summary>This specifies if we use a compressed format write the key-groups</summary>
    public bool IsUsingKeyGroupCompression { get; private set; }

    /// <inheritdoc/>
    public override int Version => CurrentVersion;

    /// <inheritdoc/>
    public override string? GetAdditionalDetailsForIncompatibleVersion(int readVersion) =>
        readVersion < CurrentVersion
            ? "Since 1.17 Flink doesn't support recovery from pre Flink 1.8 savepoints. Please migrate in"
                + " two steps. First to Flink 1.16 and then upgrade to the desired Flink version."
            : null;

    /// <inheritdoc/>
    public override void Write(IDataOutputView output)
    {
        base.Write(output);

        // write the compression format used to write each key-group
        output.WriteBoolean(IsUsingKeyGroupCompression);
        TypeSerializerSnapshotSerializationUtil.WriteSerializerSnapshot(output, KeySerializerSnapshot);

        // write individual registered keyed state metainfos
        output.WriteShort(_stateMetaInfoSnapshots.Count);
        foreach (StateMetaInfoSnapshot metaInfoSnapshot in _stateMetaInfoSnapshots)
        {
            StateMetaInfoSnapshotReadersWriters.WriteStateMetaInfoSnapshot(metaInfoSnapshot, output);
        }
    }

    /// <inheritdoc/>
    public override void Read(IDataInputView input)
    {
        base.Read(input);
        IsUsingKeyGroupCompression = input.ReadBoolean();
        _keySerializerSnapshot = TypeSerializerSnapshotSerializationUtil.ReadSerializerSnapshot(input);

        var stateMetaInfoSnapshots = new StateMetaInfoSnapshot[input.ReadShort()];
        for (int i = 0; i < stateMetaInfoSnapshots.Length; i++)
        {
            stateMetaInfoSnapshots[i] = StateMetaInfoSnapshotReadersWriters.ReadStateMetaInfoSnapshot(
                input, StateMetaInfoSnapshotReadersWriters.CurrentStateMetaInfoSnapshotVersion);
        }
        _stateMetaInfoSnapshots = stateMetaInfoSnapshots;
    }
}
