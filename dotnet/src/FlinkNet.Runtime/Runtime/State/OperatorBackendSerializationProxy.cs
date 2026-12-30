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

using FlinkNet.Core.Io;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.State.Metainfo;

namespace FlinkNet.Runtime.State;

/// <summary>Serialization proxy for all meta data in operator state backends.</summary>
public class OperatorBackendSerializationProxy : VersionedIOReadableWritable
{
    public const int CurrentVersion = 6;

    /// <summary>Creates a proxy to read the meta data.</summary>
    public OperatorBackendSerializationProxy()
    {
    }

    /// <summary>Creates a proxy to write the meta data.</summary>
    /// <param name="operatorStateMetaInfoSnapshots">The meta information of all lists.</param>
    /// <param name="broadcastStateMetaInfoSnapshots">The meta information of all broadcast states.</param>
    /// <param name="compression">Whether the states are compressed.</param>
    public OperatorBackendSerializationProxy(
        IReadOnlyList<StateMetaInfoSnapshot> operatorStateMetaInfoSnapshots,
        IReadOnlyList<StateMetaInfoSnapshot> broadcastStateMetaInfoSnapshots,
        bool compression)
    {
        ArgumentNullException.ThrowIfNull(operatorStateMetaInfoSnapshots);
        ArgumentNullException.ThrowIfNull(broadcastStateMetaInfoSnapshots);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(operatorStateMetaInfoSnapshots.Count, short.MaxValue);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(broadcastStateMetaInfoSnapshots.Count, short.MaxValue);
        OperatorStateMetaInfoSnapshots = operatorStateMetaInfoSnapshots;
        BroadcastStateMetaInfoSnapshots = broadcastStateMetaInfoSnapshots;
        IsUsingStateCompression = compression;
    }

    /// <summary>The meta information of all lists.</summary>
    public IReadOnlyList<StateMetaInfoSnapshot> OperatorStateMetaInfoSnapshots { get; private set; } = [];

    /// <summary>The meta information of all broadcast states.</summary>
    public IReadOnlyList<StateMetaInfoSnapshot> BroadcastStateMetaInfoSnapshots { get; private set; } = [];

    /// <summary>This specifies if we use a compressed format write the operator states</summary>
    internal bool IsUsingStateCompression { get; private set; }

    /// <inheritdoc/>
    public override int Version => CurrentVersion;

    /// <inheritdoc/>
    public override int[] GetCompatibleVersions() => [CurrentVersion, 5, 4, 3, 2, 1];

    /// <inheritdoc/>
    public override void Write(IDataOutputView output)
    {
        base.Write(output);
        // write the compression format used to write each operator state
        output.WriteBoolean(IsUsingStateCompression);
        WriteStateMetaInfoSnapshots(OperatorStateMetaInfoSnapshots, output);
        WriteStateMetaInfoSnapshots(BroadcastStateMetaInfoSnapshots, output);
    }

    private static void WriteStateMetaInfoSnapshots(
        IReadOnlyList<StateMetaInfoSnapshot> snapshots, IDataOutputView output)
    {
        output.WriteShort(snapshots.Count);
        foreach (StateMetaInfoSnapshot state in snapshots)
        {
            StateMetaInfoSnapshotReadersWriters.WriteStateMetaInfoSnapshot(state, output);
        }
    }

    /// <inheritdoc/>
    public override void Read(IDataInputView input)
    {
        base.Read(input);
        int proxyReadVersion = GetReadVersion();
        int metaInfoSnapshotVersion = proxyReadVersion switch
        {
            1 or 2 or 3 => proxyReadVersion,
            4 => 5,
            5 => 6,
            6 => StateMetaInfoSnapshotReadersWriters.CurrentStateMetaInfoSnapshotVersion,
            // this should not happen; guard for the future
            _ => throw new IOException(
                "Cannot determine corresponding meta info snapshot version for operator backend serialization"
                    + $" readVersion={proxyReadVersion}"),
        };

        IsUsingStateCompression = metaInfoSnapshotVersion >= 7 && input.ReadBoolean();
        OperatorStateMetaInfoSnapshots = ReadStateMetaInfoSnapshots(input, metaInfoSnapshotVersion);
        // broadcast states did not exist prior to version 3
        BroadcastStateMetaInfoSnapshots =
            proxyReadVersion >= 3 ? ReadStateMetaInfoSnapshots(input, metaInfoSnapshotVersion) : [];
    }

    private static StateMetaInfoSnapshot[] ReadStateMetaInfoSnapshots(IDataInputView input, int readVersion)
    {
        var snapshots = new StateMetaInfoSnapshot[input.ReadShort()];
        for (int i = 0; i < snapshots.Length; i++)
        {
            snapshots[i] = StateMetaInfoSnapshotReadersWriters.ReadStateMetaInfoSnapshot(input, readVersion);
        }
        return snapshots;
    }
}
