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
using FlinkNet.Core.Memory;

namespace FlinkNet.Runtime.State.Metainfo;

/// <summary>
/// Writes and reads a <see cref="StateMetaInfoSnapshot"/>.
///
/// <para>The serialization format is as follows:</para>
/// <list type="number">
/// <item><description>State name (UTF)</description></item>
/// <item><description><see cref="BackendStateType"/> (int)</description></item>
/// <item><description>Meta info options map, consisting of the map size (int) followed by the key value pairs
/// (String, String)</description></item>
/// <item><description>Serializer configuration map, consisting of the map size (int) followed by the key
/// value pairs (String, TypeSerializerSnapshot)</description></item>
/// </list>
///
/// <para>PORT NOTE: Java has an interface for the reader, which has had several versions, and one for the
/// writer.</para>
/// </summary>
public static class StateMetaInfoSnapshotReadersWriters
{
    /// <summary>Current version for the serialization format. In this class, it is the same as version 6,
    /// since Flink 1.7.x.</summary>
    public const int CurrentStateMetaInfoSnapshotVersion = 7;

    /// <summary>Writes a <see cref="StateMetaInfoSnapshot"/> in the current version of the format.</summary>
    public static void WriteStateMetaInfoSnapshot(StateMetaInfoSnapshot snapshot, IDataOutputView output)
    {
        output.WriteUTF(snapshot.Name);
        output.WriteInt((int)snapshot.BackendStateType);
        output.WriteInt(snapshot.Options.Count);
        foreach ((string key, string value) in snapshot.Options)
        {
            output.WriteUTF(key);
            output.WriteUTF(value);
        }

        output.WriteInt(snapshot.SerializerSnapshots.Count);
        foreach ((string key, TypeSerializerSnapshot serializerSnapshot) in snapshot.SerializerSnapshots)
        {
            output.WriteUTF(key);
            TypeSerializerSnapshotSerializationUtil.WriteSerializerSnapshot(output, serializerSnapshot);
        }
    }

    /// <summary>Reads a <see cref="StateMetaInfoSnapshot"/>.</summary>
    /// <param name="input">the input.</param>
    /// <param name="readVersion">the format version to read.</param>
    public static StateMetaInfoSnapshot ReadStateMetaInfoSnapshot(IDataInputView input, int readVersion)
    {
        if (readVersion > CurrentStateMetaInfoSnapshotVersion)
        {
            throw new ArgumentException($"Unsupported read version for state meta info [{readVersion}]");
        }
        if (readVersion < 6)
        {
            // versions before 5 still had different state meta info formats between keyed / operator state
            throw new NotSupportedException(
                $"No longer supported version [{readVersion}]. Please upgrade first to Flink 1.16. ");
        }

        string stateName = input.ReadUTF();
        int stateType = input.ReadInt();
        if (!Enum.IsDefined((BackendStateType)stateType))
        {
            throw new NotSupportedException($"The state '{stateName}' has the unknown type {stateType}.");
        }

        var options = new Dictionary<string, string>();
        for (int remaining = input.ReadInt(); remaining > 0; remaining--)
        {
            string key = input.ReadUTF();
            options[key] = input.ReadUTF();
        }

        var serializerSnapshots = new Dictionary<string, TypeSerializerSnapshot>();
        for (int remaining = input.ReadInt(); remaining > 0; remaining--)
        {
            string key = input.ReadUTF();
            serializerSnapshots[key] = TypeSerializerSnapshotSerializationUtil.ReadSerializerSnapshot(input);
        }
        return new StateMetaInfoSnapshot(
            stateName, (BackendStateType)stateType, options, serializerSnapshots);
    }
}
