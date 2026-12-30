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

namespace FlinkNet.Api.TypeUtils.Runtime;

/// <summary>
/// Snapshot class for the <see cref="ConvertingSerializer{T, TSerialized}"/>.
///
/// <para>Only the name of this class says that the values are converted. The version and everything else
/// are those of the other serializer's snapshot, so the format has the same structure as in
/// Java.</para>
/// </summary>
/// <typeparam name="T">The type to serialize.</typeparam>
/// <typeparam name="TSerialized">The type that it is serialized as.</typeparam>
internal abstract class ConvertingSerializerSnapshot<T, TSerialized>(
    TypeSerializerSnapshot<TSerialized> snapshot) : TypeSerializerSnapshot<T>
{
    private TypeSerializerSnapshot<TSerialized> Snapshot => snapshot;

    internal override TypeSerializerSnapshot WithoutConversion => snapshot;

    public override int CurrentVersion => snapshot.CurrentVersion;

    public override void WriteSnapshot(IDataOutputView output) => snapshot.WriteSnapshot(output);

    public override void ReadSnapshot(int readVersion, IDataInputView input) =>
        snapshot.ReadSnapshot(readVersion, input);

    public override TypeSerializer<T> RestoreSerializer() =>
        new ConvertingSerializer<T, TSerialized>(snapshot.RestoreSerializer());

    public override TypeSerializerSchemaCompatibility<T> ResolveSchemaCompatibility(
        TypeSerializerSnapshot<T> oldSerializerSnapshot)
    {
        if (oldSerializerSnapshot is not ConvertingSerializerSnapshot<T, TSerialized> oldSnapshot)
        {
            return TypeSerializerSchemaCompatibility<T>.Incompatible();
        }

        TypeSerializerSchemaCompatibility<TSerialized> compatibility =
            snapshot.ResolveSchemaCompatibility(oldSnapshot.Snapshot);
        if (compatibility.IsCompatibleWithReconfiguredSerializer())
        {
            return TypeSerializerSchemaCompatibility<T>.CompatibleWithReconfiguredSerializer(
                new ConvertingSerializer<T, TSerialized>(compatibility.GetReconfiguredSerializer()));
        }
        return compatibility.IsCompatibleAsIs() ? TypeSerializerSchemaCompatibility<T>.CompatibleAsIs()
            : compatibility.IsCompatibleAfterMigration()
                ? TypeSerializerSchemaCompatibility<T>.CompatibleAfterMigration()
                : TypeSerializerSchemaCompatibility<T>.Incompatible();
    }
}

/// <inheritdoc/>
/// <typeparam name="T">The type to serialize.</typeparam>
/// <typeparam name="TSerialized">The type that it is serialized as.</typeparam>
/// <typeparam name="TSnapshot">The class of the other serializer's snapshot.</typeparam>
internal sealed class ConvertingSerializerSnapshot<T, TSerialized, TSnapshot>(TSnapshot snapshot)
    : ConvertingSerializerSnapshot<T, TSerialized>(snapshot)
    where TSnapshot : TypeSerializerSnapshot<TSerialized>, new()
{
    /// <summary>Constructor for read instantiation.</summary>
    public ConvertingSerializerSnapshot()
        : this(new TSnapshot())
    {
    }
}
