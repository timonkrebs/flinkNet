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
using FlinkNet.Core.Memory;
using FlinkNet.Util;

namespace FlinkNet.Api.Common.TypeUtils;

/// <summary>
/// Base <see cref="TypeSerializerSnapshot{T}"/> for serializers for generic types.
///
/// <para>PORT NOTE: Java restores the serializer from the type class in the snapshot. Here the
/// type parameter is that class, so the name of the class is written to keep the format and only
/// checked when it is read.</para>
/// </summary>
/// <typeparam name="T">The type to be serialized.</typeparam>
/// <typeparam name="TSerializer">The type of the serializer.</typeparam>
[Internal]
public abstract class GenericTypeSerializerSnapshot<T, TSerializer> : TypeSerializerSnapshot<T>
    where TSerializer : TypeSerializer<T>, new()
{
    private const int SnapshotVersion = 2;

    public sealed override int CurrentVersion => SnapshotVersion;

    public sealed override void WriteSnapshot(IDataOutputView output) =>
        InstantiationUtil.WriteTypeName(output, typeof(T));

    public sealed override void ReadSnapshot(int readVersion, IDataInputView input) =>
        InstantiationUtil.CheckTypeName(input, typeof(T));

    public sealed override TypeSerializer<T> RestoreSerializer() => new TSerializer();

    public sealed override TypeSerializerSchemaCompatibility<T> ResolveSchemaCompatibility(
        TypeSerializerSnapshot<T> oldSerializerSnapshot) =>
        // the type parameters are the type class and the class of the serializer
        oldSerializerSnapshot is GenericTypeSerializerSnapshot<T, TSerializer>
            ? TypeSerializerSchemaCompatibility<T>.CompatibleAsIs()
            : TypeSerializerSchemaCompatibility<T>.Incompatible();
}
