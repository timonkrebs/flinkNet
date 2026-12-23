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

namespace FlinkNet.Tests.TestUtils.Migration;

/// <summary>
/// The SchemaCompatibilityTestingSerializer is a mock serializer that can be used for schema
/// compatibility and serializer upgrade related tests. It cannot serialize anything.
///
/// <para>PORT NOTE: Java's serializer is for <c>Integer</c>, and also stands in for the serializers of
/// other types. In .NET, it has to be for the right type.</para>
/// </summary>
/// <typeparam name="T">The type that the serializer is for.</typeparam>
/// <param name="compatibility">The compatibility with the last serializer that the snapshot of this
/// serializer reports. By default, it is compatible as is.</param>
internal sealed class SchemaCompatibilityTestingSerializer<T>(
    TypeSerializerSchemaCompatibility<T>? compatibility = null) : TypeSerializer<T>
{
    public override bool IsImmutableType => throw new NotSupportedException();

    public override int Length => throw new NotSupportedException();

    public override TypeSerializer<T> Duplicate() => throw new NotSupportedException();

    public override T CreateInstance() => throw new NotSupportedException();

    public override T Copy(T from) => throw new NotSupportedException();

    public override T Copy(T from, T reuse) => throw new NotSupportedException();

    public override void Serialize(T record, IDataOutputView target) => throw new NotSupportedException();

    public override T Deserialize(IDataInputView source) => throw new NotSupportedException();

    public override T Deserialize(T reuse, IDataInputView source) => throw new NotSupportedException();

    public override void Copy(IDataInputView source, IDataOutputView target) =>
        throw new NotSupportedException();

    public override bool Equals(object? obj) => obj is SchemaCompatibilityTestingSerializer<T>;

    public override int GetHashCode() => typeof(T).GetHashCode();

    public override TypeSerializerSnapshot<T> SnapshotConfiguration() =>
        new SchemaCompatibilityTestingSnapshot(
            compatibility ?? TypeSerializerSchemaCompatibility<T>.CompatibleAsIs());

    /// <summary>A configurable <see cref="TypeSerializerSnapshot{T}"/> for this serializer.</summary>
    private sealed class SchemaCompatibilityTestingSnapshot(
        TypeSerializerSchemaCompatibility<T> compatibility) : TypeSerializerSnapshot<T>
    {
        public override int CurrentVersion => throw new NotSupportedException();

        public override void WriteSnapshot(IDataOutputView output) => throw new NotSupportedException();

        public override void ReadSnapshot(int readVersion, IDataInputView input) =>
            throw new NotSupportedException();

        public override TypeSerializer<T> RestoreSerializer() =>
            new SchemaCompatibilityTestingSerializer<T>(compatibility);

        public override TypeSerializerSchemaCompatibility<T> ResolveSchemaCompatibility(
            TypeSerializerSnapshot<T> oldSerializerSnapshot) =>
            oldSerializerSnapshot is SchemaCompatibilityTestingSnapshot
                ? compatibility
                : TypeSerializerSchemaCompatibility<T>.Incompatible();
    }
}
