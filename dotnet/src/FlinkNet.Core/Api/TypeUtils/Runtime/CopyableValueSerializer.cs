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
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Memory;
using FlinkNet.Types;

namespace FlinkNet.Api.TypeUtils.Runtime;

/// <summary>Serializer for <see cref="ICopyableValue{T}"/> types. Uses the value's own methods to
/// serialize and to copy.</summary>
/// <typeparam name="T">The type serialized.</typeparam>
[Internal]
public sealed class CopyableValueSerializer<T> : TypeSerializer<T>
    where T : class, ICopyableValue<T>, new()
{
    // created on first use, answers for all values of the type
    private T? _instance;

    private T Instance => _instance ??= CreateInstance();

    public override bool IsImmutableType => false;

    /// <inheritdoc/>
    /// <remarks>PORT NOTE: Java returns this serializer itself, so several threads can share its
    /// instance. This breaks values that copy serialized data by reading it into their own
    /// fields.</remarks>
    public override TypeSerializer<T> Duplicate() => new CopyableValueSerializer<T>();

    public override T CreateInstance() => new();

    public override T Copy(T from) => Copy(from, CreateInstance());

    public override T Copy(T from, T reuse)
    {
        from.CopyTo(reuse);
        return reuse;
    }

    public override int Length => Instance.BinaryLength;

    public override void Serialize(T value, IDataOutputView target) => value.Write(target);

    public override T Deserialize(IDataInputView source) => Deserialize(CreateInstance(), source);

    public override T Deserialize(T reuse, IDataInputView source)
    {
        reuse.Read(source);
        return reuse;
    }

    public override void Copy(IDataInputView source, IDataOutputView target) =>
        Instance.Copy(source, target);

    // --------------------------------------------------------------------------------------------

    public override int GetHashCode() => typeof(T).GetHashCode();

    public override bool Equals(object? obj) => obj is CopyableValueSerializer<T>;

    // --------------------------------------------------------------------------------------------
    // Serializer configuration snapshotting & compatibility
    // --------------------------------------------------------------------------------------------

    public override TypeSerializerSnapshot<T> SnapshotConfiguration() =>
        new CopyableValueSerializerSnapshot();

    /// <summary><see cref="CopyableValueSerializer{T}"/> snapshot class.</summary>
    public sealed class CopyableValueSerializerSnapshot
        : GenericTypeSerializerSnapshot<T, CopyableValueSerializer<T>>
    {
    }
}
