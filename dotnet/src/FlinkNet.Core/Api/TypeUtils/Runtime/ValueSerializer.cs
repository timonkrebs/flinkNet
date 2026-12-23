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

/// <summary>
/// Serializer for <see cref="IValue"/> types. Uses the value's serialization methods, also for
/// deep object copies.
///
/// <para>PORT NOTE: Java copies objects with Kryo, which has no counterpart here, and only falls
/// back to writing and reading if Kryo fails. The port always writes and reads, so a copy does not
/// contain fields that the value does not write.</para>
/// </summary>
/// <typeparam name="T">The type serialized.</typeparam>
[Internal]
public sealed class ValueSerializer<T> : TypeSerializer<T>
    where T : class, IValue, new()
{
    // The objects below are created on first use. They make the serializer stateful.

    private DataOutputSerializer? _copyOutput;

    private DataInputDeserializer? _copyInput;

    private T? _copyInstance;

    // --------------------------------------------------------------------------------------------

    public override bool IsImmutableType => false;

    public override TypeSerializer<T> Duplicate() => new ValueSerializer<T>();

    public override T CreateInstance() => new();

    /// <inheritdoc/>
    /// <remarks>Null stays null, as with Kryo.</remarks>
    public override T Copy(T from) => from is null ? from! : Copy(from, CreateInstance());

    /// <inheritdoc cref="Copy(T)"/>
    public override T Copy(T from, T reuse)
    {
        if (from is null)
        {
            return from!;
        }

        _copyOutput ??= new DataOutputSerializer(64);
        _copyInput ??= new DataInputDeserializer();

        _copyOutput.Clear();
        from.Write(_copyOutput);
        _copyInput.SetBuffer(_copyOutput.GetSharedBuffer(), 0, _copyOutput.Length);
        reuse.Read(_copyInput);
        return reuse;
    }

    public override int Length => -1;

    public override void Serialize(T value, IDataOutputView target) => value.Write(target);

    public override T Deserialize(IDataInputView source) => Deserialize(CreateInstance(), source);

    public override T Deserialize(T reuse, IDataInputView source)
    {
        reuse.Read(source);
        return reuse;
    }

    public override void Copy(IDataInputView source, IDataOutputView target)
    {
        _copyInstance ??= CreateInstance();
        _copyInstance.Read(source);
        _copyInstance.Write(target);
    }

    // --------------------------------------------------------------------------------------------

    public override int GetHashCode() => typeof(T).GetHashCode();

    public override bool Equals(object? obj) => obj is ValueSerializer<T>;

    // --------------------------------------------------------------------------------------------
    // Serializer configuration snapshotting & compatibility
    // --------------------------------------------------------------------------------------------

    public override TypeSerializerSnapshot<T> SnapshotConfiguration() => new ValueSerializerSnapshot();

    /// <summary><see cref="ValueSerializer{T}"/> snapshot class.</summary>
    public sealed class ValueSerializerSnapshot : GenericTypeSerializerSnapshot<T, ValueSerializer<T>>
    {
    }
}
