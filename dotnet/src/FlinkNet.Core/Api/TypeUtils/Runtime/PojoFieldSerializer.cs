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


using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Memory;

namespace FlinkNet.Api.TypeUtils.Runtime;

/// <summary>
/// A field that a <see cref="PojoSerializer{T}"/> serializes, with its serializer. If the POJO no
/// longer has the field, the values are read and dropped.
///
/// <para>PORT NOTE: has no counterpart in Java, where the POJO serializer passes the fields to raw
/// serializers. In .NET, that would box every field that is a value type. This class knows the type
/// of its field instead.</para>
/// </summary>
/// <typeparam name="T">The type of the POJO.</typeparam>
internal abstract class PojoFieldSerializer<T>
    where T : class
{
    /// <summary>The field, or null if the POJO no longer has it.</summary>
    public abstract FieldInfo? Field { get; }

    /// <summary>The name of the field, or null if the POJO no longer has it.</summary>
    public string? Name => Field is null ? null : PojoFieldUtils.GetName(Field);

    public abstract TypeSerializer Serializer { get; }

    /// <summary>Returns itself if the serializer is not stateful.</summary>
    public abstract PojoFieldSerializer<T> Duplicate();

    /// <summary>Sets the field of the POJO to a new instance.</summary>
    public abstract void CreateInstance(T pojo);

    /// <summary>Copies the field from one POJO to another. A null field stays null.</summary>
    /// <param name="from">The POJO to copy the field from.</param>
    /// <param name="to">The POJO to copy the field to.</param>
    /// <param name="reuse">Whether to reuse the value that the field already has.</param>
    public abstract void Copy(T from, T to, bool reuse);

    public abstract void Serialize(T pojo, IDataOutputView target);

    /// <summary>Reads the field of the POJO.</summary>
    /// <param name="pojo">The POJO to set the field of.</param>
    /// <param name="source">The input view from which to read the data.</param>
    /// <param name="reuse">Whether to reuse the value that the field already has.</param>
    public abstract void Deserialize(T pojo, IDataInputView source, bool reuse);

    public abstract void Copy(IDataInputView source, IDataOutputView target);
}

/// <inheritdoc/>
/// <typeparam name="T">The type of the POJO.</typeparam>
/// <typeparam name="TValue">The type that the serializer works on.</typeparam>
internal sealed class PojoFieldSerializer<T, TValue> : PojoFieldSerializer<T>
    where T : class
{
    private readonly TypeSerializer<TValue> _serializer;

    private readonly PojoFieldAccessor<T, TValue>? _accessor;

    public PojoFieldSerializer(FieldInfo? field, TypeSerializer<TValue> serializer)
    {
        Field = field;
        _serializer = serializer;
        _accessor = field is null ? null : PojoFieldAccessor<T, TValue>.ForField(field);
    }

    public override FieldInfo? Field { get; }

    public override TypeSerializer Serializer => _serializer;

    public override PojoFieldSerializer<T> Duplicate()
    {
        TypeSerializer<TValue> duplicate = _serializer.Duplicate();
        return ReferenceEquals(duplicate, _serializer)
            ? this
            : new PojoFieldSerializer<T, TValue>(Field, duplicate);
    }

    public override void CreateInstance(T pojo) => _accessor?.Set(pojo, _serializer.CreateInstance());

    public override void Copy(T from, T to, bool reuse) =>
        SetValue(to, TryCopyValue(from, reuse ? to : null, out TValue? value), value);

    public override void Serialize(T pojo, IDataOutputView target)
    {
        if (_accessor is not null && _accessor.TryGet(pojo, out TValue? value))
        {
            target.WriteBoolean(false);
            _serializer.Serialize(value, target);
        }
        else
        {
            target.WriteBoolean(true);
        }
    }

    public override void Deserialize(T pojo, IDataInputView source, bool reuse) =>
        SetValue(pojo, TryDeserializeValue(source, reuse ? pojo : null, out TValue? value), value);

    public override void Copy(IDataInputView source, IDataOutputView target)
    {
        bool isNull = source.ReadBoolean();
        target.WriteBoolean(isNull);
        if (!isNull)
        {
            _serializer.Copy(source, target);
        }
    }

    // --------------------------------------------------------------------------------------------
    //  Values, also for the PojoRecordFactory, which needs them before it can create the POJO
    // --------------------------------------------------------------------------------------------

    /// <summary>Copies the value of the field.</summary>
    /// <param name="from">The POJO to copy the value from.</param>
    /// <param name="reuse">The POJO whose value can be reused, or null.</param>
    /// <param name="value">The copy.</param>
    /// <returns>Whether the value is not null.</returns>
    public bool TryCopyValue(T from, T? reuse, [MaybeNullWhen(false)] out TValue value)
    {
        if (_accessor is null || !_accessor.TryGet(from, out TValue? original))
        {
            value = default;
            return false;
        }
        value = TryGetReusable(reuse, out TValue? reused)
            ? _serializer.Copy(original, reused)
            : _serializer.Copy(original);
        return true;
    }

    /// <summary>Reads the value of the field.</summary>
    /// <param name="source">The input view from which to read the data.</param>
    /// <param name="reuse">The POJO whose value can be reused, or null.</param>
    /// <param name="value">The value.</param>
    /// <returns>Whether the value is not null.</returns>
    public bool TryDeserializeValue(
        IDataInputView source, T? reuse, [MaybeNullWhen(false)] out TValue value)
    {
        if (source.ReadBoolean())
        {
            value = default;
            return false;
        }
        value = TryGetReusable(reuse, out TValue? reused)
            ? _serializer.Deserialize(reused, source)
            : _serializer.Deserialize(source);
        return true;
    }

    private bool TryGetReusable(T? pojo, [MaybeNullWhen(false)] out TValue value)
    {
        value = default;
        return pojo is not null
            && _accessor is not null
            && !_serializer.IsImmutableType
            && _accessor.TryGet(pojo, out value);
    }

    /// <summary>Sets the field to a value that <see cref="TryCopyValue"/> or
    /// <see cref="TryDeserializeValue"/> has returned.</summary>
    public void SetValue(T pojo, bool isNotNull, TValue? value)
    {
        if (_accessor is null)
        {
            return;
        }
        if (isNotNull)
        {
            _accessor.Set(pojo, value);
        }
        else if (!_accessor.TrySetNull(pojo))
        {
            throw PojoFieldUtils.CreateNullException(Field!);
        }
    }
}
