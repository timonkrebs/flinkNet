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
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Core.Memory;
using Tuple = FlinkNet.Api.Tuples.Tuple;

namespace FlinkNet.Api.TypeUtils.Runtime;

/// <summary>
/// A field that a <see cref="TupleSerializer{T}"/> serializes: its position in the tuple and its
/// serializer.
///
/// <para>PORT NOTE: has no counterpart in Java, where the tuple serializer passes the fields to raw
/// serializers. In .NET, that would box every field that is a value type. This class knows the
/// type of its field instead.</para>
/// </summary>
/// <typeparam name="T">The tuple type.</typeparam>
internal abstract class TupleFieldSerializer<T>
    where T : Tuple
{
    public abstract TypeSerializer Serializer { get; }

    public abstract bool IsImmutableType { get; }

    public abstract int Length { get; }

    /// <summary>Returns itself if the serializer is not stateful.</summary>
    public abstract TupleFieldSerializer<T> Duplicate();

    /// <summary>Sets the field of the tuple to a new instance.</summary>
    public abstract void CreateInstance(T tuple);

    /// <summary>Copies the field from one tuple to another. A null field stays null.</summary>
    /// <param name="from">The tuple to copy the field from.</param>
    /// <param name="to">The tuple to copy the field to.</param>
    /// <param name="reuse">Whether to reuse the value that the field already has.</param>
    public abstract void Copy(T from, T to, bool reuse);

    public abstract void Serialize(T record, IDataOutputView target);

    /// <summary>Reads the field of the tuple.</summary>
    /// <param name="tuple">The tuple to set the field of.</param>
    /// <param name="source">The input view from which to read the data.</param>
    /// <param name="reuse">Whether to reuse the value that the field already has.</param>
    public abstract void Deserialize(T tuple, IDataInputView source, bool reuse);

    public abstract void Copy(IDataInputView source, IDataOutputView target);
}

/// <inheritdoc/>
/// <typeparam name="T">The tuple type.</typeparam>
/// <typeparam name="TValue">The type that the serializer works on.</typeparam>
internal sealed class TupleFieldSerializer<T, TValue>(int position, TypeSerializer<TValue> serializer)
    : TupleFieldSerializer<T>
    where T : Tuple
{
    private readonly TypeSerializer<TValue> _serializer = serializer;

    // the same serializer, if it can also write and read the null of a nullable field; else null
    private readonly NullSupportingSerializer<TValue>? _nullSupportingSerializer =
        serializer as NullSupportingSerializer<TValue>;

    private readonly TupleFieldAccessor<T, TValue> _field = TupleFieldAccessor<T, TValue>.ForField(position);

    public override TypeSerializer Serializer => _serializer;

    public override bool IsImmutableType { get; } = serializer.IsImmutableType;

    public override int Length => _serializer.Length;

    public override TupleFieldSerializer<T> Duplicate()
    {
        TypeSerializer<TValue> duplicate = _serializer.Duplicate();
        return ReferenceEquals(duplicate, _serializer)
            ? this
            : new TupleFieldSerializer<T, TValue>(position, duplicate);
    }

    public override void CreateInstance(T tuple) => _field.Set(tuple, _serializer.CreateInstance());

    // PORT NOTE: if the tuple to reuse has a null field, Java's serializers for values fail. Here, the
    // field gets a new object. If the copied field is null, Java's Tuple0Serializer returns the object
    // to reuse. Here, null stays null.
    public override void Copy(T from, T to, bool reuse)
    {
        if (_field.TryGet(from, out TValue? value))
        {
            _field.Set(
                to,
                reuse && TryGetReusable(to, out TValue? reused)
                    ? _serializer.Copy(value, reused)
                    : _serializer.Copy(value));
        }
        else if (default(TValue) is null)
        {
            _field.Set(to, _serializer.Copy(value!));
        }
        else
        {
            // the serializer of a value type cannot take the null of a nullable field
            SetNull(to);
        }
    }

    public override void Serialize(T record, IDataOutputView target)
    {
        if (_nullSupportingSerializer is not null && _field.IsNull(record))
        {
            _nullSupportingSerializer.SerializeNull(target);
        }
        else
        {
            _serializer.Serialize(_field.Get(record)!, target);
        }
    }

    public override void Deserialize(T tuple, IDataInputView source, bool reuse)
    {
        if (_nullSupportingSerializer is null)
        {
            _field.Set(
                tuple,
                reuse && TryGetReusable(tuple, out TValue? reused)
                    ? _serializer.Deserialize(reused, source)
                    : _serializer.Deserialize(source));
        }
        else if (_nullSupportingSerializer.TryDeserialize(source, out TValue? value))
        {
            _field.Set(tuple, value);
        }
        else
        {
            SetNull(tuple);
        }
    }

    /// <exception cref="ArgumentNullException">If the field cannot be null.</exception>
    private void SetNull(T tuple) => tuple.SetField<object>(null, position);

    private bool TryGetReusable(T tuple, [MaybeNullWhen(false)] out TValue value)
    {
        value = default;
        return !IsImmutableType && _field.TryGet(tuple, out value);
    }

    public override void Copy(IDataInputView source, IDataOutputView target) =>
        _serializer.Copy(source, target);
}
