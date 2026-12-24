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
using System.Linq.Expressions;
using System.Reflection;
using Tuple = FlinkNet.Api.Tuples.Tuple;

namespace FlinkNet.Api.TypeUtils.Runtime;

/// <summary>
/// Reads and writes a field of a tuple.
///
/// <para>PORT NOTE: has no counterpart in Java, where the serializers and comparators of tuples
/// call <c>getField</c> and <c>setField</c>. In .NET, passing the fields as objects would box the
/// values, and <see cref="Tuple.GetField{T}"/> is slow, since it is both generic and virtual. This
/// class compiles functions that access the members <c>F0</c>, <c>F1</c>, ... directly, unless
/// <typeparamref name="T"/> overrides these methods. It does not notice if only a subclass of
/// <typeparamref name="T"/> does.</para>
/// </summary>
/// <typeparam name="T">The tuple type.</typeparam>
/// <typeparam name="TValue">The type to read and write. It is the type of the field, or the type that
/// the field is serialized as, see <see cref="TypeConversion"/>.</typeparam>
internal sealed class TupleFieldAccessor<T, TValue>
    where T : Tuple
{
    // compiling the functions takes a while, so it is only done once per field
    private static readonly TupleFieldAccessor<T, TValue>?[] Accessors =
        new TupleFieldAccessor<T, TValue>?[Tuple.MaxArity];

    private readonly int _position;

    // read and write the member of the tuple; null if only the methods of the tuple can do that
    private readonly Func<T, TValue?>? _get;

    private readonly Action<T, TValue?>? _set;

    // whether the member is null; only set if the member can be null, but TValue cannot
    private readonly Func<T, bool>? _isNull;

    private TupleFieldAccessor(int position, FieldInfo? field)
    {
        _position = position;
        if (field is null)
        {
            return;
        }

        ParameterExpression tuple = Expression.Parameter(typeof(T));
        ParameterExpression value = Expression.Parameter(typeof(TValue));
        MemberExpression member = Expression.Field(tuple, field);
        _get = Expression.Lambda<Func<T, TValue?>>(
            TypeConversion.Convert(member, typeof(TValue)), tuple).Compile();
        _set = Expression.Lambda<Action<T, TValue?>>(
            Expression.Assign(member, TypeConversion.Convert(value, field.FieldType)),
            tuple,
            value).Compile();
        if (PojoFieldUtils.CanBeNull(field.FieldType) && !PojoFieldUtils.CanBeNull(typeof(TValue)))
        {
            _isNull = Expression.Lambda<Func<T, bool>>(
                Expression.Equal(member, Expression.Constant(null, field.FieldType)), tuple).Compile();
        }
    }

    /// <summary>Returns the accessor of the field at the given position, even if the tuple does not
    /// have such a field.</summary>
    public static TupleFieldAccessor<T, TValue> ForField(int position) =>
        (uint)position < (uint)Accessors.Length
            ? Accessors[position] ??= new TupleFieldAccessor<T, TValue>(position, FindMember(position))
            : new TupleFieldAccessor<T, TValue>(position, null);

    /// <summary>Returns the member <c>F0</c>, <c>F1</c>, ... that <c>GetField</c> and
    /// <c>SetField</c> access, or null if there is none or if it has another type.</summary>
    private static FieldInfo? FindMember(int position)
    {
        Type getter = typeof(T).GetMethod(nameof(Tuple.GetField), 1, [typeof(int)])!.DeclaringType!;
        Type setter = typeof(T).GetMethod(
            nameof(Tuple.SetField), 1, [Type.MakeGenericMethodParameter(0), typeof(int)])!.DeclaringType!;
        if (getter != setter || getter.Assembly != typeof(Tuple).Assembly)
        {
            return null;
        }
        return getter.GetField("F" + position) is { } member
            && (member.FieldType == typeof(TValue)
                || TypeConversion.GetSerializedType(member.FieldType) == typeof(TValue))
                    ? member
                    : null;
    }

    /// <summary>Reads the field.</summary>
    /// <returns>Whether the field exists and is not null.</returns>
    public bool TryGet(T tuple, [MaybeNullWhen(false)] out TValue value)
    {
        if (_get is null || (_isNull is not null && _isNull(tuple)))
        {
            return TryGetWithMethod(tuple, out value);
        }
        value = _get(tuple);
        return value is not null;
    }

    /// <summary>Whether the field, which must exist, is null.</summary>
    public bool IsNull(T tuple) =>
        _get is null ? tuple.GetField<object>(_position) is null : _isNull is not null && _isNull(tuple);

    private bool TryGetWithMethod(T tuple, [MaybeNullWhen(false)] out TValue value)
    {
        object? field = (uint)_position < (uint)tuple.Arity ? tuple.GetField<object>(_position) : null;
        value = field is null ? default : (TValue)field;
        return field is not null;
    }

    /// <summary>Reads the field, which must exist. As with <see cref="Tuple.GetField{T}"/>, it is an
    /// error if the field is null, but <typeparamref name="TValue"/> cannot be null.</summary>
    public TValue? Get(T tuple) =>
        TryGet(tuple, out TValue? value) || default(TValue) is null
            ? value
            : tuple.GetField<TValue>(_position);

    /// <summary>Does the same as <see cref="Tuple.SetField{T}"/>.</summary>
    public void Set(T tuple, TValue? value)
    {
        if (_set is null)
        {
            tuple.SetField(value, _position);
        }
        else
        {
            _set(tuple, value);
        }
    }
}
