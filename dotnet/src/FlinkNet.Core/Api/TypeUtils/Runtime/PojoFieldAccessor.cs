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


using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using System.Reflection;
using System.Reflection.Emit;

namespace FlinkNet.Api.TypeUtils.Runtime;

/// <summary>
/// Reads and writes a field of a POJO.
///
/// <para>PORT NOTE: has no counterpart in Java, which uses <c>Field.get</c> and <c>Field.set</c>. In
/// .NET, their counterparts are slow and box the values. This class compiles functions instead. As in
/// Java, they access the field directly, and do not call a getter or setter.</para>
/// </summary>
/// <typeparam name="T">The type of the POJO.</typeparam>
/// <typeparam name="TValue">The type to read and write. It can differ from the type of the field, see
/// <see cref="TypeConversion"/>.</typeparam>
internal sealed class PojoFieldAccessor<T, TValue>
    where T : class
{
    // compiling the functions takes a while, so it is only done once per field
    private static readonly ConcurrentDictionary<FieldInfo, PojoFieldAccessor<T, TValue>> Accessors = new();

    private readonly Func<T, TValue?> _get;

    private readonly Action<T, TValue?> _set;

    // whether the field is null; only set if the field can be null, but TValue cannot
    private readonly Func<T, bool>? _isNull;

    // sets the field to null; null if the field cannot be null
    private readonly Action<T>? _setNull;

    private PojoFieldAccessor(FieldInfo field)
    {
        // the type of the field can have changed since the serializer was written
        if (!TypeConversion.IsAssignable(field.FieldType, typeof(TValue)))
        {
            throw new ArgumentException(
                $"The field '{PojoFieldUtils.GetName(field)}' of {field.DeclaringType} is of type"
                    + $" {field.FieldType}, but its serializer or comparator is for {typeof(TValue)}.");
        }

        ParameterExpression pojo = Expression.Parameter(typeof(T));
        ParameterExpression value = Expression.Parameter(typeof(TValue));
        MemberExpression member = Expression.Field(pojo, field);

        _get = Expression.Lambda<Func<T, TValue?>>(
            TypeConversion.Convert(member, typeof(TValue)), pojo).Compile();
        _set = Expression.Lambda<Action<T, TValue?>>(
            CreateAssignment(member, TypeConversion.Convert(value, field.FieldType)),
            pojo,
            value).Compile();
        if (PojoFieldUtils.CanBeNull(field.FieldType))
        {
            ConstantExpression nullValue = Expression.Constant(null, field.FieldType);
            _setNull = Expression.Lambda<Action<T>>(CreateAssignment(member, nullValue), pojo).Compile();
            if (!PojoFieldUtils.CanBeNull(typeof(TValue)))
            {
                _isNull = Expression.Lambda<Func<T, bool>>(
                    Expression.Equal(member, nullValue), pojo).Compile();
            }
        }
    }

    private static Expression CreateAssignment(MemberExpression member, Expression value)
    {
        var field = (FieldInfo)member.Member;
        if (!field.IsInitOnly)
        {
            return Expression.Assign(member, value);
        }

        // expressions cannot assign to readonly fields, which init-only properties have
        var method = new DynamicMethod(
            "Set" + field.Name, null, [typeof(T), field.FieldType], typeof(T).Module, skipVisibility: true);
        ILGenerator il = method.GetILGenerator();
        il.Emit(OpCodes.Ldarg_0);
        il.Emit(OpCodes.Ldarg_1);
        il.Emit(OpCodes.Stfld, field);
        il.Emit(OpCodes.Ret);
        Delegate set = method.CreateDelegate(
            typeof(Action<,>).MakeGenericType(typeof(T), field.FieldType));
        return Expression.Invoke(Expression.Constant(set), member.Expression!, value);
    }

    /// <summary>Returns the accessor of a field.</summary>
    /// <param name="field">A field of <typeparamref name="T"/> or of a base class.</param>
    /// <exception cref="ArgumentException">If the field cannot hold a
    /// <typeparamref name="TValue"/>.</exception>
    public static PojoFieldAccessor<T, TValue> ForField(FieldInfo field) =>
        Accessors.GetOrAdd(field, static key => new PojoFieldAccessor<T, TValue>(key));

    /// <summary>Reads the field.</summary>
    /// <returns>Whether the field is not null.</returns>
    public bool TryGet(T pojo, [MaybeNullWhen(false)] out TValue value)
    {
        if (_isNull is not null && _isNull(pojo))
        {
            value = default;
            return false;
        }
        value = _get(pojo);
        return value is not null;
    }

    public void Set(T pojo, TValue? value) => _set(pojo, value);

    /// <summary>Sets the field to null.</summary>
    /// <returns>False if the field cannot be null, because its type is a value type.</returns>
    public bool TrySetNull(T pojo)
    {
        if (_setNull is null)
        {
            return false;
        }
        _setNull(pojo);
        return true;
    }
}
