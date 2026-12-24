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


using System.Linq.Expressions;
using System.Reflection;
using FlinkNet.Core.Memory;

namespace FlinkNet.Api.TypeUtils.Runtime;

/// <summary>
/// Creates the objects of POJOs that cannot be filled field by field later on: records, which get the
/// values of their fields through the constructor, and classes with fields that are readonly or belong
/// to an init-only property. Such an object is never reused, but the values of its fields are.
///
/// <para>PORT NOTE: Java's <c>JavaRecordBuilderFactory</c> collects the values in an array, and passes
/// them to the constructor by reflection. This class compiles functions instead, which do not have to
/// box the values. If a new parameter of the constructor is not in the serialized data yet, it gets
/// its default value. In Java, that is 0 or null, but a C# record can declare another one. If a field
/// was removed, Java confuses the positions of the others if they are in alphabetical order, and
/// fails.</para>
/// </summary>
/// <typeparam name="T">The type of the POJO.</typeparam>
internal sealed class PojoRecordFactory<T>
    where T : class
{
    private readonly Factory<T> _copy;

    private readonly Factory<IDataInputView> _deserialize;

    /// <param name="constructor">The constructor. Each parameter has the name and the type of a
    /// field.</param>
    /// <param name="fields">The serialized fields. Other fields keep the value that the constructor gives
    /// them.</param>
    public PojoRecordFactory(ConstructorInfo constructor, PojoFieldSerializer<T>[] fields)
    {
        _copy = Compile<T>(constructor, fields, nameof(PojoFieldSerializer<T, T>.TryCopyValue));
        _deserialize = Compile<IDataInputView>(
            constructor, fields, nameof(PojoFieldSerializer<T, T>.TryDeserializeValue));
    }

    private delegate T Factory<TSource>(PojoFieldSerializer<T>[] fields, TSource source, T? reuse);

    /// <summary>Copies an object.</summary>
    /// <param name="fields">The fields of the serializer that uses this factory.</param>
    /// <param name="from">The object to copy.</param>
    /// <param name="reuse">The object whose field values can be reused, or null.</param>
    public T Copy(PojoFieldSerializer<T>[] fields, T from, T? reuse) => _copy(fields, from, reuse);

    /// <summary>Reads an object.</summary>
    /// <param name="fields">The fields of the serializer that uses this factory.</param>
    /// <param name="source">The input view from which to read the data.</param>
    /// <param name="reuse">The object whose field values can be reused, or null.</param>
    public T Deserialize(PojoFieldSerializer<T>[] fields, IDataInputView source, T? reuse) =>
        _deserialize(fields, source, reuse);

    /// <summary>Compiles a function that gets the values of all fields, creates the object, and sets the
    /// fields that are not a parameter of the constructor.</summary>
    /// <param name="constructor">The constructor.</param>
    /// <param name="fields">The serialized fields.</param>
    /// <param name="getValue">The method of <see cref="PojoFieldSerializer{T, TValue}"/> that gets the
    /// value of a field from the source.</param>
    private static Factory<TSource> Compile<TSource>(
        ConstructorInfo constructor, PojoFieldSerializer<T>[] fields, string getValue)
    {
        ParameterExpression fieldsParameter = Expression.Parameter(typeof(PojoFieldSerializer<T>[]));
        ParameterExpression source = Expression.Parameter(typeof(TSource));
        ParameterExpression reuse = Expression.Parameter(typeof(T));
        ParameterExpression pojo = Expression.Variable(typeof(T));

        ParameterInfo[] parameters = constructor.GetParameters();
        Expression[] arguments = Array.ConvertAll(parameters, CreateDefaultValue);
        List<ParameterExpression> variables = [pojo];
        List<Expression> getValues = [];
        List<Expression> setValues = [];
        for (int i = 0; i < fields.Length; i++)
        {
            // a PojoFieldSerializer<T, TValue>
            Type fieldType = fields[i].GetType();
            ParameterExpression field = Expression.Variable(fieldType);
            ParameterExpression isNotNull = Expression.Variable(typeof(bool));
            ParameterExpression value = Expression.Variable(fieldType.GetGenericArguments()[1]);
            variables.AddRange([field, isNotNull, value]);
            BinaryExpression element = Expression.ArrayIndex(fieldsParameter, Expression.Constant(i));
            getValues.Add(Expression.Assign(field, Expression.Convert(element, fieldType)));
            getValues.Add(Expression.Assign(
                isNotNull, Expression.Call(field, getValue, null, source, reuse, value)));

            FieldInfo? fieldInfo = fields[i].Field;
            int parameter = fieldInfo is null
                ? -1
                : Array.FindIndex(parameters, p => PojoFieldUtils.IsSetBy(fieldInfo, p));
            if (parameter >= 0)
            {
                arguments[parameter] = Expression.Condition(
                    isNotNull, TypeConversion.Convert(value, fieldInfo!.FieldType), CreateNull(fieldInfo));
            }
            else
            {
                setValues.Add(Expression.Call(
                    field,
                    nameof(PojoFieldSerializer<T, T>.SetValue),
                    null,
                    pojo,
                    isNotNull,
                    value));
            }
        }

        BlockExpression body = Expression.Block(
            variables,
            [
                .. getValues,
                Expression.Assign(pojo, Expression.New(constructor, arguments)),
                .. setValues,
                pojo,
            ]);
        return Expression.Lambda<Factory<TSource>>(body, fieldsParameter, source, reuse).Compile();
    }

    private static Expression CreateDefaultValue(ParameterInfo parameter) =>
        parameter.HasDefaultValue && parameter.DefaultValue is { } defaultValue
            ? Expression.Convert(Expression.Constant(defaultValue), parameter.ParameterType)
            : Expression.Default(parameter.ParameterType);

    private static Expression CreateNull(FieldInfo field) =>
        PojoFieldUtils.CanBeNull(field.FieldType)
            ? Expression.Default(field.FieldType)
            : Expression.Throw(
                Expression.Call(
                    typeof(PojoFieldUtils),
                    nameof(PojoFieldUtils.CreateNullException),
                    null,
                    Expression.Constant(field)),
                field.FieldType);
}
