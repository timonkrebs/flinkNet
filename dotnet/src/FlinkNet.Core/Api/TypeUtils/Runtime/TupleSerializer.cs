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
using FlinkNet.Annotations;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Tuples;
using FlinkNet.Core.Memory;
using FlinkNet.Types;
using Tuple = FlinkNet.Api.Tuples.Tuple;

namespace FlinkNet.Api.TypeUtils.Runtime;

/// <summary>
/// A serializer for Flink tuples, delegating each field to a field serializer.
///
/// <para>PORT NOTE: Java's <c>TupleSerializerBase</c>/<c>TupleSerializer</c> pair is merged. Java's
/// erased <c>TypeSerializer&lt;Object&gt;[]</c> field array maps to
/// <see cref="TupleFieldSerializer{T}"/>s, which know the types of their fields.</para>
/// </summary>
/// <typeparam name="T">The tuple type.</typeparam>
[Internal]
public class TupleSerializer<T> : TypeSerializer<T>
    where T : Tuple, new()
{
    // "new T()" would call Activator.CreateInstance, which is slow
    private static readonly Func<T> Constructor =
        Expression.Lambda<Func<T>>(Expression.New(typeof(T))).Compile();

    private readonly Func<T> _createTuple = Constructor;

    private readonly TupleFieldSerializer<T>[] _fields;

    // the fields that a shallow copy of a tuple must not share with the original
    private readonly TupleFieldSerializer<T>[] _mutableFields;

    // the type of the tuples whose shallow copy is a T: only Tuple1, Tuple2, ... themselves, since the
    // Copy method of a subclass can return anything
    private readonly Type? _shallowCopyType =
        typeof(T).Assembly == typeof(Tuple).Assembly ? typeof(T) : null;

    private readonly TypeSerializer[] _fieldSerializers;

    private readonly int _arity;

    private int _length = -2;

    private protected TupleSerializer(TupleFieldSerializer<T>[] fields)
    {
        _fields = fields;
        _mutableFields = Array.FindAll(fields, field => !field.IsImmutableType);
        _fieldSerializers = Array.ConvertAll(fields, field => field.Serializer);
        _arity = fields.Length;
    }

    /// <summary>
    /// Creates a tuple serializer from the typed field serializers (each must be a
    /// <c>TypeSerializer&lt;TField&gt;</c> for the corresponding tuple field).
    ///
    /// <para>PORT NOTE: for <see cref="Tuple0"/>, this is the <see cref="Tuple0Serializer"/>. Java
    /// also allows a <c>TupleSerializer</c>, which writes no bytes but claims to be equal.</para>
    /// </summary>
    public static TupleSerializer<T> ForFields(params object[] fieldSerializers)
    {
        int arity = new T().Arity;
        if (fieldSerializers.Length != arity)
        {
            throw new ArgumentException(
                $"Tuple arity ({arity}) does not match the number of field serializers "
                    + $"({fieldSerializers.Length}).");
        }
        return typeof(T) == typeof(Tuple0)
            ? (TupleSerializer<T>)(object)Tuple0Serializer.Instance
            : new TupleSerializer<T>(fieldSerializers.Select(CreateField).ToArray());
    }

    private static TupleFieldSerializer<T> CreateField(object fieldSerializer, int position)
    {
        ArgumentNullException.ThrowIfNull(fieldSerializer);
        return fieldSerializer is TypeSerializer serializer
            ? serializer.CreateTupleField<T>(position)
            : throw new ArgumentException(
                $"The given object of type {fieldSerializer.GetType()} is not a TypeSerializer.");
    }

    public IReadOnlyList<TypeSerializer> FieldSerializers => _fieldSerializers;

    public int Arity => _arity;

    // --------------------------------------------------------------------------------------------

    public override bool IsImmutableType => false;

    public override TupleSerializer<T> Duplicate()
    {
        bool stateful = false;
        var duplicateFields = new TupleFieldSerializer<T>[_fields.Length];

        for (int i = 0; i < _fields.Length; i++)
        {
            duplicateFields[i] = _fields[i].Duplicate();
            if (!ReferenceEquals(duplicateFields[i], _fields[i]))
            {
                // at least one of the serializers is stateful
                stateful = true;
            }
        }

        return stateful ? new TupleSerializer<T>(duplicateFields) : this;
    }

    public override T CreateInstance()
    {
        T tuple = _createTuple();
        foreach (TupleFieldSerializer<T> field in _fields)
        {
            field.CreateInstance(tuple);
        }
        return tuple;
    }

    /// <inheritdoc/>
    /// <remarks>Null stays null, also in the fields.</remarks>
    public override T Copy(T from)
    {
        if (from is null)
        {
            return from!;
        }

        T target;
        TupleFieldSerializer<T>[] fieldsToCopy;
        if (from.GetType() == _shallowCopyType)
        {
            // much faster than copying the immutable fields one by one
            target = (T)from.Copy();
            fieldsToCopy = _mutableFields;
        }
        else
        {
            target = _createTuple();
            fieldsToCopy = _fields;
        }
        foreach (TupleFieldSerializer<T> field in fieldsToCopy)
        {
            field.Copy(from, target, reuse: false);
        }
        return target;
    }

    /// <inheritdoc/>
    /// <remarks>Null stays null, also in the fields.</remarks>
    public override T Copy(T from, T reuse)
    {
        if (from is null)
        {
            return from!;
        }

        foreach (TupleFieldSerializer<T> field in _fields)
        {
            field.Copy(from, reuse, reuse: true);
        }
        return reuse;
    }

    public override int Length
    {
        get
        {
            if (_length == -2)
            {
                int sum = 0;
                foreach (TupleFieldSerializer<T> field in _fields)
                {
                    if (field.Length > 0)
                    {
                        sum += field.Length;
                    }
                    else
                    {
                        _length = -1;
                        return _length;
                    }
                }
                _length = sum;
            }
            return _length;
        }
    }

    /// <inheritdoc/>
    /// <exception cref="NullFieldException">If a field is null, but its serializer cannot write
    /// null.</exception>
    public override void Serialize(T record, IDataOutputView target)
    {
        ArgumentNullException.ThrowIfNull(record);

        int i = 0;
        try
        {
            for (; i < _fields.Length; i++)
            {
                _fields[i].Serialize(record, target);
            }
        }
        catch (Exception e) when (e is NullReferenceException or ArgumentNullException)
        {
            throw new NullFieldException(i, e);
        }
    }

    public override T Deserialize(IDataInputView source)
    {
        T tuple = _createTuple();
        foreach (TupleFieldSerializer<T> field in _fields)
        {
            field.Deserialize(tuple, source, reuse: false);
        }
        return tuple;
    }

    public override T Deserialize(T reuse, IDataInputView source)
    {
        foreach (TupleFieldSerializer<T> field in _fields)
        {
            field.Deserialize(reuse, source, reuse: true);
        }
        return reuse;
    }

    public override void Copy(IDataInputView source, IDataOutputView target)
    {
        foreach (TupleFieldSerializer<T> field in _fields)
        {
            field.Copy(source, target);
        }
    }

    // --------------------------------------------------------------------------------------------

    public override bool Equals(object? obj) =>
        ReferenceEquals(obj, this)
            || (obj is TupleSerializer<T> other
                && _arity == other._arity
                && _fieldSerializers.SequenceEqual(other._fieldSerializers));

    public override int GetHashCode() =>
        31 * typeof(T).GetHashCode()
            + _fieldSerializers.Aggregate(17, (hash, s) => 31 * hash + s.GetHashCode());

    public override TypeSerializerSnapshot<T> SnapshotConfiguration() =>
        new TupleSerializerSnapshot<T>(this);
}
