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

/// <summary>
/// Wraps a typed <c>TypeSerializer&lt;TField&gt;</c> as a <c>TypeSerializer&lt;object?&gt;</c>
/// (the C# stand-in for Java's erased <c>TypeSerializer&lt;Object&gt;</c>).
/// </summary>
[Internal]
public static class ObjectSerializerAdapter
{
    /// <summary>Wraps the given typed serializer into an object-typed serializer.</summary>
    public static TypeSerializer<object?> Wrap(object fieldSerializer)
    {
        ArgumentNullException.ThrowIfNull(fieldSerializer);
        if (fieldSerializer is TypeSerializer<object?> alreadyObject)
        {
            return alreadyObject;
        }

        Type? current = fieldSerializer.GetType();
        while (current is not null)
        {
            if (current.IsGenericType && current.GetGenericTypeDefinition() == typeof(TypeSerializer<>))
            {
                Type fieldType = current.GetGenericArguments()[0];
                return (TypeSerializer<object?>)Activator.CreateInstance(
                    typeof(Adapter<>).MakeGenericType(fieldType), fieldSerializer)!;
            }
            current = current.BaseType;
        }

        throw new ArgumentException(
            $"The given object of type {fieldSerializer.GetType()} is not a TypeSerializer.");
    }

    /// <summary>Returns the typed serializer wrapped by the given adapter, or the serializer
    /// itself if it is not an adapter. Snapshots operate on the unwrapped serializers.</summary>
    public static TypeSerializer Unwrap(TypeSerializer serializer) =>
        serializer is IWrappedSerializer wrapped ? wrapped.Inner : serializer;

    private interface IWrappedSerializer
    {
        TypeSerializer Inner { get; }
    }

    private sealed class Adapter<TField>(TypeSerializer<TField> inner)
        : TypeSerializer<object?>, IWrappedSerializer
    {
        private readonly TypeSerializer<TField> _inner = inner;

        public override bool IsImmutableType => _inner.IsImmutableType;

        public override TypeSerializer<object?> Duplicate()
        {
            TypeSerializer<TField> duplicate = _inner.Duplicate();
            return ReferenceEquals(duplicate, _inner) ? this : new Adapter<TField>(duplicate);
        }

        public override object? CreateInstance() => _inner.CreateInstance();

        // the serializer of a value type cannot take the null of a nullable field
        public override object? Copy(object? from) =>
            from is null && default(TField) is not null ? null : _inner.Copy((TField)from!);

        // PORT NOTE: if the tuple to reuse has a null field, Java's serializers for values fail. Here,
        // the field gets a new object. If the copied field is null, Java's Tuple0Serializer returns
        // the object to reuse. Here, null stays null.
        public override object? Copy(object? from, object? reuse) =>
            from is not null && reuse is TField reused ? _inner.Copy((TField)from, reused) : Copy(from);

        public override int Length => _inner.Length;

        public override void Serialize(object? record, IDataOutputView target) =>
            _inner.Serialize((TField)record!, target);

        public override object? Deserialize(IDataInputView source) => _inner.Deserialize(source);

        public override object? Deserialize(object? reuse, IDataInputView source) =>
            reuse is TField reused ? _inner.Deserialize(reused, source) : Deserialize(source);

        public override void Copy(IDataInputView source, IDataOutputView target) =>
            _inner.Copy(source, target);

        public override bool Equals(object? obj) =>
            obj is Adapter<TField> other && _inner.Equals(other._inner);

        public override int GetHashCode() => _inner.GetHashCode();

        public TypeSerializer Inner => _inner;

        // PORT NOTE: adapters have no Java counterpart. Composites that mirror a Java layout
        // (TupleSerializerSnapshot) unwrap them to persist the typed field snapshots; any other
        // composite gets this delegating snapshot instead of a failure.
        public override TypeSerializerSnapshot<object?> SnapshotConfiguration() =>
            new AdapterSnapshot<TField>(this);

        internal TypeSerializer<TField> TypedInner => _inner;
    }

    /// <summary>Snapshot of an object-boxing adapter: the inner serializer's snapshot as the
    /// single nested snapshot; restores to an adapter around the restored inner serializer.</summary>
    private sealed class AdapterSnapshot<TField> : CompositeTypeSerializerSnapshot<object?, Adapter<TField>>
    {
        private const int SnapshotVersion = 1;

        /// <summary>Constructor for read instantiation.</summary>
        public AdapterSnapshot()
        {
        }

        /// <summary>Constructor to create the snapshot for writing.</summary>
        public AdapterSnapshot(Adapter<TField> adapter)
            : base(adapter)
        {
        }

        protected override int CurrentOuterSnapshotVersion => SnapshotVersion;

        protected override TypeSerializer[] GetNestedSerializers(Adapter<TField> outerSerializer) =>
            [outerSerializer.TypedInner];

        protected override Adapter<TField> CreateOuterSerializerWithNestedSerializers(
            TypeSerializer[] nestedSerializers) =>
            new((TypeSerializer<TField>)nestedSerializers[0]);
    }
}
