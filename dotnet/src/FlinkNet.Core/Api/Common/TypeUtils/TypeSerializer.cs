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

using System.Reflection;
using FlinkNet.Annotations;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Core.Memory;
using Tuple = FlinkNet.Api.Tuples.Tuple;

namespace FlinkNet.Api.Common.TypeUtils;

/// <summary>
/// Non-generic base of <see cref="TypeSerializer{T}"/>.
///
/// <para>PORT NOTE: stands in for Java's wildcard <c>TypeSerializer&lt;?&gt;</c>, which the
/// snapshot machinery plumbs through arrays of heterogeneous serializers.</para>
/// </summary>
[PublicEvolving]
public abstract class TypeSerializer
{
    private protected TypeSerializer()
    {
    }

    /// <summary>Untyped variant of <see cref="TypeSerializer{T}.SnapshotConfiguration"/>
    /// (see the class PORT NOTE).</summary>
    public abstract TypeSerializerSnapshot UntypedSnapshotConfiguration();

    /// <summary>Untyped variant of <see cref="TypeSerializer{T}.Duplicate"/> (see the class PORT
    /// NOTE).</summary>
    internal abstract TypeSerializer UntypedDuplicate();

    /// <summary>The serializer of the other type, if this one serializes the values of a type as another
    /// type (see <see cref="ConvertingSerializer{T, TSerialized}"/>); otherwise itself.</summary>
    internal virtual TypeSerializer WithoutConversion => this;

    /// <summary>Creates a field of a tuple serializer, which serializes the field at the given
    /// position with this serializer.</summary>
    internal abstract TupleFieldSerializer<TTuple> CreateTupleField<TTuple>(int position)
        where TTuple : Tuple;

    /// <summary>Creates a field of a tuple comparator, which deserializes the field at the given
    /// position of two records with this serializer.</summary>
    internal abstract SerializedFieldPair CreateFieldPair(int position);

    /// <summary>Creates a field of a POJO serializer, which serializes the given field with this
    /// serializer. The field is null if the POJO no longer has it.</summary>
    internal abstract PojoFieldSerializer<TPojo> CreatePojoField<TPojo>(FieldInfo? field)
        where TPojo : class;

    /// <summary>Lets a POJO serializer serialize the objects of a subclass with this
    /// serializer.</summary>
    internal abstract PojoSubclassSerializer<TPojo> CreatePojoSubclass<TPojo>()
        where TPojo : class;

    /// <summary>Creates a field of a row serializer, which serializes the field at the given position with
    /// this serializer.</summary>
    internal abstract RowFieldSerializer CreateRowField(int position);

    /// <summary>Calls a visitor with the type of the values, which the caller does not know.</summary>
    internal abstract TResult Accept<TResult>(ITypeSerializerVisitor<TResult> visitor);
}

/// <summary>
/// This interface describes the methods that are required for a data type to be handled by the
/// Flink runtime. Specifically, this interface contains the serialization and copying methods.
///
/// <para>The methods in this class are not necessarily thread safe. To avoid unpredictable side
/// effects, it is recommended to call <see cref="Duplicate"/> and use one serializer instance
/// per thread.</para>
/// </summary>
/// <typeparam name="T">The data type that the serializer serializes.</typeparam>
[PublicEvolving]
public abstract class TypeSerializer<T> : TypeSerializer
{
    // --------------------------------------------------------------------------------------------
    // General information about the type and the serializer
    // --------------------------------------------------------------------------------------------

    /// <summary>
    /// Gets whether the type is an immutable type.
    /// </summary>
    public abstract bool IsImmutableType { get; }

    /// <summary>
    /// Creates a deep copy of this serializer if it is necessary, i.e. if it is stateful. This
    /// can return itself if the serializer is not stateful.
    ///
    /// <para>We need this because Serializers might be used in several threads. Stateless
    /// serializers are inherently thread-safe while stateful serializers might not be
    /// thread-safe.</para>
    /// </summary>
    public abstract TypeSerializer<T> Duplicate();

    // --------------------------------------------------------------------------------------------
    // Instantiation & Cloning
    // --------------------------------------------------------------------------------------------

    /// <summary>Creates a new instance of the data type.</summary>
    /// <returns>A new instance of the data type.</returns>
    public abstract T CreateInstance();

    /// <summary>
    /// Creates a deep copy of the given element in a new element.
    /// </summary>
    /// <param name="from">The element to copy.</param>
    /// <returns>A deep copy of the element.</returns>
    public abstract T Copy(T from);

    /// <summary>
    /// Creates a copy from the given element. The method makes an attempt to store the copy in
    /// the given reuse element, if the type is mutable. This is, however, not guaranteed.
    /// </summary>
    /// <param name="from">The element to copy.</param>
    /// <param name="reuse">The element to be reused. May or may not be used.</param>
    /// <returns>A deep copy of the element.</returns>
    public abstract T Copy(T from, T reuse);

    // --------------------------------------------------------------------------------------------

    /// <summary>
    /// Gets the length of the data type, if it is a fix length data type.
    /// </summary>
    /// <value>The length of the data type, or <c>-1</c> for variable length data types.</value>
    public abstract int Length { get; }

    // --------------------------------------------------------------------------------------------

    /// <summary>
    /// Serializes the given record to the given target output view.
    /// </summary>
    /// <param name="record">The record to serialize.</param>
    /// <param name="target">The output view to write the serialized data to.</param>
    /// <exception cref="IOException">Thrown, if the serialization encountered an I/O related
    /// error. Typically raised by the output view, which may have an underlying I/O channel that
    /// it writes to.</exception>
    public abstract void Serialize(T record, IDataOutputView target);

    /// <summary>
    /// De-serializes a record from the given source input view.
    /// </summary>
    /// <param name="source">The input view from which to read the data.</param>
    /// <returns>The deserialized element.</returns>
    /// <exception cref="IOException">Thrown, if the de-serialization encountered an I/O related
    /// error. Typically raised by the input view, which may have an underlying I/O channel from
    /// which it reads.</exception>
    public abstract T Deserialize(IDataInputView source);

    /// <summary>
    /// De-serializes a record from the given source input view into the given reuse record
    /// instance if mutable.
    /// </summary>
    /// <param name="reuse">The record instance into which to de-serialize the data.</param>
    /// <param name="source">The input view from which to read the data.</param>
    /// <returns>The deserialized element.</returns>
    public abstract T Deserialize(T reuse, IDataInputView source);

    /// <summary>
    /// Copies exactly one record from the source input view to the target output view. Whether
    /// this operation works on binary data or partially de-serializes the record to determine its
    /// length (such as for records of variable length) is up to the implementer. Binary copies
    /// are typically faster. A copy of a record containing two integer numbers (8 bytes total)
    /// is most efficiently implemented as <c>target.WriteLong(source.ReadLong())</c>.
    /// </summary>
    /// <param name="source">The input view from which to read the record.</param>
    /// <param name="target">The target output view to which to write the record.</param>
    public abstract void Copy(IDataInputView source, IDataOutputView target);

    public abstract override bool Equals(object? obj);

    public abstract override int GetHashCode();

    // --------------------------------------------------------------------------------------------
    // Serializer configuration snapshot for checkpoints/savepoints
    // --------------------------------------------------------------------------------------------

    /// <summary>
    /// Snapshots the configuration of this TypeSerializer. This method is only relevant if the
    /// serializer is used to state stored in checkpoints/savepoints.
    ///
    /// <para>The snapshot of the TypeSerializer is supposed to contain all information that
    /// affects the serialization format of the serializer. The snapshot serves two purposes:
    /// First, to reproduce the serializer when the checkpoint/savepoint is restored, and second,
    /// to check whether the serialization format is compatible with the serializer used in the
    /// restored program.</para>
    /// </summary>
    /// <returns>snapshot of the serializer's current configuration.</returns>
    public abstract TypeSerializerSnapshot<T> SnapshotConfiguration();

    public sealed override TypeSerializerSnapshot UntypedSnapshotConfiguration() =>
        SnapshotConfiguration();

    internal sealed override TypeSerializer UntypedDuplicate() => Duplicate();

    internal sealed override TupleFieldSerializer<TTuple> CreateTupleField<TTuple>(int position) =>
        new TupleFieldSerializer<TTuple, T>(position, this);

    internal sealed override SerializedFieldPair CreateFieldPair(int position) =>
        new SerializedFieldPair<T>(position, this);

    internal sealed override PojoFieldSerializer<TPojo> CreatePojoField<TPojo>(FieldInfo? field) =>
        new PojoFieldSerializer<TPojo, T>(field, this);

    internal sealed override PojoSubclassSerializer<TPojo> CreatePojoSubclass<TPojo>() =>
        new PojoSubclassSerializer<TPojo, T>(this);

    internal sealed override RowFieldSerializer CreateRowField(int position) =>
        new RowFieldSerializer<T>(position, this);

    internal sealed override TResult Accept<TResult>(ITypeSerializerVisitor<TResult> visitor) =>
        visitor.Visit(this);
}
