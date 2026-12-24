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

using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Memory;

namespace FlinkNet.Api.TypeUtils.Runtime;

/// <summary>
/// Serializer wrapper to add support of <c>null</c> value serialization.
///
/// <para>If the target serializer does not support <c>null</c> values of its type, you can use this
/// class to wrap this serializer, see <see cref="NullableSerializer.Wrap"/>. This is a generic treatment
/// of <c>null</c> value serialization which comes with the cost of additional byte in the final
/// serialized value. The <c>NullableSerializer</c> will intercept <c>null</c> value serialization case
/// and prepend the target serialized value with a boolean flag marking whether it is <c>null</c> or
/// not.</para>
///
/// <para>PORT NOTE: a non-nullable value type (e.g. <c>int</c> where Java has <c>Integer</c>) cannot be
/// null, so reading a null fails instead of fabricating <c>default(T)</c>. The flag is written
/// nevertheless, since it is a part of the format.</para>
/// </summary>
/// <typeparam name="T">type to serialize</typeparam>
public sealed class NullableSerializer<T> : TypeSerializer<T>
{
    private readonly TypeSerializer<T> _originalSerializer;

    private readonly byte[] _padding;

    internal NullableSerializer(TypeSerializer<T> originalSerializer, bool padNullValueIfFixedLen)
        : this(originalSerializer, padNullValueIfFixedLen ? Math.Max(originalSerializer.Length, 0) : 0)
    {
    }

    private NullableSerializer(TypeSerializer<T> originalSerializer, int nullPaddingLength)
    {
        _originalSerializer = originalSerializer;
        _padding = nullPaddingLength == 0 ? [] : new byte[nullPaddingLength];
    }

    public override bool IsImmutableType => _originalSerializer.IsImmutableType;

    public override TypeSerializer<T> Duplicate()
    {
        TypeSerializer<T> duplicateOriginalSerializer = _originalSerializer.Duplicate();
        return ReferenceEquals(duplicateOriginalSerializer, _originalSerializer)
            ? this
            : new NullableSerializer<T>(duplicateOriginalSerializer, _padding.Length);
    }

    public override T CreateInstance() => _originalSerializer.CreateInstance();

    public override T Copy(T from) => from is null ? from : _originalSerializer.Copy(from);

    public override T Copy(T from, T reuse) =>
        from is null || reuse is null ? Copy(from) : _originalSerializer.Copy(from, reuse);

    /// <summary>The length is only fixed if null values are padded.</summary>
    public override int Length => _padding.Length > 0 ? 1 + _padding.Length : -1;

    public override void Serialize(T record, IDataOutputView target)
    {
        if (record is null)
        {
            target.WriteBoolean(true);
            target.Write(_padding);
        }
        else
        {
            target.WriteBoolean(false);
            _originalSerializer.Serialize(record, target);
        }
    }

    /// <inheritdoc/>
    /// <exception cref="IOException">If the value is null, but <typeparamref name="T"/> is a non-nullable
    /// value type.</exception>
    public override T Deserialize(IDataInputView source) =>
        DeserializeNull(source) ? GetNull() : _originalSerializer.Deserialize(source);

    /// <inheritdoc/>
    /// <exception cref="IOException">If the value is null, but <typeparamref name="T"/> is a non-nullable
    /// value type.</exception>
    public override T Deserialize(T reuse, IDataInputView source)
    {
        if (DeserializeNull(source))
        {
            return GetNull();
        }
        return reuse is null
            ? _originalSerializer.Deserialize(source)
            : _originalSerializer.Deserialize(reuse, source);
    }

    private bool DeserializeNull(IDataInputView source)
    {
        bool isNull = source.ReadBoolean();
        if (isNull)
        {
            source.SkipBytesToRead(_padding.Length);
        }
        return isNull;
    }

    private static T GetNull() =>
        default(T) is null
            ? default!
            : throw new IOException(
                "The serialized value is null, which the non-nullable value type " + typeof(T)
                    + " cannot represent; use a nullable value type instead.");

    public override void Copy(IDataInputView source, IDataOutputView target)
    {
        bool isNull = DeserializeNull(source);
        target.WriteBoolean(isNull);
        if (isNull)
        {
            target.Write(_padding);
        }
        else
        {
            _originalSerializer.Copy(source, target);
        }
    }

    // --------------------------------------------------------------------------------------------

    public override bool Equals(object? obj) =>
        obj is NullableSerializer<T> other && _originalSerializer.Equals(other._originalSerializer);

    public override int GetHashCode() => _originalSerializer.GetHashCode();

    public override TypeSerializerSnapshot<T> SnapshotConfiguration() => new NullableSerializerSnapshot(this);

    /// <summary>
    /// Snapshot for serializers of nullable types, containing the snapshot of its original serializer.
    /// </summary>
    public sealed class NullableSerializerSnapshot
        : CompositeTypeSerializerSnapshot<T, NullableSerializer<T>>
    {
        private const int SnapshotVersion = 2;

        private int _nullPaddingLength;

        /// <summary>Constructor for read instantiation.</summary>
        public NullableSerializerSnapshot()
        {
        }

        /// <summary>Constructor to create the snapshot for writing.</summary>
        public NullableSerializerSnapshot(NullableSerializer<T> serializerInstance)
            : base(serializerInstance) =>
            _nullPaddingLength = serializerInstance._padding.Length;

        protected override int CurrentOuterSnapshotVersion => SnapshotVersion;

        protected override TypeSerializer[] GetNestedSerializers(NullableSerializer<T> outerSerializer) =>
            [outerSerializer._originalSerializer];

        protected override NullableSerializer<T> CreateOuterSerializerWithNestedSerializers(
            TypeSerializer[] nestedSerializers) =>
            new((TypeSerializer<T>)nestedSerializers[0], _nullPaddingLength);

        protected override void WriteOuterSnapshot(IDataOutputView output) =>
            output.WriteInt(_nullPaddingLength);

        protected override void ReadOuterSnapshot(int readOuterSnapshotVersion, IDataInputView input) =>
            _nullPaddingLength = input.ReadInt();

        protected override OuterSchemaCompatibility ResolveOuterSchemaCompatibility(
            TypeSerializerSnapshot<T> oldSerializerSnapshot) =>
            oldSerializerSnapshot is NullableSerializerSnapshot oldSnapshot
                && _nullPaddingLength == oldSnapshot._nullPaddingLength
                    ? OuterSchemaCompatibility.CompatibleAsIs
                    : OuterSchemaCompatibility.Incompatible;
    }
}

/// <summary>Wraps serializers with a <see cref="NullableSerializer{T}"/>.</summary>
public static class NullableSerializer
{
    /// <summary>
    /// This method tries to serialize <c>null</c> value with the <paramref name="originalSerializer"/>
    /// and wraps it in case of an exception, otherwise it returns the
    /// <paramref name="originalSerializer"/>.
    /// </summary>
    /// <param name="originalSerializer">serializer to wrap and add <c>null</c> support</param>
    /// <param name="padNullValueIfFixedLen">pad null value to preserve the fixed length of original
    /// serializer</param>
    /// <returns>serializer which supports <c>null</c> values</returns>
    public static TypeSerializer<T> WrapIfNullIsNotSupported<T>(
        TypeSerializer<T> originalSerializer, bool padNullValueIfFixedLen) =>
        CheckIfNullSupported(originalSerializer)
            ? originalSerializer
            : Wrap(originalSerializer, padNullValueIfFixedLen);

    /// <summary>
    /// This method checks if <paramref name="serializer"/> supports <c>null</c> value. That of a
    /// non-nullable value type never does.
    /// </summary>
    /// <param name="serializer">serializer to check</param>
    /// <exception cref="ArgumentException">If the serializer writes null, but then does not handle it
    /// correctly.</exception>
    public static bool CheckIfNullSupported<T>(TypeSerializer<T> serializer)
    {
        ArgumentNullException.ThrowIfNull(serializer);
        if (default(T) is not null)
        {
            return false;
        }

        T nullValue = default!;
        var output = new DataOutputSerializer(Math.Max(serializer.Length, 1));
        try
        {
            serializer.Serialize(nullValue, output);
        }
        catch (Exception)
        {
            return false;
        }
        if (serializer.Length >= 0 && serializer.Length != output.Length)
        {
            throw new ArgumentException(
                "The serialized form of the null value should have the same length as any other if the length"
                    + " is fixed in the serializer");
        }
        if (serializer.Deserialize(new DataInputDeserializer(output.GetCopyOfBuffer())) is not null)
        {
            throw new ArgumentException(
                $"Serializer {serializer.GetType()} does not deserialize just serialized null value as null");
        }
        if (serializer.Copy(nullValue) is not null)
        {
            throw new ArgumentException(
                $"Serializer {serializer.GetType()} has to be able properly copy null value if it can"
                    + " serialize it");
        }
        return true;
    }

    /// <summary>
    /// This method wraps the <paramref name="originalSerializer"/> with the
    /// <see cref="NullableSerializer{T}"/> if not already wrapped.
    /// </summary>
    /// <param name="originalSerializer">serializer to wrap and add <c>null</c> support</param>
    /// <param name="padNullValueIfFixedLen">pad null value to preserve the fixed length of original
    /// serializer</param>
    /// <returns>wrapped serializer which supports <c>null</c> values</returns>
    public static TypeSerializer<T> Wrap<T>(
        TypeSerializer<T> originalSerializer, bool padNullValueIfFixedLen)
    {
        ArgumentNullException.ThrowIfNull(originalSerializer);

        // a list in a list can already be null, but it can have to be converted from a List<T>
        Type serializerType = originalSerializer.WithoutConversion.GetType();
        return serializerType.IsGenericType
            && serializerType.GetGenericTypeDefinition() == typeof(NullableSerializer<>)
                ? originalSerializer
                : new NullableSerializer<T>(originalSerializer, padNullValueIfFixedLen);
    }
}
