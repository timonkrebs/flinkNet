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
/// Serializer for <see cref="Row"/>.
///
/// <para>It uses the following serialization format:</para>
///
/// <code>
///     |bitmask|field|field|....
/// </code>
///
/// <para>The bitmask serves as a header that consists of <see cref="RowKindOffset"/> bits for encoding the
/// <see cref="RowKind"/> and n bits for whether a field is null. For backwards compatibility, those bits
/// can be ignored if serializer runs in legacy mode:</para>
///
/// <code>
///     bitmask with row kind:  |RK RK F1 F2 ... FN|
///     bitmask in legacy mode: |F1 F2 ... FN|
/// </code>
///
/// <para>Field names are an optional part of this serializer. They allow to use rows in named-based field
/// mode. However, the support for name-based rows is limited. Usually, name-based mode should not be used
/// in state but only for in-flight data. For now, names are not part of serializer snapshot or
/// equals/hashCode (similar to <see cref="RowTypeInfo"/>).</para>
/// </summary>
[Internal]
public sealed class RowSerializer : TypeSerializer<Row>
{
    /// <summary>The number of bits for the row kind.</summary>
    public const int RowKindOffset = 2;

    private readonly bool _supportsRowKind;

    private readonly RowFieldSerializer[] _fields;

    private readonly Dictionary<string, int>? _positionByName;

    /// <param name="fieldSerializers">The serializers of the fields.</param>
    /// <param name="positionByName">The position of each field name, or null if the serializer should not
    /// support name-based rows.</param>
    /// <param name="supportsRowKind">Whether the kinds of the rows are serialized. If not, every
    /// deserialized row is an <see cref="RowKind.Insert"/>.</param>
    public RowSerializer(
        TypeSerializer[] fieldSerializers,
        Dictionary<string, int>? positionByName = null,
        bool supportsRowKind = true)
        : this(
            fieldSerializers.Select((serializer, pos) => serializer.CreateRowField(pos)).ToArray(),
            positionByName,
            supportsRowKind)
    {
    }

    private RowSerializer(
        RowFieldSerializer[] fields, Dictionary<string, int>? positionByName, bool supportsRowKind)
    {
        _fields = fields;
        _positionByName = positionByName;
        _supportsRowKind = supportsRowKind;
        FieldSerializers = Array.ConvertAll(fields, field => field.Serializer);
    }

    private TypeSerializer[] FieldSerializers { get; }

    /// <summary>The number of fields.</summary>
    public int Arity => _fields.Length;

    public override bool IsImmutableType => false;

    public override TypeSerializer<Row> Duplicate()
    {
        RowFieldSerializer[] duplicateFields = Array.ConvertAll(_fields, field => field.Duplicate());

        // if no field serializer is stateful, this one is not either
        return duplicateFields.SequenceEqual(_fields)
            ? this
            : new RowSerializer(duplicateFields, _positionByName, _supportsRowKind);
    }

    public override Row CreateInstance() => CreateInstance(RowKind.Insert);

    private Row CreateInstance(RowKind kind) =>
        RowUtils.CreateRowWithNamedPositions(kind, new object?[_fields.Length], _positionByName);

    public override Row Copy(Row from)
    {
        ArgumentNullException.ThrowIfNull(from);
        if (from.GetFieldNames(false) is { } fieldNames)
        {
            return CopyNameBased(from, fieldNames);
        }

        CheckArity("from", from);
        Row copy = CreateInstance(from.Kind);
        for (int i = 0; i < _fields.Length; i++)
        {
            if (from.GetField(i) is { } value)
            {
                copy.SetField(i, _fields[i].Copy(value));
            }
        }
        return copy;
    }

    private Row CopyNameBased(Row from, IReadOnlyCollection<string> fieldNames)
    {
        Row copy = Row.WithNames(from.Kind);
        foreach (string fieldName in fieldNames)
        {
            RowFieldSerializer field = _fields[GetPositionByName(fieldName)];
            copy.SetField(fieldName, from.GetField(fieldName) is { } value ? field.Copy(value) : null);
        }
        return copy;
    }

    /// <inheritdoc/>
    /// <remarks>
    /// PORT NOTE: only a row with positions is reused. Java clears a name-based one before it copies the
    /// fields, so that there are no values to reuse. Its copy also lacks the fields that are null, and is
    /// empty if both rows are the same.
    /// </remarks>
    public override Row Copy(Row from, Row reuse)
    {
        ArgumentNullException.ThrowIfNull(from);
        if (reuse is null || from.GetFieldNames(false) is not null || reuse.GetFieldNames(false) is not null)
        {
            // cannot reuse, do a non-reuse copy
            return Copy(from);
        }

        CheckArity("from", from);
        CheckArity("reuse", reuse);
        reuse.Kind = from.Kind;
        for (int i = 0; i < _fields.Length; i++)
        {
            reuse.SetField(
                i, from.GetField(i) is { } value ? _fields[i].Copy(value, reuse.GetField(i)) : null);
        }
        return reuse;
    }

    public override int Length => -1;

    public override void Serialize(Row record, IDataOutputView target)
    {
        ArgumentNullException.ThrowIfNull(record);
        if (record.GetFieldNames(false) is { } fieldNames)
        {
            record = ToPositions(record, fieldNames);
        }
        CheckArity("record", record);

        // write bitmask
        int maskLength = MaskLength;
        Span<bool> mask =
            maskLength <= MaskUtils.MaxLengthOnStack ? stackalloc bool[maskLength] : new bool[maskLength];
        if (_supportsRowKind)
        {
            int kind = record.Kind.ToByteValue();
            mask[0] = (kind & 0x01) != 0;
            mask[1] = (kind & 0x02) != 0;
        }
        Span<bool> nullMask = GetNullMask(mask);
        for (int i = 0; i < nullMask.Length; i++)
        {
            nullMask[i] = record.GetField(i) is null;
        }
        MaskUtils.WriteMask(mask, target);

        // serialize non-null fields
        for (int i = 0; i < _fields.Length; i++)
        {
            if (record.GetField(i) is { } value)
            {
                _fields[i].Serialize(value, target);
            }
        }
    }

    private Row ToPositions(Row record, IReadOnlyCollection<string> fieldNames)
    {
        Row row = CreateInstance(record.Kind);
        foreach (string fieldName in fieldNames)
        {
            row.SetField(GetPositionByName(fieldName), record.GetField(fieldName));
        }
        return row;
    }

    public override Row Deserialize(IDataInputView source) => DeserializeInto(CreateInstance(), source);

    public override Row Deserialize(Row reuse, IDataInputView source)
    {
        // reuse uses name-based field mode, do a non-reuse deserialize
        if (reuse is null || reuse.GetFieldNames(false) is not null)
        {
            return Deserialize(source);
        }
        CheckArity("reuse", reuse);
        return DeserializeInto(reuse, source);
    }

    private Row DeserializeInto(Row row, IDataInputView source)
    {
        // read bitmask
        int maskLength = MaskLength;
        Span<bool> mask =
            maskLength <= MaskUtils.MaxLengthOnStack ? stackalloc bool[maskLength] : new bool[maskLength];
        MaskUtils.ReadIntoMask(source, mask);

        // PORT NOTE: without a row kind in the data, Java leaves that of a reused row as it is
        row.Kind = _supportsRowKind
            ? (RowKind)((mask[0] ? 0x01 : 0x00) + (mask[1] ? 0x02 : 0x00))
            : RowKind.Insert;

        // deserialize fields
        Span<bool> nullMask = GetNullMask(mask);
        for (int i = 0; i < _fields.Length; i++)
        {
            row.SetField(i, nullMask[i] ? null : _fields[i].Deserialize(row.GetField(i), source));
        }
        return row;
    }

    public override void Copy(IDataInputView source, IDataOutputView target)
    {
        // copy bitmask
        int maskLength = MaskLength;
        Span<bool> mask =
            maskLength <= MaskUtils.MaxLengthOnStack ? stackalloc bool[maskLength] : new bool[maskLength];
        MaskUtils.ReadIntoAndCopyMask(source, target, mask);

        // copy non-null fields
        Span<bool> nullMask = GetNullMask(mask);
        for (int i = 0; i < _fields.Length; i++)
        {
            if (!nullMask[i])
            {
                _fields[i].Copy(source, target);
            }
        }
    }

    public override bool Equals(object? obj) =>
        ReferenceEquals(this, obj)
            || (obj is RowSerializer other
                && _supportsRowKind == other._supportsRowKind
                && FieldSerializers.SequenceEqual(other.FieldSerializers));

    public override int GetHashCode()
    {
        var hash = default(HashCode);
        hash.Add(_supportsRowKind);
        foreach (TypeSerializer fieldSerializer in FieldSerializers)
        {
            hash.Add(fieldSerializer);
        }
        return hash.ToHashCode();
    }

    // --------------------------------------------------------------------------------------------

    private int MaskLength => (_supportsRowKind ? RowKindOffset : 0) + _fields.Length;

    /// <summary>The part of the bitmask that tells whether a field is null.</summary>
    private Span<bool> GetNullMask(Span<bool> mask) => mask[^_fields.Length..];

    private void CheckArity(string name, Row row)
    {
        if (row.Arity != _fields.Length)
        {
            throw new ArgumentException(
                $"Row arity of {name} ({row.Arity}) does not match this serializer's field length "
                    + $"({_fields.Length}).");
        }
    }

    private int GetPositionByName(string fieldName)
    {
        if (_positionByName is null)
        {
            throw new ArgumentException("Serializer does not support named field positions.");
        }
        return _positionByName.TryGetValue(fieldName, out int pos)
            ? pos
            : throw new ArgumentException(RowUtils.UnknownFieldName(fieldName, _positionByName));
    }

    // --------------------------------------------------------------------------------------------
    // Serializer configuration snapshoting & compatibility
    // --------------------------------------------------------------------------------------------

    public override TypeSerializerSnapshot<Row> SnapshotConfiguration() => new RowSerializerSnapshot(this);

    /// <summary>A <see cref="TypeSerializerSnapshot{T}"/> for RowSerializer.</summary>
    public sealed class RowSerializerSnapshot : CompositeTypeSerializerSnapshot<Row, RowSerializer>
    {
        private const int SnapshotVersion = 4;

        private const int FirstVersionWithRowKind = 3;

        private readonly Dictionary<string, int>? _positionByName;

        private bool _supportsRowKind = true;

        /// <summary>Constructor for read instantiation.</summary>
        public RowSerializerSnapshot()
        {
        }

        internal RowSerializerSnapshot(RowSerializer serializerInstance)
            : base(serializerInstance)
        {
            _positionByName = serializerInstance._positionByName;
            _supportsRowKind = serializerInstance._supportsRowKind;
        }

        protected override int CurrentOuterSnapshotVersion => SnapshotVersion;

        protected override void ReadOuterSnapshot(int readOuterSnapshotVersion, IDataInputView input)
        {
            if (readOuterSnapshotVersion < FirstVersionWithRowKind)
            {
                _supportsRowKind = false;
            }
            else if (readOuterSnapshotVersion == FirstVersionWithRowKind)
            {
                _supportsRowKind = true;
            }
            else
            {
                _supportsRowKind = input.ReadBoolean();
            }
        }

        protected override void WriteOuterSnapshot(IDataOutputView output) =>
            output.WriteBoolean(_supportsRowKind);

        protected override OuterSchemaCompatibility ResolveOuterSchemaCompatibility(
            TypeSerializerSnapshot<Row> oldSerializerSnapshot)
        {
            if (oldSerializerSnapshot is not RowSerializerSnapshot oldRowSerializerSnapshot)
            {
                return OuterSchemaCompatibility.Incompatible;
            }
            return _supportsRowKind == oldRowSerializerSnapshot._supportsRowKind
                ? OuterSchemaCompatibility.CompatibleAsIs
                : OuterSchemaCompatibility.CompatibleAfterMigration;
        }

        protected override TypeSerializer[] GetNestedSerializers(RowSerializer outerSerializer) =>
            outerSerializer.FieldSerializers;

        /// <inheritdoc/>
        /// <remarks>
        /// PORT NOTE: a snapshot that was not read but taken from a serializer still knows its field names,
        /// and so does the serializer that it creates. In Java, that serializer has no names. If a field
        /// serializer had to be reconfigured for restored state, a program could then no longer access the
        /// fields by name.
        /// </remarks>
        protected override RowSerializer CreateOuterSerializerWithNestedSerializers(
            TypeSerializer[] nestedSerializers) =>
            new(nestedSerializers, _positionByName, _supportsRowKind);
    }
}
