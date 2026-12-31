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

using System.Globalization;
using FlinkNet.Annotations;
using FlinkNet.Util;

namespace FlinkNet.Types;

/// <summary>
/// A row is a fixed-length, null-aware composite type for storing multiple values in a deterministic
/// field order. Every field can be null regardless of the field's type. The type of row fields cannot be
/// automatically inferred; therefore, it is required to provide type information whenever a row is
/// produced.
///
/// <para>The main purpose of rows is to bridge between Flink's Table and SQL ecosystem and other APIs.
/// Therefore, a row does not only consist of a schema part (containing the fields) but also attaches a
/// <see cref="RowKind"/> for encoding a change in a changelog. Thus, a row can be considered as an entry in
/// a changelog. For example, in regular batch scenarios, a changelog would consist of a bounded stream of
/// <see cref="RowKind.Insert"/> rows. The row kind is kept separate from the fields and can be accessed by
/// using <see cref="Kind"/>.</para>
///
/// <para>Fields of a row can be accessed either position-based or name-based. An implementer can decide in
/// which field mode a row should operate during creation. Rows that were produced by the framework support
/// a hybrid of both field modes (i.e. named positions).</para>
///
/// <para><b>Position-based field mode:</b> <see cref="WithPositions(int)"/> creates a fixed-length row. The
/// fields can be accessed by position (zero-based) using <see cref="GetField(int)"/> and
/// <see cref="SetField(int, object?)"/>. Every field is initialized with <c>null</c> by default.</para>
///
/// <para><b>Name-based field mode:</b> <see cref="WithNames()"/> creates a variable-length row. The fields
/// can be accessed by name using <see cref="GetField(string)"/> and
/// <see cref="SetField(string, object?)"/>. Every field is initialized during the first call to
/// <see cref="SetField(string, object?)"/> for the given name. However, the framework will initialize
/// missing fields with <c>null</c> and reorder all fields once more type information is available during
/// serialization or input conversion. Thus, even name-based rows eventually become fixed-length composite
/// types with a deterministic field order. Name-based rows perform worse than position-based rows but
/// simplify row creation and code readability.</para>
///
/// <para><b>Hybrid / named-position field mode:</b> rows that were produced by the framework (after
/// deserialization or output conversion) are fixed-length rows with a deterministic field order that can
/// map static field names to field positions. Thus, fields can be accessed both via
/// <see cref="GetField(int)"/> and <see cref="GetField(string)"/>. Both <see cref="SetField(int, object?)"/>
/// and <see cref="SetField(string, object?)"/> are supported for existing fields. However, adding new field
/// names via <see cref="SetField(string, object?)"/> is not allowed. A hybrid row's
/// <see cref="Equals(object?)"/> supports comparing to all kinds of rows. A hybrid row's
/// <see cref="GetHashCode"/> is only valid for position-based rows.</para>
///
/// <para>The <see cref="Equals(object?)"/> and <see cref="GetHashCode"/> methods of this class support all
/// external conversion classes of the table ecosystem.</para>
///
/// <para>PORT NOTE: a name-based row lists its fields in the order in which they were set. Java's order
/// depends on the hash codes of the names.</para>
/// </summary>
[PublicEvolving]
public sealed class Row
{
    /// <summary>Fields organized by position. Either this or <see cref="_fieldByName"/> is set.</summary>
    private readonly object?[]? _fieldByPosition;

    /// <summary>Fields organized by name. Either this or <see cref="_fieldByPosition"/> is set.</summary>
    private readonly Dictionary<string, object?>? _fieldByName;

    /// <summary>Mapping from field names to positions. Requires <see cref="_fieldByPosition"/>
    /// semantics.</summary>
    private readonly Dictionary<string, int>? _positionByName;

    /// <summary>The kind of change a row describes in a changelog.</summary>
    private RowKind _kind;

    internal Row(RowKind kind, object?[] fieldByPosition, Dictionary<string, int>? positionByName)
    {
        Kind = kind;
        _fieldByPosition = fieldByPosition;
        _positionByName = positionByName;
    }

    private Row(RowKind kind, Dictionary<string, object?> fieldByName)
    {
        Kind = kind;
        _fieldByName = fieldByName;
    }

    /// <summary>
    /// Creates a fixed-length row in position-based field mode.
    ///
    /// <para>The semantics are equivalent to <see cref="WithPositions(RowKind, int)"/>. This constructor
    /// exists for backwards compatibility.</para>
    /// </summary>
    /// <param name="kind">kind of change a row describes in a changelog</param>
    /// <param name="arity">the number of fields in the row</param>
    public Row(RowKind kind, int arity)
        : this(kind, new object?[arity], positionByName: null)
    {
    }

    /// <summary>
    /// Creates a fixed-length row in position-based field mode.
    ///
    /// <para>The semantics are equivalent to <see cref="WithPositions(int)"/>. This constructor exists for
    /// backwards compatibility.</para>
    /// </summary>
    /// <param name="arity">the number of fields in the row</param>
    public Row(int arity)
        : this(RowKind.Insert, arity)
    {
    }

    /// <summary>
    /// Creates a fixed-length row in position-based field mode.
    ///
    /// <para>Fields can be accessed by position via <see cref="SetField(int, object?)"/> and
    /// <see cref="GetField(int)"/>.</para>
    ///
    /// <para>See the class documentation of <see cref="Row"/> for more information.</para>
    /// </summary>
    /// <param name="kind">kind of change a row describes in a changelog</param>
    /// <param name="arity">the number of fields in the row</param>
    /// <returns>a new row instance</returns>
    public static Row WithPositions(RowKind kind, int arity) => new(kind, arity);

    /// <summary>
    /// Creates a fixed-length row in position-based field mode.
    ///
    /// <para>Fields can be accessed by position via <see cref="SetField(int, object?)"/> and
    /// <see cref="GetField(int)"/>.</para>
    ///
    /// <para>By default, a row describes an <see cref="RowKind.Insert"/> change.</para>
    ///
    /// <para>See the class documentation of <see cref="Row"/> for more information.</para>
    /// </summary>
    /// <param name="arity">the number of fields in the row</param>
    /// <returns>a new row instance</returns>
    public static Row WithPositions(int arity) => WithPositions(RowKind.Insert, arity);

    /// <summary>
    /// Creates a variable-length row in name-based field mode.
    ///
    /// <para>Fields can be accessed by name via <see cref="SetField(string, object?)"/> and
    /// <see cref="GetField(string)"/>.</para>
    ///
    /// <para>See the class documentation of <see cref="Row"/> for more information.</para>
    /// </summary>
    /// <param name="kind">kind of change a row describes in a changelog</param>
    /// <returns>a new row instance</returns>
    public static Row WithNames(RowKind kind) => new(kind, new Dictionary<string, object?>());

    /// <summary>
    /// Creates a variable-length row in name-based field mode.
    ///
    /// <para>Fields can be accessed by name via <see cref="SetField(string, object?)"/> and
    /// <see cref="GetField(string)"/>.</para>
    ///
    /// <para>By default, a row describes an <see cref="RowKind.Insert"/> change.</para>
    ///
    /// <para>See the class documentation of <see cref="Row"/> for more information.</para>
    /// </summary>
    /// <returns>a new row instance</returns>
    public static Row WithNames() => WithNames(RowKind.Insert);

    /// <summary>
    /// The kind of change that this row describes in a changelog.
    ///
    /// <para>By default, a row describes an <see cref="RowKind.Insert"/> change.</para>
    /// </summary>
    public RowKind Kind
    {
        get => _kind;
        set => _kind = value is >= RowKind.Insert and <= RowKind.Delete
            ? value
            : throw new ArgumentOutOfRangeException(nameof(value), value, "Unknown row kind.");
    }

    /// <summary>
    /// The number of fields in the row.
    ///
    /// <para>Note: The row kind is kept separate from the fields and is not included in this
    /// number.</para>
    /// </summary>
    public int Arity => _fieldByPosition?.Length ?? _fieldByName!.Count;

    /// <summary>
    /// The field's content at the specified field position, see <see cref="GetField(int)"/> and
    /// <see cref="SetField(int, object?)"/>.
    ///
    /// <para>PORT NOTE: Java has no counterpart for the indexers.</para>
    /// </summary>
    /// <param name="pos">the position of the field, 0-based</param>
    public object? this[int pos]
    {
        get => GetField(pos);
        set => SetField(pos, value);
    }

    /// <summary>The field's content using the specified field name, see <see cref="GetField(string)"/> and
    /// <see cref="SetField(string, object?)"/>.</summary>
    /// <param name="name">the name of the field</param>
    public object? this[string name]
    {
        get => GetField(name);
        set => SetField(name, value);
    }

    /// <summary>
    /// Returns the field's content at the specified field position.
    ///
    /// <para>Note: The row must operate in position-based field mode.</para>
    /// </summary>
    /// <param name="pos">the position of the field, 0-based</param>
    /// <returns>the field's content at the specified position</returns>
    /// <exception cref="ArgumentException">If the row operates in name-based field mode.</exception>
    /// <exception cref="IndexOutOfRangeException">If the row has no such position.</exception>
    public object? GetField(int pos) => FieldsByPosition[pos];

    /// <summary>
    /// Returns the field's content at the specified field position.
    ///
    /// <para>Note: The row must operate in position-based field mode.</para>
    ///
    /// <para>This method avoids a lot of manual casting in the user implementation.</para>
    ///
    /// <para>PORT NOTE: if the field can be null, <typeparamref name="T"/> has to be nullable, for example
    /// <c>int?</c>.</para>
    /// </summary>
    /// <param name="pos">the position of the field, 0-based</param>
    /// <returns>the field's content at the specified position</returns>
    /// <exception cref="InvalidCastException">If the field has another type, or if it is null and
    /// <typeparamref name="T"/> is a non-nullable value type.</exception>
    public T GetFieldAs<T>(int pos) =>
        TryCast(GetField(pos), out T value)
            ? value
            : throw WrongType<T>("at position " + pos.ToString(CultureInfo.InvariantCulture), GetField(pos));

    /// <summary>
    /// Returns the field's content using the specified field name.
    ///
    /// <para>Note: The row must operate in name-based field mode.</para>
    /// </summary>
    /// <param name="name">the name of the field</param>
    /// <returns>the field's content or null if not set previously</returns>
    /// <exception cref="ArgumentException">If the row operates in position-based field mode, or if its
    /// positions do not have this name.</exception>
    public object? GetField(string name)
    {
        if (_fieldByName is not null)
        {
            return _fieldByName.GetValueOrDefault(name);
        }
        return PositionsByName.TryGetValue(name, out int pos)
            ? _fieldByPosition![pos]
            : throw new ArgumentException($"Unknown field name '{name}' for mapping to a position.");
    }

    /// <summary>
    /// Returns the field's content using the specified field name.
    ///
    /// <para>Note: The row must operate in name-based field mode.</para>
    ///
    /// <para>This method avoids a lot of manual casting in the user implementation.</para>
    ///
    /// <para>PORT NOTE: if the field can be null, <typeparamref name="T"/> has to be nullable, for example
    /// <c>int?</c>.</para>
    /// </summary>
    /// <param name="name">the name of the field, set previously</param>
    /// <returns>the field's content</returns>
    /// <exception cref="InvalidCastException">If the field has another type, or if it is null and
    /// <typeparamref name="T"/> is a non-nullable value type.</exception>
    public T GetFieldAs<T>(string name) =>
        TryCast(GetField(name), out T value) ? value : throw WrongType<T>($"'{name}'", GetField(name));

    /// <summary>
    /// Sets the field's content at the specified position.
    ///
    /// <para>Note: The row must operate in position-based field mode.</para>
    /// </summary>
    /// <param name="pos">the position of the field, 0-based</param>
    /// <param name="value">the value to be assigned to the field at the specified position</param>
    /// <exception cref="ArgumentException">If the row operates in name-based field mode.</exception>
    /// <exception cref="IndexOutOfRangeException">If the row has no such position.</exception>
    public void SetField(int pos, object? value) => FieldsByPosition[pos] = value;

    /// <summary>
    /// Sets the field's content using the specified field name.
    ///
    /// <para>Note: The row must operate in name-based field mode.</para>
    /// </summary>
    /// <param name="name">the name of the field</param>
    /// <param name="value">the value to be assigned to the field</param>
    /// <exception cref="ArgumentException">If the row operates in position-based field mode, or if its
    /// positions do not have this name.</exception>
    public void SetField(string name, object? value)
    {
        if (_fieldByName is not null)
        {
            _fieldByName[name] = value;
        }
        else if (PositionsByName.TryGetValue(name, out int pos))
        {
            _fieldByPosition![pos] = value;
        }
        else
        {
            throw new ArgumentException(RowUtils.UnknownFieldName(name, _positionByName!));
        }
    }

    private object?[] FieldsByPosition =>
        _fieldByPosition
            ?? throw new ArgumentException(
                "Accessing a field by position is not supported in name-based field mode.");

    private Dictionary<string, int> PositionsByName =>
        _positionByName
            ?? throw new ArgumentException(
                "Accessing a field by name is not supported in position-based field mode.");

    private static bool TryCast<T>(object? field, out T value)
    {
        bool isT = field is T || (field is null && default(T) is null);
        value = isT ? (T)field! : default!;
        return isT;
    }

    private static InvalidCastException WrongType<T>(string field, object? value) =>
        new(value is null
            ? $"The field {field} is null, which the non-nullable value type {typeof(T)} cannot represent; "
                + "use a nullable value type instead."
            : $"The field {field} is of type {value.GetType()}, not {typeof(T)}.");

    /// <summary>
    /// Returns the set of field names if this row operates in name-based field mode, otherwise null.
    ///
    /// <para>This method is a helper method for serializers and converters but can also be useful for other
    /// row transformations.</para>
    /// </summary>
    /// <param name="includeNamedPositions">whether or not to include named positions when this row operates
    /// in a hybrid field mode</param>
    public IReadOnlyCollection<string>? GetFieldNames(bool includeNamedPositions) =>
        _fieldByName is not null ? _fieldByName.Keys
            : includeNamedPositions ? _positionByName?.Keys
            : null;

    /// <summary>Clears all fields of this row.</summary>
    public void Clear()
    {
        if (_fieldByPosition is not null)
        {
            Array.Clear(_fieldByPosition);
        }
        else
        {
            _fieldByName!.Clear();
        }
    }

    public override string ToString() =>
        _kind.ShortString() + JavaPrimitives.DeepToString((object?)_fieldByPosition ?? _fieldByName);

    /// <summary>
    /// Compares the kinds and the fields of two rows with proper (nested) equality semantics, so the
    /// contents of arrays, lists and dictionaries count.
    ///
    /// <para>If both rows have positions, their names do not matter. A row that only has positions never
    /// equals one that only has names.</para>
    /// </summary>
    public override bool Equals(object? obj) =>
        EqualsWith(obj as Row, JavaEqualityComparer<object?>.Default);

    /// <summary>Does the same as <see cref="Equals(object?)"/>, but compares the values in the fields with
    /// the given comparer.</summary>
    internal bool EqualsWith(Row? other, IEqualityComparer<object?> comparer)
    {
        if (ReferenceEquals(this, other))
        {
            return true;
        }
        if (other is null || _kind != other._kind)
        {
            return false;
        }
        if (_fieldByPosition is not null && other._fieldByPosition is not null)
        {
            return RowUtils.DeepEquals(_fieldByPosition, other._fieldByPosition, comparer);
        }
        if (_fieldByName is not null && other._fieldByName is not null)
        {
            return RowUtils.DeepEquals(_fieldByName, other._fieldByName, comparer);
        }
        return _fieldByName is null
            ? EqualsNamedFields(_fieldByPosition!, _positionByName, other._fieldByName!, comparer)
            : EqualsNamedFields(other._fieldByPosition!, other._positionByName, _fieldByName, comparer);
    }

    /// <summary>
    /// Compares the fields of a row with positions to those of a row that only has names.
    ///
    /// <para>PORT NOTE: a field that the name-based row lacks counts as null, which is what the framework
    /// will initialize it with. Java ignores such a field: there, a row with the name Ada and the age 36
    /// equals one that only has the name.</para>
    /// </summary>
    private static bool EqualsNamedFields(
        object?[] fieldByPosition,
        Dictionary<string, int>? positionByName,
        Dictionary<string, object?> fieldByName,
        IEqualityComparer<object?> comparer)
    {
        if (positionByName is null)
        {
            return false;
        }

        int numKnownNames = 0;
        foreach ((string name, int pos) in positionByName)
        {
            if (fieldByName.TryGetValue(name, out object? value))
            {
                numKnownNames++;
            }
            if (!RowUtils.DeepEquals(fieldByPosition[pos], value, comparer))
            {
                return false;
            }
        }
        return numKnownNames == fieldByName.Count;
    }

    /// <summary>Hashes the kind and the fields of the row. The result is the same in every process, unless a
    /// field holds an object whose own hash code is not, such as a record with a string.</summary>
    public override int GetHashCode() => GetHashCodeWith(JavaEqualityComparer<object?>.Default);

    /// <summary>Does the same as <see cref="GetHashCode"/>, but hashes the values in the fields with the
    /// given comparer.</summary>
    internal int GetHashCodeWith(IEqualityComparer<object?> comparer) =>
        unchecked((31 * _kind.ToByteValue())
            + RowUtils.DeepHashCode((object?)_fieldByPosition ?? _fieldByName, comparer));

    // --------------------------------------------------------------------------------------------
    // Utility methods
    // --------------------------------------------------------------------------------------------

    /// <summary>
    /// Creates a fixed-length row in position-based field mode and assigns the given values to the row's
    /// fields.
    ///
    /// <para>This method should be more convenient than <see cref="WithPositions(int)"/> in many cases. For
    /// example:</para>
    ///
    /// <code>
    /// Row.Of("hello", true, 1L);
    /// </code>
    ///
    /// <para>instead of</para>
    ///
    /// <code>
    /// Row row = Row.WithPositions(3);
    /// row.SetField(0, "hello");
    /// row.SetField(1, true);
    /// row.SetField(2, 1L);
    /// </code>
    ///
    /// <para>By default, a row describes an <see cref="RowKind.Insert"/> change.</para>
    /// </summary>
    /// <param name="values">The values of the fields. If the only argument is an array of a reference type,
    /// such as <c>string[]</c>, its elements are the values. Cast it to <c>object</c> for a row whose only
    /// field is the array.</param>
    public static Row Of(params object?[] values) => OfKind(RowKind.Insert, values);

    /// <summary>
    /// Creates a fixed-length row in position-based field mode with given kind and assigns the given values
    /// to the row's fields.
    ///
    /// <para>This method should be more convenient than <see cref="WithPositions(RowKind, int)"/> in many
    /// cases. For example:</para>
    ///
    /// <code>
    /// Row.OfKind(RowKind.Insert, "hello", true, 1L);
    /// </code>
    ///
    /// <para>instead of</para>
    ///
    /// <code>
    /// Row row = Row.WithPositions(RowKind.Insert, 3);
    /// row.SetField(0, "hello");
    /// row.SetField(1, true);
    /// row.SetField(2, 1L);
    /// </code>
    /// </summary>
    /// <param name="kind">kind of change a row describes in a changelog</param>
    /// <param name="values">The values of the fields, see <see cref="Of"/>.</param>
    public static Row OfKind(RowKind kind, params object?[] values)
    {
        ArgumentNullException.ThrowIfNull(values);
        var row = new Row(kind, values.Length);
        Array.Copy(values, row._fieldByPosition!, values.Length);
        return row;
    }

    /// <summary>
    /// Creates a new row which is copied from another row (including its <see cref="RowKind"/>).
    ///
    /// <para>This method does not perform a deep copy. Use
    /// <see cref="FlinkNet.Api.TypeUtils.Runtime.RowSerializer.Copy(Row)"/> if required.</para>
    /// </summary>
    public static Row Copy(Row row) =>
        row._fieldByPosition is not null
            ? new Row(row._kind, (object?[])row._fieldByPosition.Clone(), row._positionByName)
            : new Row(row._kind, new Dictionary<string, object?>(row._fieldByName!));

    /// <summary>
    /// Creates a new row with projected fields and identical <see cref="RowKind"/> from another row.
    ///
    /// <para>This method does not perform a deep copy.</para>
    ///
    /// <para>Note: The row must operate in position-based field mode. Field names are not
    /// projected.</para>
    /// </summary>
    /// <param name="row">the row to project</param>
    /// <param name="fieldPositions">field indices to be projected</param>
    public static Row Project(Row row, int[] fieldPositions) =>
        new(row._kind, Array.ConvertAll(fieldPositions, row.GetField), positionByName: null);

    /// <summary>
    /// Creates a new row with projected fields and identical <see cref="RowKind"/> from another row.
    ///
    /// <para>This method does not perform a deep copy.</para>
    ///
    /// <para>Note: The row must operate in name-based field mode.</para>
    /// </summary>
    /// <param name="row">the row to project</param>
    /// <param name="fieldNames">field names to be projected</param>
    public static Row Project(Row row, string[] fieldNames)
    {
        Row newRow = WithNames(row._kind);
        foreach (string fieldName in fieldNames)
        {
            newRow.SetField(fieldName, row.GetField(fieldName));
        }
        return newRow;
    }

    /// <summary>
    /// Creates a new row with fields that are copied from the other rows and appended to the resulting row
    /// in the given order. The <see cref="RowKind"/> of the first row determines the <see cref="RowKind"/>
    /// of the result.
    ///
    /// <para>This method does not perform a deep copy.</para>
    ///
    /// <para>Note: All rows must operate in position-based field mode.</para>
    /// </summary>
    public static Row Join(Row first, params Row[] remainings)
    {
        var fields = new List<object?>();
        foreach (Row row in remainings.Prepend(first))
        {
            fields.AddRange(
                row._fieldByPosition
                    ?? throw new ArgumentException("All rows must operate in position-based field mode."));
        }
        return new Row(first._kind, fields.ToArray(), positionByName: null);
    }
}
