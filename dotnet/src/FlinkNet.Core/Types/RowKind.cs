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

namespace FlinkNet.Types;

/// <summary>Lists all kinds of changes that a row can describe in a changelog.</summary>
[PublicEvolving]
public enum RowKind
{
    // Note: the numbers are written to the serialized rows, see RowKinds.ToByteValue().

    /// <summary>Insertion operation.</summary>
    Insert = 0,

    /// <summary>
    /// Update operation with the previous content of the updated row.
    ///
    /// <para>This kind SHOULD occur together with <see cref="UpdateAfter"/> for modelling an update that
    /// needs to retract the previous row first. It is useful in cases of a non-idempotent update, i.e., an
    /// update of a row that is not uniquely identifiable by a key.</para>
    /// </summary>
    UpdateBefore = 1,

    /// <summary>
    /// Update operation with new content of the updated row.
    ///
    /// <para>This kind CAN occur together with <see cref="UpdateBefore"/> for modelling an update that
    /// needs to retract the previous row first. OR it describes an idempotent update, i.e., an update of a
    /// row that is uniquely identifiable by a key.</para>
    /// </summary>
    UpdateAfter = 2,

    /// <summary>Deletion operation.</summary>
    Delete = 3,
}

/// <summary>Operations on <see cref="RowKind"/>, ported from the Java enum's members.</summary>
[PublicEvolving]
public static class RowKinds
{
    /// <summary>
    /// Returns a short string representation of this <see cref="RowKind"/>.
    ///
    /// <list type="bullet">
    ///   <item>"+I" represents <see cref="RowKind.Insert"/>.</item>
    ///   <item>"-U" represents <see cref="RowKind.UpdateBefore"/>.</item>
    ///   <item>"+U" represents <see cref="RowKind.UpdateAfter"/>.</item>
    ///   <item>"-D" represents <see cref="RowKind.Delete"/>.</item>
    /// </list>
    /// </summary>
    public static string ShortString(this RowKind kind) =>
        kind switch
        {
            RowKind.Insert => "+I",
            RowKind.UpdateBefore => "-U",
            RowKind.UpdateAfter => "+U",
            RowKind.Delete => "-D",
            _ => throw new ArgumentOutOfRangeException(nameof(kind), kind, "Unknown row kind."),
        };

    /// <summary>
    /// Returns the byte value representation of this <see cref="RowKind"/>. The byte value is used for
    /// serialization and deserialization.
    ///
    /// <list type="bullet">
    ///   <item>"0" represents <see cref="RowKind.Insert"/>.</item>
    ///   <item>"1" represents <see cref="RowKind.UpdateBefore"/>.</item>
    ///   <item>"2" represents <see cref="RowKind.UpdateAfter"/>.</item>
    ///   <item>"3" represents <see cref="RowKind.Delete"/>.</item>
    /// </list>
    /// </summary>
    public static sbyte ToByteValue(this RowKind kind) => (sbyte)kind;

    /// <summary>Creates a <see cref="RowKind"/> from the given byte value. Each <see cref="RowKind"/> has
    /// a byte value representation.</summary>
    /// <seealso cref="ToByteValue">for the mapping of byte value and <see cref="RowKind"/></seealso>
    /// <exception cref="NotSupportedException">If no row kind has this byte value.</exception>
    public static RowKind FromByteValue(sbyte value) =>
        value is >= 0 and <= (sbyte)RowKind.Delete
            ? (RowKind)value
            : throw new NotSupportedException(
                string.Create(
                    CultureInfo.InvariantCulture, $"Unsupported byte value '{value}' for row kind."));
}
