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

using System.Collections;
using FlinkNet.Annotations;
using FlinkNet.Util;

namespace FlinkNet.Types;

/// <summary>
/// Utilities to deal with <see cref="Row"/> instances.
///
/// <para>This class exists to keep the <see cref="Row"/> class itself slim.</para>
///
/// <para>PORT NOTE: Java's <c>USE_LEGACY_TO_STRING</c> is not ported. It is a switch for old tests of
/// Flink.</para>
/// </summary>
[PublicEvolving]
public static class RowUtils
{
    // --------------------------------------------------------------------------------------------
    // Public utilities
    // --------------------------------------------------------------------------------------------

    /// <summary>Compares two lists of <see cref="Row"/> for deep equality. This method supports all
    /// conversion classes of the table ecosystem. The top-level lists can be compared with or without
    /// order.</summary>
    public static bool CompareRows(IList<Row>? l1, IList<Row>? l2, bool ignoreOrder = false)
    {
        if (ReferenceEquals(l1, l2))
        {
            return true;
        }
        if (l1 is null || l2 is null || l1.Count != l2.Count)
        {
            return false;
        }
        return ignoreOrder ? l1.All(new List<Row>(l2).Remove) : l1.SequenceEqual(l2);
    }

    // --------------------------------------------------------------------------------------------
    // Internal utilities
    // --------------------------------------------------------------------------------------------

    /// <summary>Internal utility for creating a row in static named-position field mode.</summary>
    /// <param name="kind">kind of change the row describes in a changelog</param>
    /// <param name="fieldByPosition">The fields. The row uses the array itself.</param>
    /// <param name="positionByName">The position of each field name, in the order in which the row should
    /// list the names. If it is null, the row only operates in position-based field mode.</param>
    [Internal]
    public static Row CreateRowWithNamedPositions(
        RowKind kind, object?[] fieldByPosition, Dictionary<string, int>? positionByName) =>
        new(kind, fieldByPosition, positionByName);

    /// <summary>The message for a name that the positions of a row do not have.</summary>
    internal static string UnknownFieldName(string name, Dictionary<string, int> positionByName) =>
        $"Unknown field name '{name}' for mapping to a row position. Available names are: "
            + JavaPrimitives.DeepToString(positionByName.Keys);

    // --------------------------------------------------------------------------------------------
    // For the Row class only
    // --------------------------------------------------------------------------------------------

    /// <summary>
    /// Compares two objects with proper (nested) equality semantics: arrays, lists and dictionaries are
    /// equal if their elements are. All other values are compared with the given comparer.
    ///
    /// <para>As in Java, a dictionary looks up its keys itself. A <see cref="ContentEqualityComparer"/> also
    /// compares these keys, and collections of different classes.</para>
    /// </summary>
    internal static bool DeepEquals(object? o1, object? o2, IEqualityComparer<object?> comparer)
    {
        if (ReferenceEquals(o1, o2))
        {
            return true;
        }
        if (comparer is ContentEqualityComparer)
        {
            return comparer.Equals(o1, o2);
        }
        if (o1 is Array { Rank: 1 } a1 && o2 is Array { Rank: 1 } a2)
        {
            return a1.GetType() == a2.GetType() && ElementsEqual(a1, a2, comparer);
        }
        if (o1 is IDictionary m1 && o2 is IDictionary m2)
        {
            return MapEquals(m1, m2, comparer);
        }
        if (IsList(o1) && IsList(o2))
        {
            return ElementsEqual((IList)o1!, (IList)o2!, comparer);
        }
        return comparer.Equals(o1, o2);
    }

    /// <summary>An <c>ImmutableSortedSet</c> also implements <see cref="IList"/>, but is a set.</summary>
    private static bool IsList(object? o) => o is IList and not Array && !JavaPrimitives.IsSet(o);

    private static bool ElementsEqual(IList l1, IList l2, IEqualityComparer<object?> comparer)
    {
        if (l1.Count != l2.Count)
        {
            return false;
        }
        for (int i = 0; i < l1.Count; i++)
        {
            if (!DeepEquals(l1[i], l2[i], comparer))
            {
                return false;
            }
        }
        return true;
    }

    private static bool MapEquals(IDictionary m1, IDictionary m2, IEqualityComparer<object?> comparer)
    {
        if (m1.Count != m2.Count)
        {
            return false;
        }
        foreach (DictionaryEntry entry in m1)
        {
            if (!m2.Contains(entry.Key) || !DeepEquals(entry.Value, m2[entry.Key], comparer))
            {
                return false;
            }
        }
        return true;
    }

    /// <summary>
    /// Hashes an object with proper (nested) equality semantics, see <see cref="DeepEquals"/>. The result is
    /// that of Java, and the same in every process if that is true for the comparer.
    ///
    /// <para>PORT NOTE: for a <see cref="ContentEqualityComparer"/>, an array of a primitive type has the
    /// hash code of a list, like an <c>Integer[]</c> in Java. In .NET, it can be the value of a field that
    /// is declared as a list, and is restored as one.</para>
    /// </summary>
    internal static int DeepHashCode(object? o, IEqualityComparer<object?> comparer) =>
        o switch
        {
            null => 0,
            IDictionary map => MapHashCode(map, comparer),
            // in Java, the elements of these arrays are not objects
            Array { Rank: 1 } array when array.GetType().GetElementType()!.IsPrimitive
                && comparer is not ContentEqualityComparer => unchecked(31 + PrimitiveArrayHashCode(array)),
            _ when o is Array { Rank: 1 } || IsList(o) => ElementsHashCode((IList)o, comparer),
            _ => unchecked(31 + comparer.GetHashCode(o)),
        };

    private static int ElementsHashCode(IList list, IEqualityComparer<object?> comparer)
    {
        int result = 1;
        foreach (object? element in list)
        {
            result = unchecked((31 * result) + DeepHashCode(element, comparer));
        }
        return result;
    }

    private static int PrimitiveArrayHashCode(Array array)
    {
        int result = 1;
        foreach (object element in array)
        {
            // Java's bytes are signed
            int hash = element is byte b ? (sbyte)b : JavaPrimitives.ObjectHashCode(element);
            result = unchecked((31 * result) + hash);
        }
        return result;
    }

    private static int MapHashCode(IDictionary map, IEqualityComparer<object?> comparer)
    {
        int result = 1;
        foreach (DictionaryEntry entry in map)
        {
            result = unchecked(
                result + (DeepHashCode(entry.Key, comparer) ^ DeepHashCode(entry.Value, comparer)));
        }
        return result;
    }
}
