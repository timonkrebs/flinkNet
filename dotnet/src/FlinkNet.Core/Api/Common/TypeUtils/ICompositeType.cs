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
using FlinkNet.Api.Common.TypeInfo;

namespace FlinkNet.Api.Common.TypeUtils;

/// <summary>
/// The members of <see cref="CompositeType{T}"/> that do not depend on the represented type.
///
/// <para>PORT NOTE: stands in for Java's wildcard <c>CompositeType&lt;?&gt;</c>. To create a
/// composite type, extend <see cref="CompositeType{T}"/>.</para>
/// </summary>
[Public]
public interface ICompositeType
{
    /// <summary>Returns the flat field descriptors for the given field expression.</summary>
    /// <param name="fieldExpression">The field expression for which the flat field descriptors are
    /// computed.</param>
    /// <returns>The list of descriptors for the flat fields which are specified by the field
    /// expression.</returns>
    List<FlatFieldDescriptor> GetFlatFields(string fieldExpression);

    /// <summary>Computes the flat field descriptors for the given field expression with the given
    /// offset.</summary>
    /// <param name="fieldExpression">The field expression for which the flat field descriptors are
    /// computed.</param>
    /// <param name="offset">The offset to use when computing the positions of the flat
    /// fields.</param>
    /// <param name="result">The list into which all flat field descriptors are inserted.</param>
    void GetFlatFields(string fieldExpression, int offset, List<FlatFieldDescriptor> result);

    /// <summary>
    /// Returns the type of the (nested) field at the given field expression position. Wildcards
    /// are not allowed.
    ///
    /// <para>PORT NOTE: in Java, the caller chooses the type parameter of the result, and nothing
    /// checks it. Here, the caller has to cast the result.</para>
    /// </summary>
    /// <param name="fieldExpression">The field expression for the field of which the type is
    /// returned.</param>
    /// <returns>The type of the field at the given field expression.</returns>
    TypeInformation GetTypeAt(string fieldExpression);

    /// <summary>
    /// Returns the type of the (unnested) field at the given field position.
    ///
    /// <para>PORT NOTE: as above, the caller has to cast the result.</para>
    /// </summary>
    /// <param name="pos">The position of the (unnested) field in this composite type.</param>
    /// <returns>The type of the field at the given position.</returns>
    TypeInformation GetTypeAt(int pos);

    /// <summary>Creates a comparator that compares the given logical fields one after the other,
    /// until a field decides.</summary>
    /// <param name="logicalKeyFields">The positions of the key fields. Nested fields count as
    /// fields of their own, see <see cref="TypeInformation.TotalFields"/>.</param>
    /// <param name="orders">For each key field, true to sort it ascending, false to sort it
    /// descending.</param>
    /// <param name="logicalFieldOffset">The logical position of the first field of this type; 0
    /// unless this type is itself a field of another type.</param>
    /// <param name="config">The config from which the comparators will be parametrized.</param>
    /// <returns>The comparator.</returns>
    TypeComparator CreateComparator(
        int[] logicalKeyFields, bool[] orders, int logicalFieldOffset, ExecutionConfig config);

    /// <summary>Returns true when this type has a composite field with the given name.</summary>
    bool HasField(string fieldName);

    /// <summary>
    /// Returns the names of the composite fields of this type. The order of the returned array must
    /// be consistent with the internal field index ordering.
    /// </summary>
    string[] GetFieldNames();

    /// <summary>
    /// True if this type has an inherent ordering of the fields, such that a user can always be
    /// sure in which order the fields will be in. This is true for tuples. It is not true for
    /// regular objects, since there, the ordering of the fields can be arbitrary.
    ///
    /// <para>This is used when translating a DataStream to an Expression Table, when initially
    /// renaming the fields of the underlying type.</para>
    /// </summary>
    bool HasDeterministicFieldOrder { get; }

    /// <summary>Returns the field index of the composite field of the given name.</summary>
    /// <returns>The field index or -1 if this type does not have a field of the given
    /// name.</returns>
    int GetFieldIndex(string fieldName);
}
