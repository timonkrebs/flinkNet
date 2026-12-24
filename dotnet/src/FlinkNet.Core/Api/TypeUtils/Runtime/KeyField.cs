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
/// A key field of a <see cref="KeyFieldsComparator{T}"/>, with its comparator.
///
/// <para>PORT NOTE: has no counterpart in Java, where the comparators of tuples and POJOs pass the
/// fields to raw comparators. In .NET, that would box every key that is a value type. The
/// implementations know the type of their key instead. Each one calls the comparator on its own,
/// since a virtual method that reads the key would make comparing small records up to a quarter
/// slower.</para>
/// </summary>
/// <typeparam name="T">The type of the records.</typeparam>
internal abstract class KeyField<T>
{
    public abstract TypeComparator Comparator { get; }

    /// <summary>Creates a key for the same field that does not share any state with this one.</summary>
    public abstract KeyField<T> Duplicate();

    public abstract int Hash(T record);

    public abstract void SetReference(T toCompare);

    public abstract bool EqualToReference(T candidate);

    public abstract int CompareToReference(KeyField<T> referencedKey);

    public abstract int Compare(T first, T second);

    public abstract void PutNormalizedKey(T record, MemorySegment target, int offset, int numBytes);

    /// <summary>Does the same as <see cref="TypeComparator.ExtractKeys"/>. Unlike the other methods,
    /// it accepts a field that is null.</summary>
    public abstract int ExtractKeys(object record, object?[] target, int index);
}
