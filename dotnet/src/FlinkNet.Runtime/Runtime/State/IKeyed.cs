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

using FlinkNet.Util;

namespace FlinkNet.Runtime.State;

/// <summary>
/// Interface for objects that have a key attribute, whose type does not matter.
///
/// <para>PORT NOTE: stands in for Java's <c>Keyed&lt;?&gt;</c>, and for <c>KeyExtractorFunction</c>, which
/// returns the key as an object.</para>
/// </summary>
public interface IKeyed
{
    /// <summary>The hash code of the key, by which its key group can be computed, see
    /// <see cref="KeyGroupRangeAssignment.ComputeKeyGroupForKeyHash"/>.</summary>
    int KeyHashCode { get; }
}

/// <summary>Interface for objects that have a key attribute.</summary>
/// <typeparam name="TKey">type of the key.</typeparam>
public interface IKeyed<out TKey> : IKeyed
{
    /// <summary>Returns the key attribute.</summary>
    TKey Key { get; }

    int IKeyed.KeyHashCode => ContentEqualityComparer<TKey>.Default.GetHashCode(Key);
}
