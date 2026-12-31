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

using FlinkNet.Api.Common.State;

namespace FlinkNet.Runtime.State;

/// <summary>
/// Simple wrapper list state that exposes empty state properly as an empty list.
///
/// <para>PORT NOTE: Java's <c>UserFacingMapState</c> is not needed, since map state is never null in the
/// port.</para>
/// </summary>
/// <typeparam name="T">The type of elements in the list state.</typeparam>
internal sealed class UserFacingListState<T>(IListState<T> originalState) : IListState<T>
{
    public IEnumerable<T> Get() => originalState.Get() ?? [];

    public void Add(T value) => originalState.Add(value);

    public void Clear() => originalState.Clear();

    public void Update(IList<T> values) => originalState.Update(values);

    public void AddAll(IList<T> values) => originalState.AddAll(values);
}
