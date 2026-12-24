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

namespace FlinkNet.Api.Common.State.V2;

/// <summary>
/// <see cref="IState"/> interface for partitioned single-value state. The value can be retrieved
/// or updated.
/// <para>The state is accessed and modified by user functions, and checkpointed consistently by
/// the system as part of the distributed snapshots.</para>
/// <para>The state is only accessible by functions applied on a <c>KeyedStream</c>. The key is
/// automatically supplied by the system, so the function always sees the value mapped to the key
/// of the current element. That way, the system can handle stream and state partitioning
/// consistently together.</para>
/// </summary>
/// <typeparam name="T">Type of the value in the state.</typeparam>
[Experimental]
public interface IValueState<T> : IState
{
    /// <summary>
    /// Returns the current value for the state asynchronously. When the state is not partitioned
    /// the returned value is the same for all inputs in a given operator instance. If state
    /// partitioning is applied, the value returned depends on the current operator input, as the
    /// operator maintains an independent state for each partition. When no value was previously
    /// set using <see cref="AsyncUpdate"/>, the future will return <c>null</c> asynchronously (see
    /// the PORT NOTE on <see cref="Value"/>).
    /// </summary>
    /// <returns>The <see cref="IStateFuture{T}"/> that will return the value corresponding to the
    /// current input.</returns>
    IStateFuture<T?> AsyncValue();

    /// <summary>
    /// Updates the operator state accessible by <see cref="AsyncValue"/> to the given value
    /// asynchronously. The next time <see cref="AsyncValue"/> is called (for the same state
    /// partition) the returned state will represent the updated value. When a partitioned state is
    /// updated with <c>null</c>, the state for the current key will be removed.
    /// </summary>
    /// <param name="value">The new value for the state.</param>
    /// <returns>The <see cref="IStateFuture{T}"/> that will trigger the callback when update
    /// finishes.</returns>
    IStateFuture<object?> AsyncUpdate(T? value);

    /// <summary>
    /// Returns the current value for the state. When the state is not partitioned the returned
    /// value is the same for all inputs in a given operator instance. If state partitioning is
    /// applied, the value returned depends on the current operator input, as the operator
    /// maintains an independent state for each partition.
    /// <para>This returns <c>null</c> when no value was previously set using
    /// <see cref="Update"/>.</para>
    /// <para>PORT NOTE: if <typeparamref name="T"/> cannot be null, this returns its default, for
    /// example 0 for an <c>int</c>. Use <c>int?</c> to tell a missing value from 0. Java's default
    /// value of a state is deprecated and not ported.</para>
    /// </summary>
    /// <returns>The state value corresponding to the current input.</returns>
    T? Value();

    /// <summary>
    /// Updates the operator state accessible by <see cref="Value"/> to the given value. The next
    /// time <see cref="Value"/> is called (for the same state partition) the returned state will
    /// represent the updated value. When a partitioned state is updated with <c>null</c>, the
    /// state for the current key will be removed and the default value is returned on the next
    /// access.
    /// </summary>
    /// <param name="value">The new value for the state.</param>
    void Update(T? value);
}
