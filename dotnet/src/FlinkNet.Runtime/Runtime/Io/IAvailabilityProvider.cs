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

namespace FlinkNet.Runtime.Io;

/// <summary>
/// Interface defining couple of essential methods for listening on data availability using
/// <see cref="Task"/>. For usage check out for example <see cref="IPullingAsyncDataInput{T}"/>.
///
/// <para>As in Java, the thread that completes a future also runs the continuations of the future, unless
/// they are scheduled differently. This is often the thread of another task, so continuations have to be
/// short.</para>
/// </summary>
[Internal]
public interface IAvailabilityProvider
{
    /// <summary>The completed future of a provider that is available. Check <see cref="IsAvailable"/> and
    /// <see cref="IsApproximatelyAvailable"/> for more explanation.</summary>
    public static readonly Task Available = Task.CompletedTask;

    /// <returns>a future that is completed if the respective provider is available.</returns>
    Task GetAvailableFuture();

    /// <summary>
    /// Tells whether this instance is available. It is always safe to use this method to get the precise
    /// state.
    /// </summary>
    /// <returns>true if this instance is available for further processing.</returns>
    bool IsAvailable()
    {
        Task future = GetAvailableFuture();
        return future == Available || future.IsCompleted;
    }

    /// <summary>
    /// Checks whether this instance is available only via constant <see cref="Available"/>. So it is mainly
    /// used in the performance sensitive scenarios which do not always need the precise state.
    /// </summary>
    /// <returns>true if this instance is available for further processing.</returns>
    bool IsApproximatelyAvailable() => GetAvailableFuture() == Available;

    /// <summary>Returns a future that is completed when both futures are.</summary>
    static Task And(Task first, Task second)
    {
        if (first == Available)
        {
            return second;
        }
        return second == Available ? first : Task.WhenAll(first, second);
    }

    /// <summary>Returns a future that is completed when one of the futures is.</summary>
    static Task Or(Task first, Task second) =>
        first == Available || second == Available ? Available : Task.WhenAny(first, second);
}
