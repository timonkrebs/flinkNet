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
/// Interface defining couple of essential methods for asynchronous and non blocking data polling.
///
/// <para>For the most efficient usage, user of this class is supposed to call <see cref="PollNext"/> until
/// it returns that no more elements are available. If that happens, he should check if input
/// <see cref="IsFinished"/>. If not, he should wait for
/// <see cref="IAvailabilityProvider.GetAvailableFuture"/> to be completed. For example:</para>
///
/// <code>
/// IPullingAsyncDataInput&lt;T&gt; input = ...;
/// while (!input.IsFinished)
/// {
///     while (input.PollNext() is { } next)
///     {
///         // do something with next
///     }
///
///     input.GetAvailableFuture().Wait();
/// }
/// </code>
/// </summary>
/// <typeparam name="T">The type of the elements</typeparam>
[Internal]
public interface IPullingAsyncDataInput<T> : IAvailabilityProvider
    where T : class
{
    /// <summary>Poll the next element. This method should be non blocking.</summary>
    /// <returns>null will be returned if there is no data to return or if <see cref="IsFinished"/> returns
    /// true. Otherwise the element.</returns>
    T? PollNext();

    /// <summary>true if is finished and for example end of input was reached, false otherwise.</summary>
    bool IsFinished { get; }

    /// <summary>
    /// Tells if we consumed all available data.
    ///
    /// <para>Moreover it tells us the reason why there is no more data incoming. If any of the upstream
    /// subtasks finished because of the stop-with-savepoint --no-drain, we should not drain the input. See
    /// also <c>StopMode</c>.</para>
    /// </summary>
    EndOfDataStatus HasReceivedEndOfData();
}
