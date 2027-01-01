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
using FlinkNet.Runtime.Concurrent;

namespace FlinkNet.Streaming.Runtime.Io;

/// <summary>
/// This class is semi-thread safe. Only the completion of a registered future is allowed to be executed from
/// an outside of the task thread.
///
/// <para>It solves a problem of a potential memory leak as described in FLINK-25728. In short we have to
/// ensure, that if there is one input (future) that rarely (or never) completes, that such future would not
/// prevent previously returned combined futures (like <see cref="Task.WhenAny(Task[])"/>) from being garbage
/// collected. Additionally, we don't want to accumulate more and more continuations on such rarely completed
/// future, so we are registering one only if it has not already been done.</para>
///
/// <para>Note <see cref="ResetToUnavailable"/> doesn't de register previously registered futures. If future
/// was registered in the past, but for whatever reason now it is not, such future can still complete the
/// newly created future.</para>
/// </summary>
[Internal]
public class MultipleFuturesAvailabilityHelper
{
    private readonly Task?[] _futuresToCombine;

    private readonly Action _notifyCompletion;

    private volatile TaskCompletionSource _availableFuture = new();

    public MultipleFuturesAvailabilityHelper(int size)
    {
        _futuresToCombine = new Task?[size];
        _notifyCompletion = () => FutureUtils.Complete(_availableFuture);
    }

    /// <returns>combined future using anyOf logic</returns>
    public Task GetAvailableFuture() => _availableFuture.Task;

    public void ResetToUnavailable()
    {
        if (_availableFuture.Task.IsCompleted)
        {
            _availableFuture = new TaskCompletionSource();
        }
    }

    /// <summary>Combine <paramref name="availabilityFuture"/> using anyOf logic with other previously
    /// registered futures.</summary>
    public void AnyOf(int index, Task availabilityFuture)
    {
        if (_futuresToCombine[index] is not { IsCompleted: false })
        {
            _futuresToCombine[index] = availabilityFuture;
            FutureUtils.AssertNoException(FutureUtils.ThenRun(availabilityFuture, _notifyCompletion));
        }
    }
}
