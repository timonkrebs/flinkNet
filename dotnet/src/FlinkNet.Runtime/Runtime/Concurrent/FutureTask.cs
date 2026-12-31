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

namespace FlinkNet.Runtime.Concurrent;

/// <summary>A cancellable calculation. This is Java's class with the same name.</summary>
/// <typeparam name="T">The type of the result.</typeparam>
/// <param name="callable">Calculates the result.</param>
public class FutureTask<T>(Func<T> callable) : IRunnableFuture<T>
{
    private readonly TaskCompletionSource<T> _result = new(
        TaskCreationOptions.RunContinuationsAsynchronously);

    private int _isStarted;

    private int _isDone;

    /// <inheritdoc/>
    public Task<T> Task => _result.Task;

    /// <inheritdoc/>
    public void Run()
    {
        if (Volatile.Read(ref _isDone) != 0 || Interlocked.Exchange(ref _isStarted, 1) != 0)
        {
            return;
        }

        T result;
        try
        {
            result = callable();
        }
        catch (Exception e)
        {
            if (TryFinish())
            {
                FutureUtils.CompleteExceptionally(_result, e);
                Done();
            }
            return;
        }
        if (TryFinish())
        {
            FutureUtils.Complete(_result, result);
            Done();
        }
        else
        {
            DiscardResult(result);
        }
    }

    /// <inheritdoc/>
    public virtual bool Cancel()
    {
        if (!TryFinish())
        {
            return false;
        }
        FutureUtils.Cancel(_result);
        Done();
        return true;
    }

    /// <summary>Called once the future is complete, or cancelled.</summary>
    protected virtual void Done()
    {
    }

    /// <summary>Called with the result if the calculation has completed although it was cancelled. Nobody
    /// else gets this result.</summary>
    /// <param name="result">The result of the calculation.</param>
    private protected virtual void DiscardResult(T result)
    {
    }

    /// <summary>Returns true for the one who completes the future.</summary>
    private bool TryFinish() => Interlocked.Exchange(ref _isDone, 1) == 0;
}
