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

namespace FlinkNet.Tests.TestUtils;

/// <summary>Helpers to wait for tasks in tests.</summary>
public static class TaskExtensions
{
    /// <summary>The time after which something must have gone wrong.</summary>
    internal static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);

    /// <summary>Waits for a task, but fails if it takes so long that something must have gone wrong. The test
    /// does not go on in the thread that completes the task, which could be the one that it tests.</summary>
    public static async Task OrTimeout(this Task task)
    {
        try
        {
            await task.WaitAsync(Limit).ConfigureAwait(false);
        }
        finally
        {
            await Task.Yield();
        }
    }

    /// <inheritdoc cref="OrTimeout(Task)"/>
    public static async Task<T> OrTimeout<T>(this Task<T> task)
    {
        await ((Task)task).OrTimeout();
        return await task;
    }

    /// <summary>Like <see cref="OrTimeout(Task)"/>, for code that has to block. It can't block on
    /// <see cref="OrTimeout(Task)"/> itself: what follows an <c>await</c> in a test runs in one of the few
    /// threads for tests, and if all of them block like this, nobody continues.</summary>
    public static void WaitOrTimeout(this Task task) => task.WaitAsync(Limit).GetAwaiter().GetResult();

    /// <inheritdoc cref="WaitOrTimeout(Task)"/>
    public static T WaitOrTimeout<T>(this Task<T> task) => task.WaitAsync(Limit).GetAwaiter().GetResult();

    /// <summary>Waits until a signal is set, but fails if this takes so long that something must have gone
    /// wrong.</summary>
    public static void WaitOrTimeout(this ManualResetEventSlim signal)
    {
        if (!signal.Wait(Limit))
        {
            throw new TimeoutException("The signal has not been set.");
        }
    }
}
