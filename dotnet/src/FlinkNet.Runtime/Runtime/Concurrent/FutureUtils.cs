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

using System.Diagnostics.CodeAnalysis;
using FlinkNet.Util;
using FlinkNet.Util.Concurrent;

namespace FlinkNet.Runtime.Concurrent;

/// <summary>A collection of utilities that expand the usage of <see cref="Task"/>.</summary>
internal static class FutureUtils
{
    /// <summary>
    /// Completes a future, so that its continuations run and the threads that wait for it go on.
    ///
    /// <para>In Java, this cannot be interrupted. In .NET, <see cref="Thread.Interrupt"/> also breaks the
    /// locks inside of <see cref="Task"/>. Some of those that wait for the future would never learn about it,
    /// and could wait forever. The interruption is therefore put off until the future is complete. The
    /// exception is thrown as soon as the thread waits for something else.</para>
    /// </summary>
    /// <param name="future">the future, or null if there is nothing to complete</param>
    public static void Complete(TaskCompletionSource? future)
    {
        if (future is not null)
        {
            using (Interruption.Delay())
            {
                future.TrySetResult();
            }
        }
    }

    /// <summary>Completes a future with a result. See
    /// <see cref="Complete(TaskCompletionSource?)"/>.</summary>
    public static void Complete<T>(TaskCompletionSource<T> future, T result)
    {
        using (Interruption.Delay())
        {
            future.TrySetResult(result);
        }
    }

    /// <summary>Completes a future with an exception. See
    /// <see cref="Complete(TaskCompletionSource?)"/>.</summary>
    public static void CompleteExceptionally(TaskCompletionSource future, Exception exception)
    {
        using (Interruption.Delay())
        {
            future.TrySetException(exception);
        }
    }

    /// <summary>Completes a future with an exception. See
    /// <see cref="Complete(TaskCompletionSource?)"/>.</summary>
    public static void CompleteExceptionally<T>(TaskCompletionSource<T> future, Exception exception)
    {
        using (Interruption.Delay())
        {
            future.TrySetException(exception);
        }
    }

    /// <summary>Cancels a future. See <see cref="Complete(TaskCompletionSource?)"/>.</summary>
    public static void Cancel(TaskCompletionSource future)
    {
        using (Interruption.Delay())
        {
            future.TrySetCanceled();
        }
    }

    /// <summary>Cancels a future. See <see cref="Complete(TaskCompletionSource?)"/>.</summary>
    public static void Cancel<T>(TaskCompletionSource<T> future)
    {
        using (Interruption.Delay())
        {
            future.TrySetCanceled();
        }
    }

    /// <summary>Run the given future if it is not done and then retrieves its result.</summary>
    /// <param name="future">to run if not done and get</param>
    /// <returns>the result after running the future, or null if there is no future</returns>
    [return: NotNullIfNotNull(nameof(future))]
    public static T? RunIfNotDoneAndGet<T>(IRunnableFuture<T>? future)
        where T : class
    {
        if (future is null)
        {
            return null;
        }
        if (!future.Task.IsCompleted)
        {
            future.Run();
        }
        return future.Task.GetAwaiter().GetResult();
    }

    /// <summary>
    /// Runs an action when a future is completed normally, in the thread that completes it. If it is already
    /// completed, the action runs right away in the calling thread. This is Java's
    /// <c>CompletableFuture.thenRun</c>.
    ///
    /// <para>An interruption does not keep the action from being registered, see
    /// <see cref="Complete(TaskCompletionSource?)"/>.</para>
    /// </summary>
    /// <returns>a future that is completed when the action has run. If the given future fails, the action
    /// does not run, and the returned future fails with the same exception.</returns>
    public static Task ThenRun(Task future, Action action) =>
        ContinueWith(
            future,
            static (completed, state) =>
            {
                completed.GetAwaiter().GetResult();
                ((Action)state!)();
            },
            action);

    /// <summary>Runs an action when a future is completed, also if it has failed. This is Java's
    /// <c>CompletableFuture.whenComplete</c>. Apart from that, it is like <see cref="ThenRun"/>.</summary>
    /// <param name="future">The future to wait for.</param>
    /// <param name="action">Gets the exception of the future, or null if it was completed normally.</param>
    /// <returns>a future that is completed when the action has run</returns>
    public static Task WhenComplete(Task future, Action<Exception?> action) =>
        ContinueWith(
            future,
            static (completed, state) => ((Action<Exception?>)state!)(
                completed.IsCanceled
                    ? new TaskCanceledException(completed)
                    : completed.Exception?.InnerException),
            action);

    private static Task ContinueWith(Task future, Action<Task, object?> continuation, object state)
    {
        bool isInterrupted = false;
        while (true)
        {
            try
            {
                Task result = future.ContinueWith(
                    continuation,
                    state,
                    CancellationToken.None,
                    TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default);
                if (isInterrupted)
                {
                    Interruption.Restore();
                }
                return result;
            }
            catch (ThreadInterruptedException)
            {
                isInterrupted = true;
            }
        }
    }

    /// <summary>
    /// Asserts that the given future is not completed exceptionally. If the future is completed
    /// exceptionally, then the process is terminated, as by any other exception that nobody handles.
    /// </summary>
    /// <param name="future">to assert for no exceptions</param>
    public static void AssertNoException(Task future)
    {
        if (future.IsCompletedSuccessfully)
        {
            return;
        }

        future.ContinueWith(
            static failed => FatalExitExceptionHandler.Handle(failed.Exception!.GetBaseException()),
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }
}
