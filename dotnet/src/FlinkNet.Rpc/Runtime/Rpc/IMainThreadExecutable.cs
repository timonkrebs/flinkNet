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

namespace FlinkNet.Runtime.Rpc;

/// <summary>
/// Interface to execute actions and functions in the main thread of the underlying RPC endpoint.
///
/// <para>This interface is intended to be implemented by the self gateway in a <see cref="RpcEndpoint"/>
/// implementation which allows to dispatch local procedures to the main thread of the underlying RPC
/// endpoint.</para>
/// </summary>
public interface IMainThreadExecutable
{
    /// <summary>
    /// Execute the action in the main thread of the underlying RPC endpoint.
    /// </summary>
    /// <param name="runnable">Action to be executed</param>
    void RunAsync(Action runnable);

    /// <summary>
    /// Execute the function in the main thread of the underlying RPC endpoint and return a task for its
    /// result. If the function has not been executed within the given timeout, the returned task fails with a
    /// <see cref="TimeoutException"/>.
    /// </summary>
    /// <param name="callable">Function to be executed</param>
    /// <param name="callTimeout">Timeout for the task to complete</param>
    /// <typeparam name="T">Return value of the function</typeparam>
    /// <returns>Task of the function's result</returns>
    Task<T> CallAsync<T>(Func<T> callable, TimeSpan callTimeout);

    /// <summary>
    /// Execute the asynchronous function in the main thread of the underlying RPC endpoint and return a task
    /// for its result. If the function has not completed within the given timeout, the returned task fails
    /// with a <see cref="TimeoutException"/>.
    ///
    /// <para>PORT NOTE: not in Java, whose functions cannot be asynchronous.</para>
    /// </summary>
    /// <param name="callable">Function to be executed</param>
    /// <param name="callTimeout">Timeout for the task to complete</param>
    /// <typeparam name="T">Result of the function</typeparam>
    /// <returns>Task of the function's result</returns>
    Task<T> CallAsync<T>(Func<Task<T>> callable, TimeSpan callTimeout);

    /// <summary>
    /// Execute the asynchronous function in the main thread of the underlying RPC endpoint and return a task
    /// that completes with it. If the function has not completed within the given timeout, the returned task
    /// fails with a <see cref="TimeoutException"/>.
    ///
    /// <para>PORT NOTE: not in Java, whose functions cannot be asynchronous.</para>
    /// </summary>
    /// <param name="callable">Function to be executed</param>
    /// <param name="callTimeout">Timeout for the task to complete</param>
    Task CallAsync(Func<Task> callable, TimeSpan callTimeout);

    /// <summary>
    /// Execute the action in the main thread of the underlying RPC endpoint, after the given delay.
    /// </summary>
    /// <param name="runnable">Action to be executed</param>
    /// <param name="delay">The delay after which the action will be executed</param>
    void ScheduleRunAsync(Action runnable, TimeSpan delay);
}
