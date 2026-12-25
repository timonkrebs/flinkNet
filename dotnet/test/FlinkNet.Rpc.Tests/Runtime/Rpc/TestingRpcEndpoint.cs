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

using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.Rpc;

namespace FlinkNet.Tests.Runtime.Rpc;

/// <summary>An endpoint whose behavior is given by functions, and whose methods tests can call.</summary>
internal class TestingRpcEndpoint(
    IRpcService rpcService,
    string? endpointId = null,
    IReadOnlyDictionary<string, string>? loggingContext = null)
    : RpcEndpoint(
        rpcService,
        endpointId ?? Guid.NewGuid().ToString(),
        loggingContext ?? new Dictionary<string, string>())
{
    private static readonly TimeSpan CallTimeout = TimeSpan.FromSeconds(60);

    public Action OnStartAction { get; set; } = () => { };

    public Func<Task> OnStopFunction { get; set; } = () => Task.CompletedTask;

    public new bool IsRunning => base.IsRunning;

    public new IComponentMainThreadExecutor MainThreadExecutor => base.MainThreadExecutor;

    public new void Stop() => base.Stop();

    public new void RunAsync(Action runnable) => base.RunAsync(runnable);

    public new void ScheduleRunAsync(Action runnable, TimeSpan delay) =>
        base.ScheduleRunAsync(runnable, delay);

    public new void RegisterResource(IDisposable closeableResource) =>
        base.RegisterResource(closeableResource);

    public new bool UnregisterResource(IDisposable closeableResource) =>
        base.UnregisterResource(closeableResource);

    /// <summary>Executes a function in the main thread.</summary>
    public Task<T> Call<T>(Func<T> function) => CallAsync(function, CallTimeout);

    /// <summary>Executes an asynchronous function in the main thread.</summary>
    public Task<T> Call<T>(Func<Task<T>> function) => CallAsync(function, CallTimeout);

    /// <summary>Executes an asynchronous function in the main thread.</summary>
    public Task Call(Func<Task> function) => CallAsync(function, CallTimeout);

    /// <summary>Executes an action in the main thread.</summary>
    public Task Call(Action action) =>
        Call(
            () =>
            {
                action();
                return 0;
            });

    /// <summary>Waits until the endpoint has executed what it has been told so far.</summary>
    public Task Flush() => Call(() => { });

    protected override void OnStart() => OnStartAction();

    protected override Task OnStop() => OnStopFunction();
}
