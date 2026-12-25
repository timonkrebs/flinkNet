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

using FlinkNet.Core.Fs;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Util;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Rpc;

/// <summary>
/// Base class for RPC endpoints. Distributed components which offer remote procedure calls have to extend the
/// RPC endpoint base class. An RPC endpoint is backed by an <see cref="IRpcService"/>.
///
/// <para><b>Endpoint and gateway</b></para>
///
/// <para>The methods that others can call are in an interface, the gateway. The endpoint implements it, and
/// others get an object with this interface from the <see cref="IRpcService"/>:</para>
///
/// <code>
/// public interface ICounterGateway : IRpcGateway
/// {
///     Task&lt;int&gt; Increment(int amount);
/// }
///
/// public class Counter(IRpcService rpcService) : RpcEndpoint(rpcService, "counter"), ICounterGateway
/// {
///     private int _count; // needs no lock
///
///     public Task&lt;int&gt; Increment(int amount) =&gt; Task.FromResult(_count += amount);
/// }
///
/// await using var counter = new Counter(rpcService);
/// counter.Start();
/// var gateway = await rpcService.Connect&lt;ICounterGateway&gt;(counter.Address);
/// int count = await gateway.Increment(5);
/// </code>
///
/// <para><b>Single threaded endpoint execution</b></para>
///
/// <para>All RPC calls on the same endpoint are executed one after the other (referred to as the endpoint's
/// <i>main thread</i>). Thus, by executing all state changing operations within the main thread, we don't
/// have to reason about concurrent accesses, in the same way in the Actor Model of Erlang or Akka.</para>
///
/// <para>The RPC endpoint provides <see cref="RunAsync"/>,
/// <see cref="CallAsync{T}(Func{T}, TimeSpan)"/> and the <see cref="MainThreadExecutor"/> to execute code in
/// the RPC endpoint's main thread.</para>
///
/// <para>This also applies to asynchronous methods: the code after an <c>await</c> is executed in the main
/// thread again. While the method waits, the endpoint handles other calls, so its state can be different
/// after the <c>await</c>. If the awaited task has already completed, the method continues at once, without
/// any other call in between. Code after <c>await task.ConfigureAwait(false)</c> does not run in the main
/// thread. The main thread must not block until a task is completed (for example with
/// <see cref="Task.Wait()"/>), since it may have to complete this task itself.</para>
///
/// <para><b>Lifecycle</b></para>
///
/// <para>The RPC endpoint has the following stages:</para>
///
/// <list type="bullet">
///   <item><description>The RPC endpoint is created in a non-running state and does not serve any RPC
///   requests.</description></item>
///   <item><description>Calling the <see cref="Start"/> method triggers the start of the RPC endpoint and
///   schedules overridable <see cref="OnStart"/> method call to the main thread.</description></item>
///   <item><description>When the start operation ends the RPC endpoint is moved to the running state and
///   starts to serve and complete RPC requests.</description></item>
///   <item><description>Calling the <see cref="CloseAsync"/> method triggers the termination of the RPC
///   endpoint and schedules overridable <see cref="OnStop"/> method call to the main
///   thread.</description></item>
///   <item><description>When <see cref="OnStop"/> method is called, it triggers an asynchronous stop
///   operation. The RPC endpoint is not in the running state anymore but it continues to serve RPC
///   requests.</description></item>
///   <item><description>When the asynchronous stop operation ends, the RPC endpoint terminates completely
///   and does not serve RPC requests anymore.</description></item>
/// </list>
///
/// <para>The running state can be queried in a RPC method handler or in the main thread with
/// <see cref="IsRunning"/>.</para>
///
/// <para>PORT NOTE: in Java, a callback of a future only runs in the main thread if it is given the main
/// thread executor. If the endpoint has terminated by then, the callback is dropped, and whoever waits for
/// its result waits forever. In .NET, the rest of an asynchronous method always runs in the main thread, and
/// also if the endpoint has terminated in the meantime, because it can hold resources that have to be
/// released. A loop in an asynchronous method therefore has to end once <see cref="IsRunning"/> is
/// false.</para>
/// </summary>
public abstract class RpcEndpoint : IRpcGateway, IAutoCloseableAsync
{
    /// <summary>
    /// Register endpoint closeable resource to the registry and close them when the server is stopped.
    /// </summary>
    private readonly CloseableRegistry _resourceRegistry = new();

    /// <summary>
    /// The main thread executor to be used to execute future callbacks in the main thread of the executing
    /// rpc server.
    /// </summary>
    private readonly MainThreadExecutor _mainThreadExecutor;

    /// <summary>The endpoint's main thread, while it executes a method of the endpoint.</summary>
    private volatile Thread? _currentMainThread;

    /// <summary>
    /// Indicates whether the RPC endpoint is started and not stopped or being stopped.
    ///
    /// <para>IMPORTANT: the running state is not thread safe and can be used only in the main thread of the
    /// rpc endpoint.</para>
    /// </summary>
    private bool _isRunning;

    /// <summary>
    /// Initializes the RPC endpoint.
    /// </summary>
    /// <param name="rpcService">The RPC server that dispatches calls to this RPC endpoint.</param>
    /// <param name="endpointId">Unique identifier for this endpoint</param>
    /// <param name="loggingContext">Attributes that are added to the messages which the endpoint logs</param>
    protected RpcEndpoint(
        IRpcService rpcService, string endpointId, IReadOnlyDictionary<string, string> loggingContext)
    {
        ArgumentNullException.ThrowIfNull(rpcService);
        ArgumentNullException.ThrowIfNull(endpointId);
        ArgumentNullException.ThrowIfNull(loggingContext);
        Log = FlinkLogging.CreateLogger(GetType());
        RpcService = rpcService;
        EndpointId = endpointId;

        // The endpoint can terminate from now on, since someone else can close the service
        RpcServer = rpcService.StartServer(this, loggingContext);
        _mainThreadExecutor = new MainThreadExecutor(RpcServer, ValidateRunsInMainThread, endpointId);
        RegisterResource(_mainThreadExecutor);
    }

    /// <summary>
    /// Initializes the RPC endpoint.
    /// </summary>
    /// <param name="rpcService">The RPC server that dispatches calls to this RPC endpoint.</param>
    /// <param name="endpointId">Unique identifier for this endpoint</param>
    protected RpcEndpoint(IRpcService rpcService, string endpointId)
        : this(rpcService, endpointId, new Dictionary<string, string>())
    {
    }

    /// <summary>
    /// Initializes the RPC endpoint with a random endpoint id.
    /// </summary>
    /// <param name="rpcService">The RPC server that dispatches calls to this RPC endpoint.</param>
    protected RpcEndpoint(IRpcService rpcService)
        : this(rpcService, Guid.NewGuid().ToString())
    {
    }

    protected ILogger Log { get; }

    /// <summary>Interface to access the underlying rpc server.</summary>
    protected IRpcServer RpcServer { get; }

    /// <summary>The rpc endpoint's identifier.</summary>
    public string EndpointId { get; }

    /// <summary>
    /// Whether the RPC endpoint is started and not stopped or being stopped. It can only be used in the main
    /// thread.
    /// </summary>
    protected bool IsRunning
    {
        get
        {
            ValidateRunsInMainThread();
            return _isRunning;
        }
    }

    // ------------------------------------------------------------------------
    //  Start & shutdown & lifecycle callbacks
    // ------------------------------------------------------------------------

    /// <summary>
    /// Triggers start of the rpc endpoint. This tells the underlying rpc server that the rpc endpoint is
    /// ready to process remote procedure calls.
    /// </summary>
    public void Start() => RpcServer.Start();

    /// <summary>
    /// Internal method which is called by the RpcService implementation to start the RpcEndpoint. If an
    /// exception occurs, then the rpc endpoint will automatically terminate.
    /// </summary>
    internal void InternalCallOnStart()
    {
        ValidateRunsInMainThread();
        _isRunning = true;
        OnStart();
    }

    /// <summary>
    /// User overridable callback which is called when the endpoint is started.
    ///
    /// <para>The method is guaranteed to be executed in the main thread context and can be used to start the
    /// rpc endpoint in the context of the rpc endpoint's main thread. If an exception occurs, then the rpc
    /// endpoint will automatically terminate.</para>
    ///
    /// <para>IMPORTANT: This method should never be called directly by the user.</para>
    /// </summary>
    protected virtual void OnStart()
    {
    }

    /// <summary>
    /// Triggers stop of the rpc endpoint. This tells the underlying rpc server that the rpc endpoint is no
    /// longer ready to process remote procedure calls.
    /// </summary>
    protected void Stop() => RpcServer.Stop();

    /// <summary>
    /// Internal method which is called by the RpcService implementation when the endpoint does not process
    /// calls any more, but has not been closed.
    ///
    /// <para>PORT NOTE: not in Java, where no code of the endpoint runs in this state. In .NET, this can
    /// still be the rest of an asynchronous method.</para>
    /// </summary>
    internal void InternalCallOnPause()
    {
        ValidateRunsInMainThread();
        _isRunning = false;
    }

    /// <summary>
    /// Internal method which is called by the RpcService implementation to stop the RpcEndpoint.
    /// </summary>
    /// <returns>Task which is completed once all post stop actions are completed. If an error occurs this
    /// task fails</returns>
    internal Task InternalCallOnStop()
    {
        ValidateRunsInMainThread();
        CloseResources();
        try
        {
            return OnStop()
                ?? throw new InvalidOperationException($"{GetType()}.{nameof(OnStop)} returned null.");
        }
        finally
        {
            _isRunning = false;
        }
    }

    /// <summary>
    /// Internal method which is called by the RpcService implementation when the endpoint has terminated.
    ///
    /// <para>PORT NOTE: Java does not close the registered resources of an endpoint that was never started,
    /// or whose <see cref="OnStart"/> has failed.</para>
    /// </summary>
    internal void InternalCallOnTermination()
    {
        ValidateRunsInMainThread();
        CloseResources();
        _isRunning = false;
    }

    private void CloseResources() => _resourceRegistry.Dispose();

    /// <summary>
    /// Register the given closeable resource. It is closed before <see cref="OnStop"/> is called.
    /// </summary>
    /// <param name="closeableResource">the given closeable resource</param>
    /// <exception cref="FlinkRuntimeException">if the endpoint has already been stopped. The resource is
    /// closed then.</exception>
    protected void RegisterResource(IDisposable closeableResource)
    {
        try
        {
            _resourceRegistry.RegisterCloseable(closeableResource);
        }
        catch (IOException e)
        {
            throw new FlinkRuntimeException($"Registry closeable resource {closeableResource} fail", e);
        }
    }

    /// <summary>
    /// Unregister the given closeable resource.
    /// </summary>
    /// <param name="closeableResource">the given closeable resource</param>
    /// <returns>true if the given resource unregister successful, otherwise false</returns>
    protected bool UnregisterResource(IDisposable closeableResource) =>
        _resourceRegistry.UnregisterCloseable(closeableResource);

    /// <summary>
    /// User overridable callback which is called when the endpoint is being shut down.
    ///
    /// <para>The method is guaranteed to be executed in the main thread context and can be used to clean up
    /// internal state.</para>
    ///
    /// <para>IMPORTANT: This method should never be called directly by the user.</para>
    /// </summary>
    /// <returns>Task which is completed once all post stop actions are completed. If an error occurs this
    /// task fails</returns>
    protected virtual Task OnStop() => Task.CompletedTask;

    /// <summary>
    /// Triggers the shut down of the rpc endpoint. The shut down is executed asynchronously.
    /// </summary>
    /// <returns>the <see cref="TerminationFuture"/>, to wait on the completion of the shut down</returns>
    public Task CloseAsync()
    {
        RpcService.StopServer(RpcServer);
        return TerminationFuture;
    }

    // ------------------------------------------------------------------------
    //  Basic RPC endpoint properties
    // ------------------------------------------------------------------------

    /// <summary>
    /// Returns a self gateway of the specified type which can be used to issue asynchronous calls against the
    /// RpcEndpoint.
    ///
    /// <para>IMPORTANT: The self gateway type must be implemented by the RpcEndpoint. Otherwise the method
    /// will fail.</para>
    /// </summary>
    /// <typeparam name="TGateway">type of the self gateway to create</typeparam>
    /// <returns>Self gateway of the specified type which can be used to issue asynchronous rpcs</returns>
    /// <exception cref="InvalidCastException">if the endpoint does not implement the type</exception>
    public TGateway GetSelfGateway<TGateway>()
        where TGateway : class, IRpcGateway => RpcService.GetSelfGateway<TGateway>(RpcServer);

    /// <summary>
    /// The address of the underlying RPC endpoint. The address should be fully qualified so that a remote
    /// system can connect to this RPC endpoint via this address.
    /// </summary>
    public string Address => RpcServer.Address;

    /// <summary>The hostname on which the RPC endpoint is running.</summary>
    public string Hostname => RpcServer.Hostname;

    /// <summary>
    /// The main thread execution context. It can be used to execute tasks in the main thread of the
    /// underlying RPC endpoint.
    /// </summary>
    protected IComponentMainThreadExecutor MainThreadExecutor => _mainThreadExecutor;

    /// <summary>The endpoint's RPC service.</summary>
    public IRpcService RpcService { get; }

    /// <summary>
    /// A task which is completed when the rpc endpoint has been terminated. In case of a failure, this task
    /// has the occurring exception.
    /// </summary>
    public Task TerminationFuture => RpcServer.TerminationFuture;

    // ------------------------------------------------------------------------
    //  Asynchronous executions
    // ------------------------------------------------------------------------

    /// <summary>
    /// Execute the action in the main thread of the underlying RPC endpoint.
    /// </summary>
    /// <param name="runnable">Action to be executed in the main thread of the underlying RPC endpoint</param>
    protected void RunAsync(Action runnable) => RpcServer.RunAsync(runnable);

    /// <summary>
    /// Execute the action in the main thread of the underlying RPC endpoint, after the given delay.
    /// </summary>
    /// <param name="runnable">Action to be executed</param>
    /// <param name="delay">The delay after which the action will be executed</param>
    protected void ScheduleRunAsync(Action runnable, TimeSpan delay) =>
        RpcServer.ScheduleRunAsync(runnable, delay);

    /// <summary>
    /// Execute the function in the main thread of the underlying RPC service, returning a task for its
    /// result. If the function is not completed within the given timeout, then the task will be failed with a
    /// <see cref="TimeoutException"/>.
    /// </summary>
    /// <param name="callable">Function to be executed in the main thread of the underlying rpc server</param>
    /// <param name="timeout">Timeout for the function to be completed</param>
    /// <typeparam name="T">Return type of the function</typeparam>
    /// <returns>Task for the result of the function.</returns>
    protected Task<T> CallAsync<T>(Func<T> callable, TimeSpan timeout) =>
        RpcServer.CallAsync(callable, timeout);

    /// <summary>
    /// Execute the asynchronous function in the main thread of the underlying RPC service, returning a task
    /// for its result. If the function is not completed within the given timeout, then the task will be
    /// failed with a <see cref="TimeoutException"/>.
    /// </summary>
    /// <param name="callable">Function to be executed in the main thread of the underlying rpc server</param>
    /// <param name="timeout">Timeout for the function to be completed</param>
    /// <typeparam name="T">Type of the function's result</typeparam>
    /// <returns>Task for the result of the function.</returns>
    protected Task<T> CallAsync<T>(Func<Task<T>> callable, TimeSpan timeout) =>
        RpcServer.CallAsync(callable, timeout);

    /// <summary>
    /// Execute the asynchronous function in the main thread of the underlying RPC service, returning a task
    /// that completes with it. If the function is not completed within the given timeout, then the task will
    /// be failed with a <see cref="TimeoutException"/>.
    /// </summary>
    /// <param name="callable">Function to be executed in the main thread of the underlying rpc server</param>
    /// <param name="timeout">Timeout for the function to be completed</param>
    protected Task CallAsync(Func<Task> callable, TimeSpan timeout) =>
        RpcServer.CallAsync(callable, timeout);

    // ------------------------------------------------------------------------
    //  Main Thread Validation
    // ------------------------------------------------------------------------

    /// <summary>
    /// Validates that the method call happens in the RPC endpoint's main thread.
    ///
    /// <para>This can be used for additional checks, like</para>
    ///
    /// <code>
    /// protected void ConcurrencyCriticalMethod()
    /// {
    ///     ValidateRunsInMainThread();
    ///
    ///     // some critical stuff
    /// }
    /// </code>
    ///
    /// <para>PORT NOTE: Java only checks this when assertions are enabled, such as when running tests.</para>
    /// </summary>
    /// <exception cref="InvalidOperationException">if it does not</exception>
    public void ValidateRunsInMainThread()
    {
        Thread? expected = _currentMainThread;
        if (expected != Thread.CurrentThread)
        {
            throw new InvalidOperationException(
                $"Violation of main thread constraint detected: expected <{Describe(expected)}> but running "
                + $"in <{Describe(Thread.CurrentThread)}>.");
        }

        static string Describe(Thread? thread) =>
            thread is null ? "null" : $"{thread.Name ?? "Thread"} #{thread.ManagedThreadId}";
    }

    /// <summary>Whether the current thread is the endpoint's main thread.</summary>
    internal bool IsInMainThread => _currentMainThread == Thread.CurrentThread;

    /// <summary>The current thread executes a method of the endpoint from now on, until
    /// <see cref="ExitMainThread"/> is called.</summary>
    internal void EnterMainThread() => _currentMainThread = Thread.CurrentThread;

    internal void ExitMainThread() => _currentMainThread = null;

    /// <summary>
    /// Validate whether all the resources are closed.
    /// </summary>
    /// <returns>true if all the resources are closed, otherwise false</returns>
    internal bool ValidateResourceClosed() =>
        _mainThreadExecutor.ValidateScheduledExecutorClosed() && _resourceRegistry.IsClosed;
}
