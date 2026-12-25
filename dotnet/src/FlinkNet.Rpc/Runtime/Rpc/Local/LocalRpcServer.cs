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

using System.Collections.Concurrent;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.Rpc.Exceptions;
using FlinkNet.Util;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Rpc.Local;

/// <summary>
/// Receives the messages for an <see cref="RpcEndpoint"/> and executes them one after the other: the calls of
/// its gateways, the actions that it sends to itself, and the code after an <c>await</c> of its methods.
///
/// <para>The endpoint has no thread of its own. If there are messages, one of the service's threads executes
/// them. This thread is the main thread for that time.</para>
///
/// <para>Calls are discarded as long as the endpoint has not been started, and rejected once it has
/// terminated.</para>
/// </summary>
internal sealed class LocalRpcServer : IRpcServer, IThreadPoolWorkItem
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(LocalRpcServer));

    private readonly LocalRpcService _service;
    private readonly RpcEndpoint _endpoint;
    private readonly IReadOnlyDictionary<string, string> _loggingContext;
    private readonly MainThreadContext _mainThreadContext;
    private readonly SendOrPostCallback _onMessage;
    private readonly ConcurrentDictionary<Type, object> _selfGateways = new();

    private readonly TaskCompletionSource _termination =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private readonly ConcurrentQueue<Mail> _mailbox = new();

    /// <summary>1 if a thread executes the mails, or is about to.</summary>
    private int _isScheduled;

    private int _isTerminationTriggered;

    /// <summary>The task of <see cref="RpcEndpoint.OnStop"/> once it has completed. The endpoint terminates
    /// then, before it executes further mails.</summary>
    private Task? _stopped;

    /// <summary>Only used in the main thread.</summary>
    private State _state = State.Stopped;

    public LocalRpcServer(
        LocalRpcService service, RpcEndpoint endpoint, IReadOnlyDictionary<string, string> loggingContext)
    {
        _service = service;
        _endpoint = endpoint;
        _loggingContext = loggingContext;
        _mainThreadContext = new MainThreadContext(this);
        _onMessage = message => OnMessage((RpcMessage)message!);
        Address = service.GetAddress(endpoint.EndpointId);
    }

    private enum State
    {
        /// <summary>The endpoint discards all calls.</summary>
        Stopped,

        /// <summary>The endpoint executes the calls.</summary>
        Started,

        /// <summary>The endpoint still executes calls, until <see cref="RpcEndpoint.OnStop"/> has
        /// completed.</summary>
        Terminating,

        /// <summary>The endpoint rejects all calls.</summary>
        Terminated,
    }

    public string Address { get; }

    public string Hostname => "localhost";

    public Task TerminationFuture => _termination.Task;

    public LocalRpcService Service => _service;

    public RpcEndpoint Endpoint => _endpoint;

    /// <summary>The fencing token of the endpoint, or null if it is not fenced.</summary>
    public object? FencingToken => (_endpoint as IFencedRpcEndpoint)?.FencingToken;

    /// <summary>The timeout of calls without a parameter for it.</summary>
    public TimeSpan DefaultTimeout => _service.Timeout;

    /// <summary>Whether someone has stopped the endpoint, or the whole service.</summary>
    public bool IsTerminationTriggered => Volatile.Read(ref _isTerminationTriggered) == 1;

    // ------------------------------------------------------------------------
    //  Sending messages, from any thread
    // ------------------------------------------------------------------------

    public void Start() => Send(_ => OnStart(), null);

    public void Stop() => Send(_ => OnStop(), null);

    /// <summary>Triggers the termination of the endpoint.</summary>
    /// <returns>false if this has already been done</returns>
    public bool Terminate()
    {
        if (Interlocked.Exchange(ref _isTerminationTriggered, 1) == 1)
        {
            return false;
        }
        Send(_ => OnTerminate(), null);
        return true;
    }

    public void RunAsync(Action runnable)
    {
        ArgumentNullException.ThrowIfNull(runnable);
        Send(new RunAsyncMessage(runnable, dueTime: null) { FencingToken = RpcMessage.OwnToken });
    }

    public void ScheduleRunAsync(Action runnable, TimeSpan delay)
    {
        ArgumentNullException.ThrowIfNull(runnable);
        ArgumentOutOfRangeException.ThrowIfLessThan(delay, TimeSpan.Zero);
        Send(
            new RunAsyncMessage(runnable, delay == TimeSpan.Zero ? null : TimerThread.GetDueTime(delay))
            {
                FencingToken = RpcMessage.OwnToken,
            });
    }

    public Task<T> CallAsync<T>(Func<T> callable, TimeSpan callTimeout)
    {
        ArgumentNullException.ThrowIfNull(callable);
        return Ask(new CallAsyncMessage<T>(callable) { FencingToken = RpcMessage.OwnToken }, callTimeout);
    }

    public Task<T> CallAsync<T>(Func<Task<T>> callable, TimeSpan callTimeout)
    {
        ArgumentNullException.ThrowIfNull(callable);
        return Ask(new CallAsyncTaskMessage<T>(callable) { FencingToken = RpcMessage.OwnToken }, callTimeout);
    }

    public Task CallAsync(Func<Task> callable, TimeSpan callTimeout)
    {
        ArgumentNullException.ThrowIfNull(callable);
        return Ask(
            new CallAsyncTaskMessage<object?>(callable) { FencingToken = RpcMessage.OwnToken }, callTimeout);
    }

    /// <summary>Sends a call to the endpoint.</summary>
    /// <returns>The answer</returns>
    public Task<T> Ask<T>(RpcCall<T> call, TimeSpan timeout)
    {
        if (timeout <= TimeSpan.Zero && timeout != Timeout.InfiniteTimeSpan)
        {
            return Task.FromException<T>(
                new ArgumentException(
                    $"Timeout length must be positive, message [{call}] not sent to [{Address}]."));
        }
        call.StartTimeout(
            _service.Timer, timeout, Address, _service.CaptureAskCallStack ? new CallStack() : null);
        Send(call);
        return call.Answer;
    }

    /// <summary>Sends a message to the endpoint.</summary>
    public void Send(RpcMessage message) => Send(_onMessage, message);

    /// <summary>Sends a message to the endpoint at the given time (see
    /// <see cref="TimerThread.GetDueTime"/>).</summary>
    public void SendAt(long dueTime, RpcMessage message) =>
        _service.Timer.TryAdd(new DelayedMessage(this, message), dueTime);

    private void Send(SendOrPostCallback callback, object? state)
    {
        _mailbox.Enqueue(new Mail(callback, state));
        ScheduleExecution();
    }

    // ------------------------------------------------------------------------
    //  Gateways
    // ------------------------------------------------------------------------

    /// <summary>Returns the gateway that the endpoint uses to call itself. It is always the same
    /// one.</summary>
    public TGateway GetSelfGateway<TGateway>()
        where TGateway : class, IRpcGateway =>
        (TGateway)_selfGateways.GetOrAdd(
            typeof(TGateway), _ => RpcGatewayProxy.Create<TGateway>(this, RpcMessage.OwnToken));

    // ------------------------------------------------------------------------
    //  Executing the mails
    // ------------------------------------------------------------------------

    private void ScheduleExecution()
    {
        if (Interlocked.CompareExchange(ref _isScheduled, 1, 0) == 0)
        {
            _service.Dispatcher.Execute(this);
        }
    }

    /// <summary>Executes the next mails. If there are more of them than the throughput, other endpoints are
    /// next before the rest is executed.</summary>
    void IThreadPoolWorkItem.Execute()
    {
        for (int i = 0; i < _service.Throughput; i++)
        {
            if (Interlocked.Exchange(ref _stopped, null) is { } stopped)
            {
                ExecuteInMainThread(new Mail(result => OnTerminated((Task)result!), stopped));
            }
            else if (_mailbox.TryDequeue(out Mail mail))
            {
                ExecuteInMainThread(mail);
            }
            else
            {
                break;
            }
        }

        // A mail that arrives from now on schedules the next execution. One that has arrived before has to be
        // seen here.
        Interlocked.Exchange(ref _isScheduled, 0);
        if (!_mailbox.IsEmpty || Volatile.Read(ref _stopped) is not null)
        {
            ScheduleExecution();
        }
    }

    private void ExecuteInMainThread(Mail mail)
    {
        ExecutionContext context = ExecutionContext.Capture()!;
        SynchronizationContext.SetSynchronizationContext(_mainThreadContext);
        _endpoint.EnterMainThread();
        try
        {
            using IDisposable? scope = MdcUtils.WithContext(_loggingContext);
            try
            {
                mail.Callback(mail.State);
            }
            catch (Exception e)
            {
                // PORT NOTE: in Java, an OutOfMemoryError ends the process. In .NET, it often only means that
                // a single array was too large.
                Log.LogError(e, "Caught exception while executing runnable in main thread.");
            }
        }
        finally
        {
            _endpoint.ExitMainThread();
            SynchronizationContext.SetSynchronizationContext(null);
            ExecutionContext.Restore(context);
        }
    }

    private void OnMessage(RpcMessage message)
    {
        switch (_state)
        {
            case State.Stopped:
                Log.LogInformation(
                    "The rpc endpoint {Endpoint} has not been started yet. Discarding message {Message} "
                    + "until processing is started.",
                    _endpoint.GetType(),
                    message);
                message.Reject(
                    new EndpointNotStartedException(
                        $"Discard message {message}, because the rpc endpoint {Address} has not been started "
                        + "yet."));
                break;
            case State.Terminated:
                if (!message.HasSender)
                {
                    Log.LogDebug(
                        "Could not deliver message {Message} with no sender to recipient {Recipient}. This "
                        + "indicates that the endpoint has terminated.",
                        message,
                        Address);
                }
                message.Reject(new RecipientUnreachableException("unknown", Address, message.ToString()));
                break;
            default:
                if (GetFencingError(message) is { } error)
                {
                    message.Reject(error);
                }
                else
                {
                    message.Execute(this, _endpoint);
                }
                break;
        }
    }

    /// <summary>Checks whether the message has the fencing token of the endpoint.</summary>
    /// <returns>null if it does</returns>
    private Exception? GetFencingError(RpcMessage message)
    {
        object? token = message.FencingToken;
        object? expected = FencingToken;
        if (token == RpcMessage.OwnToken || Equals(token, expected))
        {
            return null;
        }
        if (expected is null)
        {
            Log.LogWarning(
                "Ignoring message {Message} because it has a fencing token, but the rpc endpoint "
                + "{EndpointId} is not fenced.",
                message,
                _endpoint.EndpointId);
            return new UnknownMessageException(
                $"Ignoring message {message} because it has a fencing token, but the rpc endpoint {Address} "
                + "is not fenced.");
        }
        if (token is null)
        {
            Log.LogDebug("Ignoring message {Message} because it has no fencing token.", message);
            return new UnknownMessageException(
                $"Ignoring message {message} because it has no fencing token, but the rpc endpoint {Address} "
                + "is fenced. Connect with a fencing token to call it.");
        }
        Log.LogDebug(
            "Fencing token mismatch: Ignoring message {Message} because the fencing token {FencingToken} did "
            + "not match the expected fencing token {Expected}.",
            message,
            token,
            expected);
        return new FencingTokenException(
            $"Fencing token mismatch: Ignoring message {message} because the fencing token {token} did not "
            + $"match the expected fencing token {expected}.");
    }

    private void OnStart()
    {
        switch (_state)
        {
            case State.Stopped:
                _state = State.Started;
                try
                {
                    _endpoint.InternalCallOnStart();
                }
                catch (Exception e)
                {
                    OnTerminated(
                        Task.FromException(
                            new RpcException($"Could not start RpcEndpoint {_endpoint.EndpointId}.", e)));
                }
                break;
            case State.Terminating:
                LogInvalidTransition(State.Started);
                break;
        }
    }

    private void OnStop()
    {
        switch (_state)
        {
            case State.Started:
                _state = State.Stopped;
                _endpoint.InternalCallOnPause();
                break;
            case State.Terminating:
                LogInvalidTransition(State.Stopped);
                break;
        }
    }

    // PORT NOTE: in Java, the RPC service ends in this case, together with all its other endpoints.
    private void LogInvalidTransition(State target) =>
        Log.LogWarning(
            "The rpc endpoint {EndpointId} is currently in state {State} and cannot go into state {Target}.",
            _endpoint.EndpointId,
            _state,
            target);

    private void OnTerminate()
    {
        switch (_state)
        {
            case State.Stopped:
                OnTerminated(Task.CompletedTask);
                break;
            case State.Started:
                _state = State.Terminating;
                Task stopped;
                try
                {
                    stopped = _endpoint.InternalCallOnStop();
                }
                catch (Exception e)
                {
                    stopped = Task.FromException(
                        new RpcException($"Failure while stopping RpcEndpoint {_endpoint.EndpointId}.", e));
                }
                if (stopped.IsCompleted)
                {
                    OnTerminated(stopped);
                }
                else
                {
                    stopped.ContinueWith(
                        completed =>
                        {
                            Volatile.Write(ref _stopped, completed);
                            ScheduleExecution();
                        },
                        CancellationToken.None,
                        TaskContinuationOptions.ExecuteSynchronously,
                        TaskScheduler.Default);
                }
                break;
        }
    }

    /// <summary>The endpoint has terminated, and rejects all further calls.</summary>
    /// <param name="result">whether it has done so without errors</param>
    private void OnTerminated(Task result)
    {
        _state = State.Terminated;
        _endpoint.InternalCallOnTermination();
        _service.OnTerminated(this);
        if (result.IsCompletedSuccessfully)
        {
            Log.LogDebug("The RpcEndpoint {EndpointId} terminated successfully.", _endpoint.EndpointId);
            _termination.SetResult();
        }
        else
        {
            IReadOnlyCollection<Exception> causes =
                result.IsFaulted ? result.Exception.InnerExceptions : [new TaskCanceledException(result)];
            Log.LogInformation(causes.First(), "The RpcEndpoint {EndpointId} failed.", _endpoint.EndpointId);
            _termination.SetException(causes);
        }
    }

    /// <summary>A callback that is executed in the main thread.</summary>
    private readonly record struct Mail(SendOrPostCallback Callback, object? State);

    /// <summary>A message that is sent when it is due.</summary>
    private sealed class DelayedMessage(LocalRpcServer server, RpcMessage message) : TimerThread.Entry
    {
        protected internal override void OnDue() => server.Send(message);

        protected internal override void OnClosed()
        {
            // The endpoint has terminated, and would not execute the message any more
        }
    }

    /// <summary>
    /// Makes sure that the code after an <c>await</c> runs in the main thread again.
    ///
    /// <para>This is also the case if the endpoint has been stopped or has terminated in the meantime.
    /// Otherwise, the method would never end: it could not release its resources, and whoever waits for it
    /// would wait forever.</para>
    /// </summary>
    private sealed class MainThreadContext(LocalRpcServer server) : SynchronizationContext
    {
        public override void Post(SendOrPostCallback d, object? state) => server.Send(d, state);

        public override void Send(SendOrPostCallback d, object? state)
        {
            if (server._endpoint.IsInMainThread)
            {
                d(state);
                return;
            }
            var completion = new TaskCompletionSource();
            Post(
                _ =>
                {
                    try
                    {
                        d(state);
                        completion.SetResult();
                    }
                    catch (Exception e)
                    {
                        completion.SetException(e);
                    }
                },
                null);
            completion.Task.GetAwaiter().GetResult();
        }

        public override SynchronizationContext CreateCopy() => this;
    }
}
