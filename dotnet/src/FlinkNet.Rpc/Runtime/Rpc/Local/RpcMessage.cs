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

using FlinkNet.Configuration;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.Rpc.Exceptions;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Rpc.Local;

/// <summary>Something that an endpoint has to execute in its main thread.</summary>
internal abstract class RpcMessage
{
    /// <summary>The <see cref="FencingToken"/> of messages that an endpoint sends to itself.</summary>
    public static readonly object OwnToken = new();

    protected static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(LocalRpcServer));

    /// <summary>The token of the sender. A fenced endpoint only executes the message if it is its
    /// own.</summary>
    public required object? FencingToken { get; init; }

    /// <summary>Whether the sender waits for an answer.</summary>
    public virtual bool HasSender => false;

    /// <summary>Executes the message in the main thread. If the sender waits for an answer, it gets the
    /// exceptions.</summary>
    public abstract void Execute(LocalRpcServer server, RpcEndpoint endpoint);

    /// <summary>Called instead of <see cref="Execute"/> if the message cannot be executed.</summary>
    public abstract void Reject(Exception cause);

    /// <summary>A short description for logs and exceptions. It does not contain the arguments of a call,
    /// since these can be confidential.</summary>
    public abstract override string ToString();
}

/// <summary>An action that nobody waits for.</summary>
/// <param name="runnable">The action</param>
/// <param name="dueTime">When to execute it (see <see cref="TimerThread.GetDueTime"/>), or null to execute it
/// right away</param>
internal sealed class RunAsyncMessage(Action runnable, long? dueTime) : RpcMessage
{
    public override void Execute(LocalRpcServer server, RpcEndpoint endpoint)
    {
        if (dueTime is { } time && time > TimerThread.GetDueTime(TimeSpan.Zero))
        {
            server.SendAt(time, this);
            return;
        }
        runnable();
    }

    /// <summary>Cancels a task of the <see cref="MainThreadExecutor"/>, so that nobody waits for it
    /// forever.</summary>
    public override void Reject(Exception cause) => (runnable.Target as ScheduledTask)?.Cancel();

    public override string ToString() => $"RunAsync({runnable.Method.DeclaringType}.{runnable.Method.Name})";
}

/// <summary>A message whose sender waits for the answer.</summary>
/// <typeparam name="T">The type of the answer</typeparam>
internal abstract class RpcCall<T> : RpcMessage
{
    private readonly TaskCompletionSource<T> _answer =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private CallTimeout? _timeout;

    public Task<T> Answer => _answer.Task;

    public override bool HasSender => true;

    /// <summary>Fails the call if there is no answer in time, or if the service is closed first.</summary>
    /// <param name="timer">Waits for the timeout</param>
    /// <param name="timeout">How long to wait for the answer</param>
    /// <param name="recipient">The address of the endpoint</param>
    /// <param name="callStack">Where the call comes from</param>
    public void StartTimeout(TimerThread timer, TimeSpan timeout, string recipient, CallStack? callStack)
    {
        _timeout = new CallTimeout(this, timeout, recipient, callStack);
        timer.TryAdd(_timeout, timeout == Timeout.InfiniteTimeSpan ? TimeSpan.MaxValue : timeout);
    }

    public override void Reject(Exception cause) => Complete(_answer.TrySetException(cause));

    protected void SetAnswer(T answer) => Complete(_answer.TrySetResult(answer));

    /// <summary>Completes this call with the result or the exception of a task.</summary>
    /// <param name="task">The task, which can also be one that is still running</param>
    protected void SetAnswer(Task? task)
    {
        if (task is null)
        {
            // PORT NOTE: in Java, the answer is null then, which is not possible for all types in .NET.
            Reject(new InvalidOperationException($"{this} returned null instead of a task."));
        }
        else if (task.IsCompleted)
        {
            SetAnswerOfCompleted(task);
        }
        else
        {
            task.ContinueWith(
                static (completed, call) => ((RpcCall<T>)call!).SetAnswerOfCompleted(completed),
                this,
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
        }
    }

    private void SetAnswerOfCompleted(Task task)
    {
        if (task.IsFaulted)
        {
            Complete(_answer.TrySetException(task.Exception!.InnerExceptions));
        }
        else if (task.IsCanceled)
        {
            Complete(_answer.TrySetCanceled(new TaskCanceledException(task).CancellationToken));
        }
        else
        {
            SetAnswer(task is Task<T> withResult ? withResult.Result : default!);
        }
    }

    private void Complete(bool isFirst)
    {
        if (isFirst)
        {
            _timeout?.Remove();
        }
    }

    private sealed class CallTimeout(
        RpcCall<T> call, TimeSpan timeout, string recipient, CallStack? callStack) : TimerThread.Entry
    {
        // Released when the call has been answered, since the timer can keep this object for longer
        private RpcCall<T>? _call = call;
        private CallStack? _callStack = callStack;

        public void Remove()
        {
            if (TryRemove())
            {
                _call = null;
                _callStack = null;
            }
        }

        protected internal override void OnDue() =>
            _call!.Reject(
                WithCallStack(
                    new TimeoutException(
                        $"Invocation of [{_call}] at recipient [{recipient}] timed out after {timeout}. This "
                        + "is usually because the recipient needs more time for responding, due to problems "
                        + "like a slow machine, or because something blocks its main thread. If it needs "
                        + $"more time, you can try to increase {RpcOptions.AskTimeoutDuration.Key}.")));

        // PORT NOTE: in Java, whoever waits for the answer can wait forever in this case.
        protected internal override void OnClosed() =>
            _call!.Reject(
                WithCallStack(new RecipientUnreachableException("unknown", recipient, _call.ToString())));

        private Exception WithCallStack(Exception exception)
        {
            _callStack?.AddTo(exception);
            return exception;
        }
    }
}

/// <summary>A function whose result the sender waits for.</summary>
internal sealed class CallAsyncMessage<T>(Func<T> callable) : RpcCall<T>
{
    public override void Execute(LocalRpcServer server, RpcEndpoint endpoint)
    {
        try
        {
            SetAnswer(callable());
        }
        catch (Exception e)
        {
            Reject(e);
        }
    }

    public override string ToString() => $"CallAsync({callable.Method.DeclaringType}.{callable.Method.Name})";
}

/// <summary>An asynchronous function whose result the sender waits for.</summary>
/// <typeparam name="T">The type of the task's result, or <see cref="object"/> if it has none</typeparam>
internal sealed class CallAsyncTaskMessage<T>(Func<Task> callable) : RpcCall<T>
{
    public override void Execute(LocalRpcServer server, RpcEndpoint endpoint)
    {
        try
        {
            SetAnswer(callable());
        }
        catch (Exception e)
        {
            Reject(e);
        }
    }

    public override string ToString() => $"CallAsync({callable.Method.DeclaringType}.{callable.Method.Name})";
}

/// <summary>A call of a gateway's method that has no result.</summary>
internal sealed class OneWayInvocation(RpcMethod method, object?[] arguments) : RpcMessage
{
    public override void Execute(LocalRpcServer server, RpcEndpoint endpoint)
    {
        try
        {
            method.Invoke(endpoint, arguments);
        }
        catch (Exception e)
        {
            Log.LogError(e, "Error while executing remote procedure call {Method}.", method);
        }
    }

    public override void Reject(Exception cause)
    {
    }

    public override string ToString() => $"RpcInvocation({method})";
}

/// <summary>A call of a gateway's method that has a result.</summary>
/// <typeparam name="T">The type of the result, or of the task's result</typeparam>
internal sealed class RpcInvocation<T>(RpcMethod method, object?[] arguments) : RpcCall<T>
{
    public override void Execute(LocalRpcServer server, RpcEndpoint endpoint)
    {
        object? result;
        try
        {
            result = method.Invoke(endpoint, arguments);
        }
        catch (Exception e)
        {
            Log.LogDebug(e, "Reporting back error thrown in remote procedure {Method}", method);
            Reject(e);
            return;
        }
        if (method.IsAsynchronous)
        {
            SetAnswer((Task?)result);
        }
        else
        {
            SetAnswer((T)result!);
        }
    }

    public override string ToString() => $"RpcInvocation({method})";
}
