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
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.JobGraphs.Tasks;
using FlinkNet.Runtime.Operators.Coordination;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util.Concurrent;

namespace FlinkNet.Tests.Runtime.TaskManager;

/// <summary>An invokable that does what a test has defined with an <see cref="InvokableBehavior"/>.</summary>
public sealed class TestInvokable : ITaskInvokable, ICheckpointableTask, ICoordinatedTask
{
    private readonly InvokableBehavior _behavior;

    public TestInvokable(IEnvironment environment)
    {
        Environment = environment;
        _behavior = InvokableBehavior.Get(environment.ExecutionId);
        _behavior.OnCreate?.Invoke(this);
    }

    public IEnvironment Environment { get; }

    public bool IsUsingNonBlockingInput => _behavior.IsUsingNonBlockingInput;

    public void Restore() => _behavior.OnRestore?.Invoke(this);

    public void Invoke() => _behavior.OnInvoke?.Invoke(this);

    public void CleanUp(Exception? throwable)
    {
        _behavior.CleanUps.Enqueue(throwable);
        _behavior.OnCleanUp?.Invoke(this);
    }

    public void Cancel()
    {
        _behavior.Cancellations.Enqueue(Thread.CurrentThread);
        _behavior.OnCancel?.Invoke(this);
    }

    public void MaybeInterruptOnCancel(Thread toInterrupt, string? taskName, long? timeout)
    {
        _behavior.Interruptions.Enqueue((taskName, timeout));
        Interruption.Interrupt(toInterrupt);
    }

    public Task<bool> TriggerCheckpointAsync(
        CheckpointMetaData checkpointMetaData, CheckpointOptions checkpointOptions) =>
        _behavior.OnTriggerCheckpoint?.Invoke(checkpointMetaData) ?? Task.FromResult(true);

    public void TriggerCheckpointOnBarrier(
        CheckpointMetaData checkpointMetaData,
        CheckpointOptions checkpointOptions,
        CheckpointMetricsBuilder checkpointMetrics) =>
        throw new NotSupportedException("Should not be called");

    public void AbortCheckpointOnBarrier(long checkpointId, CheckpointException cause) =>
        throw new NotSupportedException("Should not be called");

    public Task NotifyCheckpointCompleteAsync(long checkpointId) => Notify($"complete {checkpointId}");

    public Task NotifyCheckpointAbortAsync(long checkpointId, long latestCompletedCheckpointId) =>
        Notify($"abort {checkpointId}, latest {latestCompletedCheckpointId}");

    public Task NotifyCheckpointSubsumedAsync(long checkpointId) => Notify($"subsume {checkpointId}");

    public void DispatchOperatorEvent(OperatorID @operator, IOperatorEvent @event) =>
        _behavior.OnOperatorEvent?.Invoke(@operator, @event);

    private Task Notify(string notification)
    {
        _behavior.OnNotification?.Invoke(notification);
        return Task.CompletedTask;
    }
}

/// <summary>What a <see cref="TestInvokable"/> does, and what has happened to it.</summary>
public sealed class InvokableBehavior
{
    private static readonly ConcurrentDictionary<ExecutionAttemptID, InvokableBehavior> Behaviors = [];

    public Action<TestInvokable>? OnCreate { get; init; }

    public Action<TestInvokable>? OnRestore { get; init; }

    public Action<TestInvokable>? OnInvoke { get; init; }

    public Action<TestInvokable>? OnCleanUp { get; init; }

    public Action<TestInvokable>? OnCancel { get; init; }

    public Func<CheckpointMetaData, Task<bool>?>? OnTriggerCheckpoint { get; init; }

    /// <summary>Is called if a checkpoint is complete, aborted or subsumed.</summary>
    public Action<string>? OnNotification { get; init; }

    public Action<OperatorID, IOperatorEvent>? OnOperatorEvent { get; init; }

    public bool IsUsingNonBlockingInput { get; init; }

    /// <summary>The exceptions with which the invokable has been cleaned up, or null after it has ended
    /// normally.</summary>
    public ConcurrentQueue<Exception?> CleanUps { get; } = new();

    /// <summary>The threads that have cancelled the invokable.</summary>
    public ConcurrentQueue<Thread> Cancellations { get; } = new();

    /// <summary>What the interruptions of the invokable's thread have logged.</summary>
    public ConcurrentQueue<(string? TaskName, long? Timeout)> Interruptions { get; } = new();

    /// <summary>Is set as soon as the invokable has reached the place at which it waits.</summary>
    public ManualResetEventSlim Reached { get; } = new();

    /// <summary>Lets the invokable go on.</summary>
    public ManualResetEventSlim Continue { get; } = new();

    /// <summary>Makes the invokable of this execution behave like this.</summary>
    public void Register(ExecutionAttemptID executionId) => Behaviors[executionId] = this;

    public static InvokableBehavior Get(ExecutionAttemptID executionId) => Behaviors[executionId];

    /// <summary>Tells the test that the invokable has come this far.</summary>
    public void Reach() => Reached.Set();

    /// <summary>Waits until the thread of the task is interrupted.</summary>
    public void Block()
    {
        Reach();
        Thread.Sleep(Timeout.Infinite);
    }

    /// <summary>Waits until the test lets the invokable go on.</summary>
    public void WaitForContinue()
    {
        Reach();
        Continue.Wait();
    }

    /// <summary>Waits until the test lets the invokable go on. An interruption does not change
    /// this.</summary>
    public void WaitForContinueUninterruptibly()
    {
        Reach();
        while (true)
        {
            try
            {
                Continue.Wait();
                return;
            }
            catch (ThreadInterruptedException)
            {
                // make sure that the interrupt call does not grab us out of the lock early
            }
        }
    }

    /// <summary>Waits in the thread of the test until the invokable has come so far.</summary>
    public void WaitUntilReached() => Reached.WaitOrTimeout();
}
