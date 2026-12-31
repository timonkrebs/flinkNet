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

using FlinkNet.Api.Common.Operators;
using FlinkNet.Runtime.Execution;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Streaming.Runtime.Tasks.Mailbox;
using FlinkNet.Tests.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util.Concurrent;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

/// <summary>
/// A <see cref="StreamTask"/> that runs in a thread of its own, as in a TaskManager. Port of Java's
/// <c>StreamTaskTestHarness</c>.
///
/// <para>The test may only read the outputs while the task does nothing, or after its end.</para>
/// </summary>
/// <typeparam name="TTask">The type of the task.</typeparam>
public sealed class RunningTask<TTask> : StreamTaskTestHarness
    where TTask : StreamTask
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);

    private readonly TaskCompletionSource<TTask> _task =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private readonly TaskCompletionSource _completion =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private readonly Thread _thread;

    internal RunningTask(
        Func<IEnvironment, TTask> createTask,
        TestEnvironment environment,
        IReadOnlyList<StreamTestSingleInputGate> inputGates,
        IReadOnlyList<List<object>> outputs)
        : base(environment, inputGates, outputs)
    {
        _thread = new Thread(() => Run(createTask)) { IsBackground = true, Name = "Tested task" };
        _thread.Start();
    }

    /// <summary>The task. Waits until it is created.</summary>
    public TTask Task => _task.Task.WaitAsync(Limit).GetAwaiter().GetResult();

    /// <summary>Is done when the task has ended, and has the exception with which it has failed.</summary>
    public Task Completion => _completion.Task;

    public bool IsAlive => _thread.IsAlive;

    /// <summary>Waits until all operators of the task are open.</summary>
    public void WaitUntilRunning() => WaitUntil(() => Task.IsRunning);

    /// <summary>Waits until the task has processed everything that it has got so far.</summary>
    public void WaitForInputProcessing()
    {
        WaitUntil(() => InputGates.All(gate => gate.HasNothingToRead()));
        WaitUntil(IsIdle);
    }

    /// <summary>Interrupts the thread of the task, as a TaskManager does it after it has cancelled the
    /// task.</summary>
    public void Interrupt() => Interruption.Interrupt(_thread);

    private bool IsIdle()
    {
        MailboxProcessor mailboxProcessor = Task.MailboxProcessor;
        IMailboxExecutor executor = mailboxProcessor.GetMainMailboxExecutor();
        var isIdle = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            executor.Execute(
                () => isIdle.SetResult(!mailboxProcessor.IsDefaultActionAvailable),
                "query-whether-processInput-has-suspend-itself");
        }
        catch (ITaskMailbox.MailboxClosedException)
        {
            return false;
        }

        // the mail is lost if the task fails
        return System.Threading.Tasks.Task.WhenAny(isIdle.Task, _completion.Task).WaitAsync(Limit)
                .GetAwaiter().GetResult() == isIdle.Task
            && isIdle.Task.GetAwaiter().GetResult();
    }

    private void WaitUntil(Func<bool> condition)
    {
        DateTime end = DateTime.UtcNow + Limit;
        while (!condition())
        {
            if (_completion.Task.IsCompleted)
            {
                _completion.Task.GetAwaiter().GetResult();
                throw new InvalidOperationException("The task has already ended.");
            }

            if (DateTime.UtcNow > end)
            {
                throw new TimeoutException("The condition is not met.");
            }

            Thread.Sleep(1);
        }
    }

    private void Run(Func<IEnvironment, TTask> createTask)
    {
        try
        {
            TTask task = createTask(Environment);
            _task.SetResult(task);
            Exception? failure = null;
            try
            {
                task.Restore();
                task.Invoke();
            }
            catch (Exception e)
            {
                failure = e;
                throw;
            }
            finally
            {
                task.CleanUp(failure);
            }

            _completion.SetResult();
        }
        catch (Exception e)
        {
            _task.TrySetException(e);
            _completion.SetException(e);
        }
    }
}
