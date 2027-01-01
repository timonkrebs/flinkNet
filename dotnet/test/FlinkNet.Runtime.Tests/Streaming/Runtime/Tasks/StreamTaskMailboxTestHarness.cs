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

using FlinkNet.Runtime.Event;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Tests.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Tests.TestUtils;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

/// <summary>
/// Test harness for testing a <see cref="StreamTask"/> step by step, in the thread of the test.
///
/// <para>It allows pushing elements and watermarks into the task.
/// <see cref="StreamTaskTestHarness.Output"/> has the emitted elements and events. You are free to modify
/// the list.</para>
/// </summary>
/// <typeparam name="TTask">The type of the task.</typeparam>
public sealed class StreamTaskMailboxTestHarness<TTask> : StreamTaskTestHarness, IDisposable
    where TTask : StreamTask
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);

    private bool _isCleanedUp;

    internal StreamTaskMailboxTestHarness(
        TTask task,
        TestEnvironment environment,
        IReadOnlyList<StreamTestSingleInputGate> inputGates,
        IReadOnlyList<List<object>> outputs)
        : base(environment, inputGates, outputs) => Task = task;

    public TTask Task { get; }

    /// <summary>Whether the task processes everything that is sent to it right away.</summary>
    public bool AutoProcess { get; set; } = true;

    public void ProcessElement(StreamElement element, int gate = 0, int channel = 0)
    {
        InputGates[gate].SendElement(element, channel);
        MaybeProcess();
    }

    public void ProcessEvent(AbstractEvent @event, int gate = 0, int channel = 0)
    {
        InputGates[gate].SendEvent(@event, channel);
        MaybeProcess();
    }

    private void MaybeProcess()
    {
        if (AutoProcess)
        {
            ProcessAll();
        }
    }

    /// <summary>Process until <paramref name="condition"/> is met.</summary>
    public void ProcessUntil(Func<bool> condition)
    {
        DateTime end = DateTime.UtcNow + Limit;
        while (!condition())
        {
            CheckTime(end);
            ProcessAll();
        }
    }

    /// <summary>Processes all records and mails that are available.</summary>
    public void ProcessAll()
    {
        DateTime end = DateTime.UtcNow + Limit;
        while (ProcessSingleStep())
        {
            CheckTime(end);
        }
    }

    private static void CheckTime(DateTime end)
    {
        if (DateTime.UtcNow > end)
        {
            throw new TimeoutException("The task does not come to the expected end.");
        }
    }

    /// <summary>Processes one mail, or one element of the input.</summary>
    /// <returns>whether there was something to do</returns>
    public bool ProcessSingleStep() => Task.IsMailboxLoopRunning && Task.RunMailboxStep();

    /// <summary>Ends all inputs, and processes everything that is left.</summary>
    public void WaitForTaskCompletion()
    {
        EndInput();
        ProcessAll();
    }

    /// <summary>Finishes the task after it has read all its inputs.</summary>
    public void FinishProcessing()
    {
        Task.AfterInvoke();
        CleanUp();
    }

    /// <summary>Closes everything that the task has opened.</summary>
    /// <param name="failure">Why the task has failed, or null if it has not.</param>
    public void CleanUp(Exception? failure = null)
    {
        _isCleanedUp = true;
        Task.CleanUp(failure);
    }

    /// <summary>Cancels the task if it isn't finished yet.</summary>
    public void Dispose()
    {
        if (!_isCleanedUp)
        {
            Task.Cancel();
            CleanUp();
        }
    }
}
