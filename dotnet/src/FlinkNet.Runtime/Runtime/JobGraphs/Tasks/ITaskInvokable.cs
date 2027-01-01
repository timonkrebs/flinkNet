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

using FlinkNet.Annotations;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;

namespace FlinkNet.Runtime.JobGraphs.Tasks;

/// <summary>
/// An invokable part of the task.
///
/// <para>The TaskManager first calls the <see cref="Restore"/> method when executing a task. If the call
/// succeeds and the task isn't cancelled then TM proceeds to <see cref="Invoke"/>. All operations of the task
/// happen in these two methods (setting up input output stream readers and writers as well as the task's core
/// operation).</para>
///
/// <para>After that, <see cref="CleanUp"/> is called (regardless of an failures or cancellations during the
/// above calls).</para>
///
/// <para>Implementations must have a constructor with a single argument of type
/// <see cref="IEnvironment"/>.</para>
/// </summary>
/// <seealso cref="ICheckpointableTask"/>
/// <seealso cref="ICoordinatedTask"/>
[Internal]
public interface ITaskInvokable
{
    /// <summary>
    /// Starts the execution.
    ///
    /// <para>This method is called by the task manager when the actual execution of the task starts.</para>
    ///
    /// <para>All resources should be cleaned up by calling <see cref="CleanUp"/> after the method
    /// returns.</para>
    /// </summary>
    void Invoke();

    /// <summary>
    /// This method can be called before <see cref="Invoke"/> to restore an invokable object for the last
    /// valid state, if it has it.
    ///
    /// <para>If <see cref="Invoke"/> is not called after this method for some reason (e.g. task
    /// cancellation); then all resources should be cleaned up by calling <see cref="CleanUp"/> after the
    /// method returns.</para>
    /// </summary>
    void Restore();

    /// <summary>Cleanup any resources used in <see cref="Invoke"/> OR <see cref="Restore"/>. This method must
    /// be called regardless whether the aforementioned calls succeeded or failed.</summary>
    /// <param name="throwable">iff failure happened during the execution of <see cref="Restore"/> or
    /// <see cref="Invoke"/>, null otherwise. ATTENTION: <see cref="CancelTaskException"/> should not be
    /// treated as a failure.</param>
    void CleanUp(Exception? throwable);

    /// <summary>This method is called when a task is canceled either as a result of a user abort or an
    /// execution failure. It can be overwritten to respond to shut down the user code properly.</summary>
    void Cancel();

    /// <summary>true if blocking input such as <see cref="InputGate.GetNext"/> is used (as opposed to
    /// <see cref="InputGate.PollNext"/>. To be removed together with the DataSet API.</summary>
    bool IsUsingNonBlockingInput { get; }

    /// <summary>Checks whether the task should be interrupted during cancellation and if so, interrupts
    /// it.</summary>
    /// <param name="toInterrupt">the thread of the task</param>
    /// <param name="taskName">optional name of the task to log</param>
    /// <param name="timeout">optional timeout in milliseconds to log</param>
    void MaybeInterruptOnCancel(Thread toInterrupt, string? taskName, long? timeout);
}
