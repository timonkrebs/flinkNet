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

namespace FlinkNet.Util.Concurrent;

/// <summary>
/// An action that is executed at a later time, for example a timer.
///
/// <para>PORT NOTE: stands in for Java's <c>ScheduledFuture</c>, since a <see cref="Task"/> cannot be
/// cancelled by the code that waits for it.</para>
/// </summary>
[PublicEvolving]
public interface IScheduledFuture
{
    /// <summary>Completes when the action has been executed or cancelled. If the action has failed, this
    /// task has its exception.</summary>
    Task Completion { get; }

    /// <summary>
    /// Cancels the action. An action that is already running is not interrupted.
    /// </summary>
    /// <returns>Whether the action has been cancelled. This is not the case if it has already been
    /// executed.</returns>
    bool Cancel();
}

/// <summary>
/// A function that is executed at a later time.
/// </summary>
/// <typeparam name="T">The type of its result</typeparam>
[PublicEvolving]
public interface IScheduledFuture<T> : IScheduledFuture
{
    /// <summary>Completes with the result when the function has been executed. If the function has failed,
    /// this task has its exception.</summary>
    new Task<T> Completion { get; }

    Task IScheduledFuture.Completion => Completion;
}
