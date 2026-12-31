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

namespace FlinkNet.Streaming.Runtime.Tasks;

/// <summary>
/// A common timer service interface with life cycle methods.
///
/// <para>The registration of timers follows a life cycle of three phases:</para>
///
/// <list type="number">
/// <item><description>In the initial state, it accepts timer registrations and triggers when the time is
/// reached.</description></item>
/// <item><description>After calling <see cref="IProcessingTimeService.Quiesce"/>, further calls to register a
/// timer will not register any further timers, and will return a "dummy" future as a result. This is used for
/// clean shutdown, where currently firing timers are waited for and no future timers can be scheduled,
/// without causing hard exceptions.</description></item>
/// <item><description>After a call to <see cref="ShutdownService"/>, all calls to register a timer will
/// result in a hard exception.</description></item>
/// </list>
/// </summary>
[Internal]
public interface ITimerService : IProcessingTimeService
{
    /// <summary>Returns true if the service has been shut down, false otherwise.</summary>
    bool IsTerminated { get; }

    /// <summary>Shuts down and clean up the timer service provider hard and immediately. This does not wait
    /// for any timer to complete. Any further call to register a timer will result in a hard
    /// exception.</summary>
    void ShutdownService();

    /// <summary>Shuts down and clean up the timer service provider hard and immediately. This does not wait
    /// for any timer to complete. Any further call to register a timer will result in a hard exception. This
    /// call cannot be interrupted and will block until the shutdown is completed or the timeout is
    /// exceeded.</summary>
    /// <param name="timeoutMs">timeout for blocking on the service shutdown in milliseconds.</param>
    /// <returns>returns true iff the shutdown was completed.</returns>
    bool ShutdownServiceUninterruptible(long timeoutMs);
}
