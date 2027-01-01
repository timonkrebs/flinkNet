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
using FlinkNet.Api.Common.Operators;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Util.Clocks;
using FlinkNet.Util.Concurrent;

namespace FlinkNet.Streaming.Runtime.Io.Checkpointing;

/// <summary>Utility for barrier alignment.</summary>
[Internal]
public static class BarrierAlignmentUtil
{
    /// <summary>Registers a task to be executed some time later.</summary>
    /// <param name="task">the task to submit</param>
    /// <param name="delay">how long after the delay to execute the task</param>
    /// <returns>an action that cancels the task</returns>
    public delegate Action DelayableTimer(Action task, TimeSpan delay);

    /// <summary>Calculates in how many milliseconds a checkpoint should become unaligned.</summary>
    public static long GetTimerDelay(Clock clock, CheckpointBarrier announcedBarrier)
    {
        long timePassedSinceCheckpointStart = clock.AbsoluteTimeMillis() - announcedBarrier.Timestamp;
        return Math.Max(
            announcedBarrier.CheckpointOptions.AlignedCheckpointTimeout - timePassedSinceCheckpointStart, 0);
    }

    public static DelayableTimer CreateRegisterTimerCallback(
        IMailboxExecutor mailboxExecutor, ITimerService timerService) =>
        (task, delay) =>
        {
            IScheduledFuture scheduledFuture = timerService.RegisterTimer(
                timerService.GetCurrentProcessingTime() + (long)delay.TotalMilliseconds,
                _ => mailboxExecutor.Execute(task, "Execute checkpoint barrier handler delayed action"));
            return () => scheduledFuture.Cancel();
        };
}
