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
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;

namespace FlinkNet.Streaming.Runtime.WatermarkStatuses;

/// <summary>
/// A Watermark Status element informs stream tasks whether or not they should continue to expect watermarks
/// from the input stream that sent them. There are 2 kinds of status, namely <see cref="Idle"/> and
/// <see cref="Active"/>. Watermark Status elements are generated at the sources, and may be propagated
/// through the tasks of the topology. They directly infer the current status of the emitting task; a task
/// emits an <see cref="Idle"/> if it will temporarily halt to emit any watermarks (i.e. is idle), and emits
/// an <see cref="Active"/> once it resumes to do so (i.e. is active). Tasks are responsible for propagating
/// their status further downstream once they toggle between being idle and active. The cases that source
/// tasks and downstream tasks are considered either idle or active is explained below:
///
/// <list type="bullet">
/// <item><description>Source tasks: A source task is considered to be idle if its head operator will not emit
/// watermarks for an indefinite amount of time. This is the case, for example, for Flink's Kafka Consumer,
/// where sources might initially have no assigned partitions to read from, or no records can be read from the
/// assigned partitions. Once the head operator detects that it will resume emitting data, the source task is
/// considered to be active. The operators of sources are responsible for toggling the status of the
/// containing source task and ensuring that no watermarks will be emitted while the task is
/// idle.</description></item>
/// <item><description>Downstream tasks: a downstream task is considered to be idle if all its input streams
/// are idle, i.e. the last received Watermark Status element from all input streams is an <see cref="Idle"/>.
/// As long as one of its input streams is active, i.e. the last received Watermark Status element from the
/// input stream is <see cref="Active"/>, the task is active.</description></item>
/// </list>
///
/// <para>Watermark Status elements received at downstream tasks also affect and control how their operators
/// process and advance their watermarks. The below describes the effects (the logic is implemented as a
/// <see cref="StatusWatermarkValve"/> which downstream tasks should use for such purposes):</para>
///
/// <list type="bullet">
/// <item><description>Since there may be watermark generators that might produce watermarks anywhere in the
/// middle of topologies regardless of whether there are input data at the operator, the current status of the
/// task must be checked before forwarding watermarks emitted from an operator. If the status is actually
/// idle, the watermark must be blocked.</description></item>
/// <item><description>For downstream tasks with multiple input streams, the watermarks of input streams that
/// are temporarily idle, or has resumed to be active but its watermark is behind the overall min watermark of
/// the operator, should not be accounted for when deciding whether or not to advance the watermark and
/// propagated through the operator chain.</description></item>
/// </list>
///
/// <para>Note that to notify downstream tasks that a source task is permanently closed and will no longer
/// send any more elements, the source should still send a <see cref="Watermark.MaxWatermark"/> instead of
/// <see cref="Idle"/>. Watermark Status elements only serve as markers for temporary status.</para>
/// </summary>
[Internal]
public sealed class WatermarkStatus : StreamElement
{
    public const int IdleStatus = -1;

    public const int ActiveStatus = 0;

    public static readonly WatermarkStatus Idle = new(IdleStatus);

    public static readonly WatermarkStatus Active = new(ActiveStatus);

    public WatermarkStatus(int status)
    {
        if (status is not (IdleStatus or ActiveStatus))
        {
            throw new ArgumentException(
                $"Invalid status value for WatermarkStatus; allowed values are {ActiveStatus} (for ACTIVE) "
                    + $"and {IdleStatus} (for IDLE).");
        }

        Status = status;
    }

    public int Status { get; }

    public bool IsIdle => Status == IdleStatus;

    public bool IsActive => !IsIdle;

    public override bool Equals(object? obj) => obj is WatermarkStatus that && Status == that.Status;

    public override int GetHashCode() => Status;

    public override string ToString() => $"WatermarkStatus({(IsActive ? "ACTIVE" : "IDLE")})";
}
