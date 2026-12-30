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

namespace FlinkNet.Runtime.Io.Network.Api;

/// <summary>
/// This event indicates there will be no more data records in a subpartition. There still might be other
/// events, in particular <see cref="CheckpointBarrier">CheckpointBarriers</see> traveling. The
/// <see cref="EndOfData"/> is acknowledged by the downstream task. That way we can safely assume the
/// downstream task has consumed all the produced records and therefore we can perform a final checkpoint for
/// the upstream task.
/// </summary>
/// <seealso href="https://cwiki.apache.org/confluence/x/mw-ZCQ">FLIP-147</seealso>
public sealed class EndOfData(StopMode mode) : RuntimeEvent
{
    public StopMode StopMode { get; } = mode;

    public override bool Equals(object? obj) => obj is EndOfData that && StopMode == that.StopMode;

    public override int GetHashCode() => HashCode.Combine(StopMode);

    public override string ToString() => "EndOfData{mode=" + StopMode + '}';
}
