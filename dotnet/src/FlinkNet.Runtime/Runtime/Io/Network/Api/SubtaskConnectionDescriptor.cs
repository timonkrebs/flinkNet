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

using System.Globalization;
using FlinkNet.Runtime.Event;

namespace FlinkNet.Runtime.Io.Network.Api;

/// <summary>
/// An event that is used to (de)multiplex old channels over the same new channel.
///
/// <para>During unaligned checkpoint recovery, if there is a rescaling, channels from the previous run may
/// not be available anymore for restoring the data. In that case, the data of several old channels is sent
/// over the same new channel through multiplexing. Each buffer is following this
/// <c>SubtaskConnectionDescriptor</c> such that the receiver can demultiplex them.</para>
/// </summary>
public sealed class SubtaskConnectionDescriptor(int inputSubtaskIndex, int outputSubtaskIndex) : RuntimeEvent
{
    public int InputSubtaskIndex { get; } = inputSubtaskIndex;

    public int OutputSubtaskIndex { get; } = outputSubtaskIndex;

    public override bool Equals(object? obj) =>
        obj is SubtaskConnectionDescriptor that
            && InputSubtaskIndex == that.InputSubtaskIndex
            && OutputSubtaskIndex == that.OutputSubtaskIndex;

    public override int GetHashCode() => HashCode.Combine(InputSubtaskIndex, OutputSubtaskIndex);

    public override string ToString() =>
        string.Create(
            CultureInfo.InvariantCulture,
            $"SubtaskConnectionDescriptor{{inputSubtaskIndex={InputSubtaskIndex}, "
                + $"outputSubtaskIndex={OutputSubtaskIndex}}}");
}
