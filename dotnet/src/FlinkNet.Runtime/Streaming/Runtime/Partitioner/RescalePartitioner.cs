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
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Plugable;
using FlinkNet.Streaming.Runtime.StreamRecords;

namespace FlinkNet.Streaming.Runtime.Partitioner;

/// <summary>
/// Partitioner that distributes the data equally by cycling through the output channels. This distributes
/// only to a subset of downstream nodes because the steps are connected point by point
/// (<see cref="IsPointwise"/>).
///
/// <para>The subset of downstream operations to which the upstream operation sends elements depends on the
/// degree of parallelism of both the upstream and downstream operation. For example, if the upstream
/// operation has parallelism 2 and the downstream operation has parallelism 4, then one upstream operation
/// would distribute elements to two downstream operations while the other upstream operation would distribute
/// to the other two downstream operations. If, on the other hand, the downstream operation has parallelism 2
/// while the upstream operation has parallelism 4 then two upstream operations will distribute to one
/// downstream operation while the other two upstream operations will distribute to the other downstream
/// operations.</para>
///
/// <para>In cases where the different parallelisms are not multiples of each other one or several downstream
/// operations will have a differing number of inputs from upstream operations.</para>
/// </summary>
[Internal]
public class RescalePartitioner : StreamPartitioner
{
    private int _nextChannelToSendTo = -1;

    public override int SelectChannel(SerializationDelegate<StreamElement> record)
    {
        if (++_nextChannelToSendTo >= NumberOfChannels)
        {
            _nextChannelToSendTo = 0;
        }

        return _nextChannelToSendTo;
    }

    /// <inheritdoc/>
    public override SubtaskStateMapper DownstreamSubtaskStateMapper => SubtaskStateMapper.Unsupported;

    /// <inheritdoc/>
    public override SubtaskStateMapper UpstreamSubtaskStateMapper => SubtaskStateMapper.Unsupported;

    public override StreamPartitioner Copy() => this;

    public override string ToString() => "RESCALE";

    public override bool IsPointwise => true;
}
