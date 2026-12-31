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

/// <summary>Partitioner that selects all the output channels.</summary>
[Internal]
public class BroadcastPartitioner : StreamPartitioner
{
    /// <summary>Note: Broadcast mode could be handled directly for all the output channels in record writer,
    /// so it is no need to select channels via this method.</summary>
    public override int SelectChannel(SerializationDelegate<StreamElement> record) =>
        throw new NotSupportedException("Broadcast partitioner does not support select channels.");

    /// <inheritdoc/>
    public override SubtaskStateMapper UpstreamSubtaskStateMapper => SubtaskStateMapper.Unsupported;

    /// <inheritdoc/>
    public override SubtaskStateMapper DownstreamSubtaskStateMapper => SubtaskStateMapper.Unsupported;

    public override bool IsBroadcast => true;

    public override StreamPartitioner Copy() => this;

    public override bool IsPointwise => false;

    public override string ToString() => "BROADCAST";
}
