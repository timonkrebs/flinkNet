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

/// <summary>Partitioner that sends all elements to the downstream operator with subtask ID=0.</summary>
[Internal]
public class GlobalPartitioner : StreamPartitioner
{
    public override int SelectChannel(SerializationDelegate<StreamElement> record) => 0;

    public override StreamPartitioner Copy() => this;

    /// <inheritdoc/>
    public override SubtaskStateMapper DownstreamSubtaskStateMapper => SubtaskStateMapper.First;

    public override bool IsPointwise => false;

    public override string ToString() => "GLOBAL";
}
