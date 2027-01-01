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
using FlinkNet.Api.Common;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Plugable;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Runtime.Partitioner;

/// <summary>
/// When the parallelism of both upstream and downstream is <see cref="ExecutionConfig.ParallelismDefault"/>
/// and the edge's partitioner is not specified, the edge's partitioner will be set to FORWARD by default.
/// When using the AdaptiveBatchScheduler, this will result in the parallelism of many job vertices is not
/// calculated based on the amount of data but has to align with the parallelism of their upstream vertices
/// due to forward edges, which is contrary to the original intention of the AdaptiveBatchScheduler.
///
/// <para>To solve it, we introduce the <see cref="ForwardForUnspecifiedPartitioner"/>. This partitioner will
/// be set for unspecified edges, and then the runtime framework will change it to FORWARD/RESCALE after the
/// operator chain creation:</para>
///
/// <para>1. Convert to <see cref="ForwardPartitioner"/> if the partitioner is intra-chain.</para>
///
/// <para>2. Convert to <see cref="RescalePartitioner"/> if the partitioner is inter-chain.</para>
///
/// <para>This partitioner should only be used when using AdaptiveBatchScheduler.</para>
/// </summary>
[Internal]
public class ForwardForUnspecifiedPartitioner : ForwardPartitioner
{
    public override StreamPartitioner Copy() => throw IntermediatePartitioner();

    /// <inheritdoc/>
    public override SubtaskStateMapper DownstreamSubtaskStateMapper => throw IntermediatePartitioner();

    public override int SelectChannel(SerializationDelegate<StreamElement> record) =>
        throw IntermediatePartitioner();

    private static FlinkRuntimeException IntermediatePartitioner() =>
        new("ForwardForUnspecifiedPartitioner is a intermediate partitioner in optimization phase, "
            + "should be converted to a ForwardPartitioner/RescalePartitioner.");
}
