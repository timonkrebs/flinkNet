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
using FlinkNet.Util;

namespace FlinkNet.Streaming.Runtime.Partitioner;

/// <summary>
/// If there are multiple consecutive and the same hash shuffles, SQL planner will change them except the
/// first one to use forward partitioner, so that these operators can be chained to reduce unnecessary
/// shuffles.
/// <code><![CDATA[
/// A --[hash]--> B --[hash]--> C
///            |
///            V
/// A --[hash]--> B --[forward]--> C
/// ]]></code>
///
/// <para>However, sometimes the consecutive hash operators are not chained (e.g. multiple inputs), and this
/// kind of forward partitioners will turn into forward job edges. These forward edges still have the
/// consecutive hash assumption, so that they cannot be changed into rescale/rebalance edges, otherwise it can
/// lead to incorrect results. This prevents the adaptive batch scheduler from determining parallelism for
/// other forward edge downstream job vertices (see FLINK-25046).</para>
///
/// <para>To solve it, we introduce the <see cref="ForwardForConsecutiveHashPartitioner"/>. When SQL planner
/// optimizes the case of multiple consecutive and the same hash shuffles, it should use this partitioner, and
/// then the runtime framework will change it to forward/hash after the operator chain creation.</para>
/// <code><![CDATA[
/// A --[hash]--> B --[hash]--> C
///            |
///            V
/// A --[hash]--> B --[ForwardForConsecutiveHash]--> C
/// ]]></code>
///
/// <para>This partitioner will be converted to following partitioners after the operator chain
/// creation:</para>
///
/// <para>1. Be converted to <see cref="ForwardPartitioner"/> if this partitioner is intra-chain.</para>
///
/// <para>2. Be converted to <see cref="HashPartitioner"/> if this partitioner is inter-chain.</para>
///
/// <para>This partitioner should only be used for SQL Batch jobs and when using
/// AdaptiveBatchScheduler.</para>
/// </summary>
/// <param name="hashPartitioner">the HashPartitioner</param>
[Internal]
public class ForwardForConsecutiveHashPartitioner(StreamPartitioner hashPartitioner) : ForwardPartitioner
{
    public StreamPartitioner HashPartitioner { get; } = hashPartitioner;

    public override StreamPartitioner Copy() => throw IntermediatePartitioner();

    /// <inheritdoc/>
    public override SubtaskStateMapper DownstreamSubtaskStateMapper => throw IntermediatePartitioner();

    // will be used in StreamGraphGenerator.ShouldDisableUnalignedCheckpointing, so can't throw exception.
    public override bool IsPointwise => true;

    public override void DisableUnalignedCheckpoints() => HashPartitioner.DisableUnalignedCheckpoints();

    public override int SelectChannel(SerializationDelegate<StreamElement> record) =>
        throw IntermediatePartitioner();

    private static FlinkRuntimeException IntermediatePartitioner() =>
        new("ForwardForConsecutiveHashPartitioner is a intermediate partitioner in optimization phase, "
            + "should be converted to a ForwardPartitioner and its underlying hashPartitioner at runtime.");
}
