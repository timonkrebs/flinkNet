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

using FlinkNet.Runtime.ClusterFramework.Types;
using FlinkNet.Runtime.Io.Network.Partition;

namespace FlinkNet.Runtime.Shuffle;

/// <summary>
/// Default implementation of <see cref="IShuffleDescriptor"/>.
///
/// <para>PORT NOTE: the address of the producer follows with the exchange of records between
/// machines.</para>
/// </summary>
public class NettyShuffleDescriptor : IShuffleDescriptor
{
    private readonly ResourceID _producerLocation;

    /// <param name="producerLocation">the TaskManager on which the producer runs</param>
    /// <param name="resultPartitionID">the ID of the partition</param>
    public NettyShuffleDescriptor(ResourceID producerLocation, ResultPartitionID resultPartitionID)
    {
        ArgumentNullException.ThrowIfNull(producerLocation);
        ArgumentNullException.ThrowIfNull(resultPartitionID);
        _producerLocation = producerLocation;
        ResultPartitionID = resultPartitionID;
    }

    public ResultPartitionID ResultPartitionID { get; }

    public ResourceID? StoresLocalResourcesOn => _producerLocation;

    public bool IsLocalTo(ResourceID consumerLocation) => _producerLocation.Equals(consumerLocation);
}
