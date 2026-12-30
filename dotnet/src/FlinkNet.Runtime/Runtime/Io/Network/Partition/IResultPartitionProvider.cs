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

namespace FlinkNet.Runtime.Io.Network.Partition;

/// <summary>
/// Interface for creating result partitions.
///
/// <para>PORT NOTE: Java can also wait until a partition is created, with a <c>PartitionRequestListener</c>.
/// Only requests of other machines do so, so this follows with them.</para>
/// </summary>
public interface IResultPartitionProvider
{
    /// <summary>Returns the requested intermediate result partition input view.</summary>
    IResultSubpartitionView CreateSubpartitionView(
        ResultPartitionID partitionId,
        ResultSubpartitionIndexSet indexSet,
        IBufferAvailabilityListener availabilityListener);
}
