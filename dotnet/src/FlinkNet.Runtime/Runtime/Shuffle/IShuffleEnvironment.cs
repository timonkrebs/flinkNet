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

using FlinkNet.Metrics;
using FlinkNet.Runtime.Deployment;
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;

namespace FlinkNet.Runtime.Shuffle;

/// <summary>
/// Interface for the implementation of shuffle service local environment.
///
/// <para>Input/Output interface of local shuffle service environment is based on memory
/// <see cref="IBuffer"/>s. A producer can write shuffle data into the buffers, obtained from the created
/// <see cref="IResultPartitionWriter"/>s and a consumer reads the buffers from the created
/// <see cref="InputGate"/>s.</para>
///
/// <para><b>Lifecycle management.</b> The interface contains method's to manage the lifecycle of the local
/// shuffle service environment:</para>
///
/// <list type="number">
///   <item><see cref="Start"/> must be called before using the shuffle service environment.</item>
///   <item><see cref="IDisposable.Dispose"/> is called to release the shuffle service environment.</item>
/// </list>
///
/// <para><b>Result partition management.</b> The interface implements a factory of result partition writers
/// to produce shuffle data: <see cref="CreateResultPartitionWriters"/>. The created writers are grouped per
/// owner. The owner is responsible for the writers' lifecycle from the moment of creation.</para>
///
/// <para>Partitions are fully released in the following cases:</para>
///
/// <list type="number">
///   <item><see cref="IResultPartitionWriter.Fail"/> and <see cref="IDisposable.Dispose"/> are called if the
///     production has failed.</item>
///   <item>for pipelined partitions if there was a detected consumption attempt and it either failed or
///     finished after the bounded production has been done (<see cref="IResultPartitionWriter.Finish"/> and
///     <see cref="IDisposable.Dispose"/> have been called). Only one consumption attempt is ever expected for
///     the pipelined partition at the moment so it can be released afterwards.</item>
///   <item>if <see cref="ReleasePartitionsLocally"/> is called outside of the producer thread, e.g. to manage
///     the lifecycle of blocking result partitions which can outlive their producers. The blocking partitions
///     can be consumed multiple times.</item>
/// </list>
///
/// <para>The partitions, which currently still occupy local resources, can be queried with
/// <see cref="GetPartitionsOccupyingLocalResources"/>.</para>
///
/// <para><b>Input gate management.</b> The interface implements a factory for the input gates:
/// <see cref="CreateInputGates"/>. The created gates are grouped per owner. The owner is responsible for the
/// gates' lifecycle from the moment of creation.</para>
///
/// <para>PORT NOTE: when Java creates the input gates, it can happen that not all consumed partitions are
/// known at that moment, e.g. because their producers have not been started yet. <c>updatePartitionInfo</c>,
/// which tells a gate about a new producer, follows with the scheduler, and the
/// <c>PartitionProducerStateProvider</c>, which channels to other machines ask if they can't find a
/// partition, follows with these channels.</para>
/// </summary>
/// <typeparam name="TPartition">type of provided result partition writers</typeparam>
/// <typeparam name="TGate">type of provided input gates</typeparam>
public interface IShuffleEnvironment<out TPartition, out TGate> : IDisposable
    where TPartition : IResultPartitionWriter
    where TGate : IndexedInputGate
{
    /// <summary>Start the internal related services before using the shuffle service environment.</summary>
    /// <returns>a port to connect for the shuffle data exchange, -1 if only local connection is
    /// possible.</returns>
    int Start();

    /// <summary>
    /// Create a context of the shuffle input/output owner used to create partitions or gates belonging to the
    /// owner.
    ///
    /// <para>This method has to be called only once to avoid duplicated internal metric group
    /// registration.</para>
    /// </summary>
    /// <param name="ownerName">the owner name, used for logs</param>
    /// <param name="executionAttemptID">execution attempt id of the producer or consumer</param>
    /// <param name="parentGroup">parent of shuffle specific metric group</param>
    /// <returns>context of the shuffle input/output owner used to create partitions or gates belonging to the
    /// owner</returns>
    ShuffleIOOwnerContext CreateShuffleIOOwnerContext(
        string ownerName, ExecutionAttemptID executionAttemptID, IMetricGroup parentGroup);

    /// <summary>Factory method for the <see cref="IResultPartitionWriter"/>s to produce result
    /// partitions.</summary>
    /// <param name="ownerContext">the owner context relevant for partition creation</param>
    /// <param name="resultPartitionDeploymentDescriptors">descriptors of the partition, produced by the
    /// owner</param>
    /// <returns>list of the <see cref="IResultPartitionWriter"/>s, in the order of the descriptors</returns>
    IReadOnlyList<TPartition> CreateResultPartitionWriters(
        ShuffleIOOwnerContext ownerContext,
        IReadOnlyList<ResultPartitionDeploymentDescriptor> resultPartitionDeploymentDescriptors);

    /// <summary>
    /// Release local resources occupied by the given partitions.
    ///
    /// <para>This is called for partitions which occupy resources locally (can be checked by
    /// <see cref="IShuffleDescriptor.StoresLocalResourcesOn"/>).</para>
    /// </summary>
    /// <param name="partitionIds">identifying the partitions to be released</param>
    void ReleasePartitionsLocally(IReadOnlyCollection<ResultPartitionID> partitionIds);

    /// <summary>Report partitions which still occupy some resources locally.</summary>
    /// <returns>collection of partitions which still occupy some resources locally and have not been released
    /// yet.</returns>
    IReadOnlyCollection<ResultPartitionID> GetPartitionsOccupyingLocalResources();

    /// <summary>Get metrics of the partition if it still occupies some resources locally and have not been
    /// released yet.</summary>
    /// <param name="partitionId">the partition id</param>
    /// <returns>the metrics of the given partition, or null if it isn't found</returns>
    IShuffleMetrics? GetMetricsIfPartitionOccupyingLocalResource(ResultPartitionID partitionId) => null;

    /// <summary>Factory method for the <see cref="InputGate"/>s to consume result partitions.</summary>
    /// <param name="ownerContext">the owner context relevant for gate creation</param>
    /// <param name="inputGateDeploymentDescriptors">descriptors of the input gates to consume</param>
    /// <returns>list of the <see cref="InputGate"/>s, in the order of the descriptors</returns>
    IReadOnlyList<TGate> CreateInputGates(
        ShuffleIOOwnerContext ownerContext,
        IReadOnlyList<InputGateDeploymentDescriptor> inputGateDeploymentDescriptors);
}
