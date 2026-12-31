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
using FlinkNet.Metrics;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.Deployment;
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Metrics;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.Shuffle;
using FlinkNet.Runtime.TaskManager;
using FlinkNet.Util.Concurrent;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Io.Network;

/// <summary>
/// The implementation of <see cref="IShuffleEnvironment{TPartition, TGate}"/> based on local memory. The
/// network environment contains the data structures that keep track of all intermediate results and shuffle
/// data exchanges.
///
/// <para>PORT NOTE: Java's environment also exchanges data over the network and with files. Both follow
/// later, so only tasks within the same process can be connected so far.</para>
/// </summary>
public class NettyShuffleEnvironment : IShuffleEnvironment<ResultPartition, SingleInputGate>
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(NettyShuffleEnvironment));

    private readonly object _lock = new();

    private readonly ResultPartitionFactory _resultPartitionFactory;

    private readonly SingleInputGateFactory _singleInputGateFactory;

    private readonly TaskScheduler _ioExecutor;

    private bool _isClosed;

    internal NettyShuffleEnvironment(
        NettyShuffleEnvironmentConfiguration config,
        NetworkBufferPool networkBufferPool,
        ResultPartitionManager resultPartitionManager,
        ResultPartitionFactory resultPartitionFactory,
        SingleInputGateFactory singleInputGateFactory,
        TaskScheduler ioExecutor)
    {
        Configuration = config;
        NetworkBufferPool = networkBufferPool;
        ResultPartitionManager = resultPartitionManager;
        _resultPartitionFactory = resultPartitionFactory;
        _singleInputGateFactory = singleInputGateFactory;
        _ioExecutor = ioExecutor;
    }

    // --------------------------------------------------------------------------------------------
    //  Properties
    // --------------------------------------------------------------------------------------------

    [VisibleForTesting]
    public ResultPartitionManager ResultPartitionManager { get; }

    [VisibleForTesting]
    public NetworkBufferPool NetworkBufferPool { get; }

    [VisibleForTesting]
    public NettyShuffleEnvironmentConfiguration Configuration { get; }

    public bool IsClosed
    {
        get
        {
            using (Synchronized.On(_lock))
            {
                return _isClosed;
            }
        }
    }

    public void ReleasePartitionsLocally(IReadOnlyCollection<ResultPartitionID> partitionIds) =>
        FutureUtils.AssertNoException(Task.Factory.StartNew(
            () =>
            {
                foreach (ResultPartitionID partitionId in partitionIds)
                {
                    ResultPartitionManager.ReleasePartition(partitionId, null);
                }
            },
            CancellationToken.None,
            TaskCreationOptions.DenyChildAttach,
            _ioExecutor));

    public IReadOnlyCollection<ResultPartitionID> GetPartitionsOccupyingLocalResources() =>
        ResultPartitionManager.GetUnreleasedPartitions();

    public IShuffleMetrics? GetMetricsIfPartitionOccupyingLocalResource(ResultPartitionID partitionId) =>
        ResultPartitionManager.GetMetricsOfPartition(partitionId);

    // --------------------------------------------------------------------------------------------
    //  Create Output Writers and Input Readers
    // --------------------------------------------------------------------------------------------

    public ShuffleIOOwnerContext CreateShuffleIOOwnerContext(
        string ownerName, ExecutionAttemptID executionAttemptID, IMetricGroup parentGroup)
    {
        IMetricGroup nettyGroup = NettyShuffleMetricFactory.CreateShuffleIOOwnerMetricGroup(parentGroup);
        return new ShuffleIOOwnerContext(
            ownerName,
            executionAttemptID,
            parentGroup,
            nettyGroup.AddGroup(NettyShuffleMetricFactory.MetricGroupOutput),
            nettyGroup.AddGroup(NettyShuffleMetricFactory.MetricGroupInput));
    }

    public IReadOnlyList<ResultPartition> CreateResultPartitionWriters(
        ShuffleIOOwnerContext ownerContext,
        IReadOnlyList<ResultPartitionDeploymentDescriptor> resultPartitionDeploymentDescriptors)
    {
        using (Synchronized.On(_lock))
        {
            CheckNotClosed();

            ResultPartition[] resultPartitions =
            [
                .. resultPartitionDeploymentDescriptors.Select((descriptor, partitionIndex) =>
                    _resultPartitionFactory.Create(ownerContext.OwnerName, partitionIndex, descriptor)),
            ];

            NettyShuffleMetricFactory.RegisterOutputMetrics(
                Configuration.IsNetworkDetailedMetrics, ownerContext.OutputGroup, resultPartitions);
            return resultPartitions;
        }
    }

    public IReadOnlyList<SingleInputGate> CreateInputGates(
        ShuffleIOOwnerContext ownerContext,
        IReadOnlyList<InputGateDeploymentDescriptor> inputGateDeploymentDescriptors)
    {
        using (Synchronized.On(_lock))
        {
            CheckNotClosed();

            IMetricGroup networkInputGroup = ownerContext.InputGroup;
            var inputChannelMetrics = new InputChannelMetrics(networkInputGroup, ownerContext.ParentGroup);
            SingleInputGate[] inputGates =
            [
                .. inputGateDeploymentDescriptors.Select((descriptor, gateIndex) =>
                    _singleInputGateFactory.Create(ownerContext, gateIndex, descriptor, inputChannelMetrics)),
            ];

            if (Configuration.DebloatConfiguration.IsEnabled)
            {
                NettyShuffleMetricFactory.RegisterDebloatingTaskMetrics(inputGates, ownerContext.ParentGroup);
            }

            NettyShuffleMetricFactory.RegisterInputMetrics(networkInputGroup, inputGates);
            return inputGates;
        }
    }

    public int Start()
    {
        using (Synchronized.On(_lock))
        {
            CheckNotClosed();
            Log.LogInformation("Starting the network environment and its components.");

            // only connections within this process
            return -1;
        }
    }

    public void Dispose()
    {
        using (Synchronized.On(_lock))
        {
            if (_isClosed)
            {
                return;
            }

            Log.LogInformation("Shutting down the network environment and its components.");

            // shutdown all intermediate results
            try
            {
                Log.LogDebug("Shutting down intermediate result partition manager");
                ResultPartitionManager.Shutdown();
            }
            catch (Exception e)
            {
                Log.LogWarning(e, "Cannot shut down the result partition manager.");
            }

            // make sure that the global buffer pool re-acquires all buffers
            try
            {
                NetworkBufferPool.DestroyAllBufferPools();
            }
            catch (Exception e)
            {
                Log.LogWarning(e, "Could not destroy all buffer pools.");
            }

            // destroy the buffer pool
            try
            {
                NetworkBufferPool.Destroy();
            }
            catch (Exception e)
            {
                Log.LogWarning(e, "Network buffer pool did not shut down properly.");
            }

            _isClosed = true;
        }

        GC.SuppressFinalize(this);
    }

    private void CheckNotClosed()
    {
        if (_isClosed)
        {
            throw new InvalidOperationException("The NettyShuffleEnvironment has already been shut down.");
        }
    }
}
