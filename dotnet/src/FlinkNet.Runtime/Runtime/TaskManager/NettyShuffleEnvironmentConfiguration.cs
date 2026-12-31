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
using FlinkNet.Configuration;
using FlinkNet.Runtime.Throughput;
using FlinkNet.Runtime.Util;
using FlinkNet.Util;

namespace FlinkNet.Runtime.TaskManager;

/// <summary>
/// Configuration object for the network stack.
///
/// <para>PORT NOTE: the settings of connections to other machines, of compression and of the files of batch
/// jobs follow with these parts.</para>
/// </summary>
public sealed record NettyShuffleEnvironmentConfiguration
{
    public required int NumNetworkBuffers { get; init; }

    public required int NetworkBufferSize { get; init; }

    /// <summary>The size to which the buffers are filled at the beginning. It is only smaller than the
    /// buffers if the buffer debloating adapts it at runtime.</summary>
    public int StartingBufferSize { get; init; } = int.MaxValue;

    /// <summary>The time in milliseconds after which an input channel asks for a missing partition
    /// again.</summary>
    public int PartitionRequestInitialBackoff { get; init; }

    public int PartitionRequestMaxBackoff { get; init; }

    /// <summary>Number of network buffers to use for each outgoing/incoming channel (subpartition/input
    /// channel).</summary>
    public int NetworkBuffersPerChannel { get; init; } = 2;

    /// <summary>Number of extra network buffers to use for each outgoing/incoming gate (result
    /// partition/input gate).</summary>
    public int FloatingNetworkBuffersPerGate { get; init; } = 8;

    public int? MaxRequiredBuffersPerGate { get; init; }

    public required TimeSpan RequestSegmentsTimeout { get; init; }

    public bool IsNetworkDetailedMetrics { get; init; }

    public int MaxBuffersPerChannel { get; init; } = 10;

    public required BufferDebloatConfiguration DebloatConfiguration { get; init; }

    public int MaxOverdraftBuffersPerGate { get; init; } = 20;

    /// <summary>Utility method to extract network related parameters from the configuration and to sanity
    /// check them.</summary>
    /// <param name="configuration">configuration object</param>
    /// <param name="networkMemorySize">the size of memory reserved for shuffle environment</param>
    public static NettyShuffleEnvironmentConfiguration FromConfiguration(
        IReadableConfig configuration, MemorySize networkMemorySize)
    {
        int pageSize = ConfigurationParserUtils.GetPageSize(configuration);

        int? maxRequiredBuffersPerGate = configuration.TryGet(
            NettyShuffleEnvironmentOptions.NetworkReadMaxRequiredBuffersPerGate, out int max)
            ? max
            : null;
        if (maxRequiredBuffersPerGate < 1)
        {
            throw new ArgumentException(
                "At least one buffer is required for each gate, please increase the value of "
                    + $"{NettyShuffleEnvironmentOptions.NetworkReadMaxRequiredBuffersPerGate.Key}.");
        }

        return new NettyShuffleEnvironmentConfiguration
        {
            NumNetworkBuffers = CalculateNumberOfNetworkBuffers(networkMemorySize, pageSize),
            NetworkBufferSize = pageSize,
            StartingBufferSize = configuration.Get(TaskManagerOptions.BufferDebloatEnabled)
                ? MathUtils.CheckedDownCast(
                    configuration.Get(TaskManagerOptions.StartingMemorySegmentSize)!.Bytes)
                : int.MaxValue,
            PartitionRequestInitialBackoff =
                configuration.Get(NettyShuffleEnvironmentOptions.NetworkRequestBackoffInitial),
            PartitionRequestMaxBackoff =
                configuration.Get(NettyShuffleEnvironmentOptions.NetworkRequestBackoffMax),
            MaxRequiredBuffersPerGate = maxRequiredBuffersPerGate,
            RequestSegmentsTimeout =
                configuration.Get(NettyShuffleEnvironmentOptions.NetworkBuffersRequestTimeout),
            IsNetworkDetailedMetrics =
                configuration.Get(NettyShuffleEnvironmentOptions.NetworkDetailedMetrics),
            DebloatConfiguration = BufferDebloatConfiguration.FromConfiguration(configuration),
        };
    }

    /// <summary>Calculates the number of network buffers based on the reserved memory.</summary>
    private static int CalculateNumberOfNetworkBuffers(MemorySize networkMemorySize, int pageSize)
    {
        // tolerate offcuts between intended and allocated memory due to segmentation (will be
        // available to the user-space memory)
        long numberOfNetworkBuffers = networkMemorySize.Bytes / pageSize;
        if (numberOfNetworkBuffers > int.MaxValue)
        {
            throw new ArgumentException(string.Create(
                CultureInfo.InvariantCulture,
                $"The given number of memory bytes ({networkMemorySize.Bytes}) corresponds to more than "
                    + $"{int.MaxValue} pages."));
        }

        return (int)numberOfNetworkBuffers;
    }
}
