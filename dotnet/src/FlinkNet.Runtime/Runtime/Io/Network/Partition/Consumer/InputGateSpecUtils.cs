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

namespace FlinkNet.Runtime.Io.Network.Partition.Consumer;

/// <summary>Utils to manage the specs of the <see cref="InputGate"/>, for example,
/// <see cref="GateBuffersSpec"/>.</summary>
public static class InputGateSpecUtils
{
    public const int DefaultMaxRequiredBuffersPerGateForBatch = 1000;

    public const int DefaultMaxRequiredBuffersPerGateForStream = int.MaxValue;

    public static GateBuffersSpec CreateGateBuffersSpec(
        int? configuredMaxRequiredBuffersPerGate,
        int configuredNetworkBuffersPerChannel,
        int configuredFloatingNetworkBuffersPerGate,
        ResultPartitionType partitionType,
        int numInputChannels,
        bool enableTieredStorage)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(numInputChannels);

        int maxRequiredBuffersPerGate = GetEffectiveMaxRequiredBuffersPerGate(
            partitionType, configuredMaxRequiredBuffersPerGate, enableTieredStorage);
        int targetRequiredBuffersPerGate = numInputChannels * configuredNetworkBuffersPerChannel + 1;
        int targetTotalBuffersPerGate =
            numInputChannels * configuredNetworkBuffersPerChannel + configuredFloatingNetworkBuffersPerGate;
        int requiredBuffersPerGate = Math.Min(maxRequiredBuffersPerGate, targetRequiredBuffersPerGate);

        int effectiveExclusiveBuffersPerChannel = GetExclusiveBuffersPerChannel(
            configuredNetworkBuffersPerChannel, numInputChannels, requiredBuffersPerGate);
        int effectiveExclusiveBuffersPerGate = effectiveExclusiveBuffersPerChannel * numInputChannels;

        int requiredFloatingBuffers = requiredBuffersPerGate - effectiveExclusiveBuffersPerGate;
        int totalFloatingBuffers = targetTotalBuffersPerGate - effectiveExclusiveBuffersPerGate;

        if (requiredFloatingBuffers <= 0)
        {
            throw new InvalidOperationException("Must be positive.");
        }
        if (requiredFloatingBuffers > totalFloatingBuffers)
        {
            throw new InvalidOperationException("Wrong number of floating buffers.");
        }

        return new GateBuffersSpec(
            effectiveExclusiveBuffersPerChannel,
            requiredFloatingBuffers,
            totalFloatingBuffers,
            targetTotalBuffersPerGate);
    }

    [VisibleForTesting]
    internal static int GetEffectiveMaxRequiredBuffersPerGate(
        ResultPartitionType partitionType, int? configuredMaxRequiredBuffersPerGate, bool enableTieredStorage)
    {
        // hybrid partition may calculate a backlog that is larger
        // than the accurate value. If all buffers are floating, it
        // will seriously affect the performance.
        bool isStream = partitionType.IsPipelinedOrPipelinedBoundedResultPartition()
            || (partitionType.IsHybridResultPartition() && !enableTieredStorage);
        return configuredMaxRequiredBuffersPerGate
            ?? (isStream
                ? DefaultMaxRequiredBuffersPerGateForStream
                : DefaultMaxRequiredBuffersPerGateForBatch);
    }

    /// <summary>Since at least one floating buffer is required, the number of required buffers is reduced by
    /// 1, and then the average number of buffers per channel is calculated. Returning the minimum value to
    /// ensure that the number of required buffers per gate is not more than the given
    /// <paramref name="requiredBuffersPerGate"/>.</summary>
    private static int GetExclusiveBuffersPerChannel(
        int configuredNetworkBuffersPerChannel, int numInputChannels, int requiredBuffersPerGate)
    {
        if (requiredBuffersPerGate < 1)
        {
            throw new ArgumentException("Require at least 1 buffer per gate.");
        }
        return Math.Min(configuredNetworkBuffersPerChannel, (requiredBuffersPerGate - 1) / numInputChannels);
    }
}
