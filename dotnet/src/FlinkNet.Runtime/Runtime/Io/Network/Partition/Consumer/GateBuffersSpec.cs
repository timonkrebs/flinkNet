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

namespace FlinkNet.Runtime.Io.Network.Partition.Consumer;

/// <summary>The buffer specs of the <see cref="InputGate"/> include exclusive buffers per channel,
/// required/total floating buffers and the target of total buffers.</summary>
public class GateBuffersSpec
{
    internal GateBuffersSpec(
        int effectiveExclusiveBuffersPerChannel,
        int requiredFloatingBuffers,
        int totalFloatingBuffers,
        int targetTotalBuffersPerGate)
    {
        EffectiveExclusiveBuffersPerChannel = effectiveExclusiveBuffersPerChannel;
        RequiredFloatingBuffers = requiredFloatingBuffers;
        TotalFloatingBuffers = totalFloatingBuffers;
        TargetTotalBuffersPerGate = targetTotalBuffersPerGate;
    }

    internal int EffectiveExclusiveBuffersPerChannel { get; }

    internal int RequiredFloatingBuffers { get; }

    internal int TotalFloatingBuffers { get; }

    public int TargetTotalBuffersPerGate { get; }
}
