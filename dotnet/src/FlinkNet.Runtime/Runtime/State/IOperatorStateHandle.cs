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

namespace FlinkNet.Runtime.State;

/// <summary>Interface of a state handle for operator state.</summary>
public interface IOperatorStateHandle : IStreamStateHandle
{
    /// <summary>The meta data for all contained states by their name.</summary>
    IReadOnlyDictionary<string, OperatorStateMetaInfo> StateNameToPartitionOffsets { get; }

    /// <summary>The underlying stream state handle that points to the state data.</summary>
    IStreamStateHandle DelegateStateHandle { get; }
}

/// <summary>
/// Meta information about the operator state handle.
///
/// <para>In Java, this is <c>OperatorStateHandle.StateMetaInfo</c>.</para>
/// </summary>
public sealed class OperatorStateMetaInfo
{
    /// <param name="offsets">The positions in the file where the elements of the state start.</param>
    /// <param name="distributionMode">How the elements are assigned to tasks during restore.</param>
    public OperatorStateMetaInfo(long[] offsets, OperatorStateMode distributionMode)
    {
        ArgumentNullException.ThrowIfNull(offsets);
        Offsets = offsets;
        DistributionMode = distributionMode;
    }

    /// <summary>The positions in the file where the elements of the state start.</summary>
    public long[] Offsets { get; }

    /// <summary>How the elements are assigned to tasks during restore.</summary>
    public OperatorStateMode DistributionMode { get; }

    public override bool Equals(object? obj) =>
        obj is OperatorStateMetaInfo that
            && DistributionMode == that.DistributionMode
            && Offsets.AsSpan().SequenceEqual(that.Offsets);

    public override int GetHashCode()
    {
        var hashCode = new HashCode();
        hashCode.Add(DistributionMode);
        Array.ForEach(Offsets, hashCode.Add);
        return hashCode.ToHashCode();
    }

    public override string ToString() =>
        $"StateMetaInfo{{offsets=[{string.Join(", ", Offsets)}], distributionMode={DistributionMode}}}";
}
