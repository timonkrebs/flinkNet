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

namespace FlinkNet.Runtime.State;

/// <summary>Checkpoint output stream that allows to write raw operator state in a partitioned way.</summary>
[PublicEvolving]
public sealed class OperatorStateCheckpointOutputStream
    : NonClosingCheckpointOutputStream<IOperatorStateHandle>
{
    private readonly List<long> _partitionOffsets = [];

    private readonly long _initialPosition;

    public OperatorStateCheckpointOutputStream(CheckpointStateOutputStream output)
        : base(output) => _initialPosition = output.GetPos();

    /// <summary>User code can call this method to signal that it begins to write a new partition of operator
    /// state. Each previously written partition is considered final/immutable as soon as this method is
    /// called again.</summary>
    public void StartNewPartition() => _partitionOffsets.Add(Delegate.GetPos());

    /// <summary>
    /// This method should not be public so as to not expose internals to user code.
    ///
    /// <para>PORT NOTE: if the user code has not started any partition, everything it has written is one
    /// partition. In Java, this partition starts at the end of the data, so an operator that is restored
    /// finds nothing in it. If the data is in a file, the snapshot even fails, since Java asks the closed
    /// file for its position.</para>
    /// </summary>
    internal override IOperatorStateHandle? CloseAndGetHandle()
    {
        WaitForLeases();
        if (_partitionOffsets.Count == 0 && Delegate.GetPos() > _initialPosition)
        {
            _partitionOffsets.Add(_initialPosition);
        }

        IStreamStateHandle? streamStateHandle = Delegate.CloseAndGetHandle();
        if (streamStateHandle is null)
        {
            return null;
        }

        var metaInfo =
            new OperatorStateMetaInfo(_partitionOffsets.ToArray(), OperatorStateMode.SplitDistribute);
        return new OperatorStreamStateHandle(
            new Dictionary<string, OperatorStateMetaInfo>
            {
                [DefaultOperatorStateBackend.DefaultOperatorStateName] = metaInfo,
            },
            streamStateHandle);
    }

    public int NumberOfPartitions => _partitionOffsets.Count;
}
