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

namespace FlinkNet.Streaming.Runtime.Partitioner;

/// <summary>
/// A special <see cref="IChannelSelector{T}"/> for use in streaming programs.
///
/// <para>PORT NOTE: in Java, every partitioner has a type parameter for the elements of the stream. The port
/// only needs it for the partitioners that look at the elements.</para>
/// </summary>
[Internal]
public abstract class StreamPartitioner : IChannelSelector<SerializationDelegate<StreamElement>>
{
    /// <summary>By default, all partitioner except <see cref="IsBroadcast"/> or <see cref="IsPointwise"/>
    /// support unaligned checkpoints. However, transformations may disable unaligned checkpoints for specific
    /// cases.</summary>
    private bool _supportsUnalignedCheckpoint = true;

    protected int NumberOfChannels { get; private set; }

    public virtual void Setup(int numberOfChannels) => NumberOfChannels = numberOfChannels;

    public virtual bool IsBroadcast => false;

    public abstract int SelectChannel(SerializationDelegate<StreamElement> record);

    public abstract StreamPartitioner Copy();

    public override bool Equals(object? obj) =>
        ReferenceEquals(this, obj)
            || (obj is StreamPartitioner that
                && GetType() == that.GetType()
                && NumberOfChannels == that.NumberOfChannels);

    public override int GetHashCode() => NumberOfChannels;

    /// <summary>Defines the behavior of this partitioner, when upstream rescaled during recovery of in-flight
    /// data.</summary>
    public virtual SubtaskStateMapper UpstreamSubtaskStateMapper => SubtaskStateMapper.Arbitrary;

    /// <summary>Defines the behavior of this partitioner, when downstream rescaled during recovery of
    /// in-flight data.</summary>
    public abstract SubtaskStateMapper DownstreamSubtaskStateMapper { get; }

    public abstract bool IsPointwise { get; }

    public bool IsSupportsUnalignedCheckpoint => _supportsUnalignedCheckpoint && !IsPointwise && !IsBroadcast;

    public virtual void DisableUnalignedCheckpoints() => _supportsUnalignedCheckpoint = false;
}
