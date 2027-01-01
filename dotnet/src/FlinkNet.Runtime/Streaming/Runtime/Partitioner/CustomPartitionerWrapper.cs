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
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Functions;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Plugable;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Util;
using InvalidProgramException = FlinkNet.Api.Common.InvalidProgramException;

namespace FlinkNet.Streaming.Runtime.Partitioner;

/// <summary>Partitioner that selects the channel with a user defined partitioner function on a key.</summary>
/// <typeparam name="TKey">Type of the key</typeparam>
/// <typeparam name="T">Type of the data</typeparam>
[Internal]
public class CustomPartitionerWrapper<TKey, T> : StreamPartitioner
{
    private readonly IPartitioner<TKey> _partitioner;

    private readonly IKeySelector<T, TKey> _keySelector;

    public CustomPartitionerWrapper(IPartitioner<TKey> partitioner, IKeySelector<T, TKey> keySelector)
    {
        _partitioner = partitioner;
        _keySelector = keySelector;
        DisableUnalignedCheckpoints();
    }

    public override int SelectChannel(SerializationDelegate<StreamElement> record)
    {
        T value = ((StreamRecord<T>)record.Instance).Value;
        TKey key;
        try
        {
            key = _keySelector.GetKey(value);
        }
        catch (Exception e)
        {
            throw new FlinkRuntimeException($"Could not extract key from {value}", e);
        }

        return _partitioner.Partition(key, NumberOfChannels);
    }

    /// <inheritdoc/>
    // fully rely on filtering downstream
    // note that custom partitioners are not officially supported - the user has to force rescaling in that
    // case, we assume that the custom partitioner is deterministic
    public override SubtaskStateMapper DownstreamSubtaskStateMapper => SubtaskStateMapper.Full;

    public override StreamPartitioner Copy()
    {
        try
        {
            // clone partitioner to ensure that any internal state is also replicated
            return new CustomPartitionerWrapper<TKey, T>(InstantiationUtil.Clone(_partitioner), _keySelector);
        }
        catch (InvalidProgramException e)
        {
            throw new InvalidOperationException("Cannot clone custom partitioner", e);
        }
    }

    public override bool Equals(object? obj) =>
        base.Equals(obj)
            && obj is CustomPartitionerWrapper<TKey, T> that
            && Equals(_partitioner, that._partitioner)
            && Equals(_keySelector, that._keySelector);

    public override int GetHashCode() => HashCode.Combine(base.GetHashCode(), _partitioner, _keySelector);

    public override bool IsPointwise => false;

    public override string ToString() => "CUSTOM";
}
