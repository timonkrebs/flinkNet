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
using FlinkNet.Api.Functions;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Plugable;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Runtime.Partitioner;

/// <summary>Partitioner selects the target channel based on the key group index.</summary>
/// <typeparam name="T">Type of the elements in the Stream being partitioned</typeparam>
/// <typeparam name="TKey">Type of the key</typeparam>
[Internal]
public class KeyGroupStreamPartitioner<T, TKey> : StreamPartitioner, IConfigurableStreamPartitioner
{
    private readonly IKeySelector<T, TKey> _keySelector;

    // Reading a static field of a generic class takes several nanoseconds, which is too much per record.
    [NonSerialized]
    private ContentEqualityComparer<TKey>? _keyComparer;

    public KeyGroupStreamPartitioner(IKeySelector<T, TKey> keySelector, int maxParallelism)
    {
        if (maxParallelism <= 0)
        {
            throw new ArgumentException("Number of key-groups must be > 0!");
        }

        ArgumentNullException.ThrowIfNull(keySelector);
        _keySelector = keySelector;
        MaxParallelism = maxParallelism;
    }

    public int MaxParallelism { get; private set; }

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

        ArgumentNullException.ThrowIfNull(key);
        _keyComparer ??= ContentEqualityComparer<TKey>.Default;
        int keyGroup = KeyGroupRangeAssignment.ComputeKeyGroupForKeyHash(
            _keyComparer.GetHashCode(key), MaxParallelism);
        return KeyGroupRangeAssignment.ComputeOperatorIndexForKeyGroup(
            MaxParallelism, NumberOfChannels, keyGroup);
    }

    /// <inheritdoc/>
    public override SubtaskStateMapper DownstreamSubtaskStateMapper => SubtaskStateMapper.Range;

    public override StreamPartitioner Copy() => this;

    public override bool IsPointwise => false;

    public override string ToString() => "HASH";

    /// <inheritdoc/>
    public void Configure(int maxParallelism)
    {
        KeyGroupRangeAssignment.CheckParallelismPreconditions(maxParallelism);
        MaxParallelism = maxParallelism;
    }

    public override bool Equals(object? obj) =>
        base.Equals(obj)
            && obj is KeyGroupStreamPartitioner<T, TKey> that
            && MaxParallelism == that.MaxParallelism
            && _keySelector.Equals(that._keySelector);

    public override int GetHashCode() => HashCode.Combine(base.GetHashCode(), _keySelector, MaxParallelism);
}
