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

using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Io;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Api.Operators.Util;

/// <summary>
/// A <see cref="IListState{T}"/> that uses a <see cref="ISimpleVersionedSerializer{TElement}"/> instead of a
/// <see cref="TypeSerializer"/>.
///
/// <para>The state wraps a <see cref="IListState{T}"/> of type <c>byte[]</c>, meaning it internally keeps
/// only bytes and lazily deserializes them into objects. This has two major implications, compared to a
/// <see cref="IListState{T}"/> states that uses a <see cref="TypeSerializer"/>:</para>
///
/// <list type="bullet">
///   <item><description>This state does not participate in <i>state migration</i>. The bytes are never
///   converted and different state versions are lazily resolved by the versioned
/// serializer.</description></item>
///   <item><description>This state is generally slower than states that directly use the
///   <see cref="TypeSerializer"/>, because of extra copies into byte arrays and extra version
///   encodings.</description></item>
/// </list>
/// </summary>
/// <typeparam name="T">The type of the objects stored in the state.</typeparam>
public class SimpleVersionedListState<T> : IListState<T>
{
    private readonly IListState<byte[]> _rawState;

    private readonly ISimpleVersionedSerializer<T> _serializer;

    /// <summary>Creates a new SimpleVersionedListState that reads and writes bytes from the given raw
    /// ListState with the given serializer.</summary>
    public SimpleVersionedListState(IListState<byte[]> rawState, ISimpleVersionedSerializer<T> serializer)
    {
        ArgumentNullException.ThrowIfNull(rawState);
        ArgumentNullException.ThrowIfNull(serializer);
        _rawState = rawState;
        _serializer = serializer;
    }

    public void Update(IList<T> values) => _rawState.Update(SerializeAll(values));

    public void AddAll(IList<T> values) => _rawState.AddAll(SerializeAll(values));

    public IEnumerable<T>? Get() => _rawState.Get()?.Select(Deserialize);

    public void Add(T value) => _rawState.Add(Serialize(value));

    public void Clear() => _rawState.Clear();

    // ------------------------------------------------------------------------
    //  utils
    // ------------------------------------------------------------------------

    private byte[] Serialize(T value) =>
        SimpleVersionedSerialization.WriteVersionAndSerialize(_serializer, value);

    private List<byte[]> SerializeAll(IList<T> values) => [.. values.Select(Serialize)];

    private T Deserialize(byte[] bytes)
    {
        try
        {
            return SimpleVersionedSerialization.ReadVersionAndDeSerialize(_serializer, bytes);
        }
        catch (IOException e)
        {
            throw new FlinkRuntimeException("Failed to deserialize value", e);
        }
    }
}
