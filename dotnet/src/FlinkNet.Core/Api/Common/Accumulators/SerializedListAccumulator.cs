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
using FlinkNet.Annotations;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Memory;
using FlinkNet.Util;

namespace FlinkNet.Api.Common.Accumulators;

/// <summary>
/// This accumulator stores a collection of objects in serialized form, so that the stored objects are
/// not affected by modifications to the original objects.
/// </summary>
/// <typeparam name="T">The type of the accumulated objects</typeparam>
[PublicEvolving]
public class SerializedListAccumulator<T> : IAccumulator<T, List<byte[]>>
{
    /// <summary>The serialized objects, see <see cref="DeserializeList"/>.</summary>
    public List<byte[]> LocalValue { get; private set; } = [];

    /// <summary>Not supported, use <see cref="Add(T, TypeSerializer{T})"/>.</summary>
    /// <exception cref="NotSupportedException">Always thrown.</exception>
    public void Add(T value) =>
        throw new NotSupportedException("A value can only be added together with its serializer.");

    /// <summary>Adds the serialized value.</summary>
    /// <param name="value">The value to add to the accumulator object</param>
    /// <param name="serializer">The serializer of the value</param>
    public void Add(T value, TypeSerializer<T> serializer)
    {
        try
        {
            using var stream = new MemoryStream();
            serializer.Serialize(value, new DataOutputViewStreamWrapper(stream));
            LocalValue.Add(stream.ToArray());
        }
        catch (IOException e)
        {
            throw new IOException(
                "Failed to serialize value '" + JavaPrimitives.DeepToString(value) + "'", e);
        }
    }

    public void ResetLocal() => LocalValue.Clear();

    public void Merge(IAccumulator<T, List<byte[]>> other) => LocalValue.AddRange(other.LocalValue);

    public SerializedListAccumulator<T> Clone() => new() { LocalValue = [.. LocalValue] };

    IAccumulator<T, List<byte[]>> IAccumulator<T, List<byte[]>>.Clone() => Clone();

    /// <summary>Deserializes the objects of an accumulator.</summary>
    /// <param name="data">The serialized objects</param>
    /// <param name="serializer">The serializer of the objects</param>
    public static List<T> DeserializeList(List<byte[]> data, TypeSerializer<T> serializer) =>
        data.ConvertAll(bytes => serializer.Deserialize(new DataInputDeserializer(bytes)));

    public override string ToString() =>
        "SerializedListAccumulator: " + LocalValue.Count.ToString(CultureInfo.InvariantCulture)
            + " elements";
}
