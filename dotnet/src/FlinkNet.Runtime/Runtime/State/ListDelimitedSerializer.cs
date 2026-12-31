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

using System.Diagnostics.CodeAnalysis;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Memory;

namespace FlinkNet.Runtime.State;

/// <summary>Encapsulates a logic of serialization and deserialization of a list with a delimiter. Used in the
/// savepoint format.</summary>
public sealed class ListDelimitedSerializer
{
    private const byte Delimiter = (byte)',';

    private readonly DataInputDeserializer _dataInputView = new();

    private readonly DataOutputSerializer _dataOutputView = new(128);

    public List<T> DeserializeList<T>(byte[] valueBytes, TypeSerializer<T> elementSerializer)
    {
        _dataInputView.SetBuffer(valueBytes);
        List<T> result = [];
        while (TryDeserializeNextElement(_dataInputView, elementSerializer, out T? next))
        {
            result.Add(next);
        }
        return result;
    }

    public byte[] SerializeList<T>(IEnumerable<T> valueList, TypeSerializer<T> elementSerializer)
    {
        _dataOutputView.Clear();
        bool first = true;
        foreach (T value in valueList)
        {
            if (value is null)
            {
                throw new ArgumentNullException(nameof(valueList), "You cannot add null to a value list.");
            }

            if (first)
            {
                first = false;
            }
            else
            {
                _dataOutputView.Write(Delimiter);
            }
            elementSerializer.Serialize(value, _dataOutputView);
        }
        return _dataOutputView.GetCopyOfBuffer();
    }

    /// <summary>Deserializes a single element from a serialized list.</summary>
    /// <returns>whether there is another element</returns>
    public static bool TryDeserializeNextElement<T>(
        DataInputDeserializer input,
        TypeSerializer<T> elementSerializer,
        [MaybeNullWhen(false)] out T element)
    {
        if (input.Available == 0)
        {
            element = default;
            return false;
        }

        element = elementSerializer.Deserialize(input);
        if (input.Available > 0)
        {
            input.ReadByte();
        }
        return true;
    }
}
