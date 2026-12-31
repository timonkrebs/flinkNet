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

using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Memory;

namespace FlinkNet.Runtime.State;

/// <summary>Utils for serialization and deserialization of the composite keys that consist of a key group, a
/// key and a namespace. Savepoints in the unified format contain them.</summary>
public static class CompositeKeySerializationUtils
{
    public static int ReadKeyGroup(int keyGroupPrefixBytes, IDataInputView inputView)
    {
        int keyGroup = 0;
        for (int i = 0; i < keyGroupPrefixBytes; ++i)
        {
            keyGroup <<= 8;
            keyGroup |= inputView.ReadByte();
        }
        return keyGroup;
    }

    public static TKey ReadKey<TKey>(
        TypeSerializer<TKey> keySerializer, DataInputDeserializer inputView, bool ambiguousKeyPossible)
    {
        int beforeRead = inputView.Position;
        TKey key = keySerializer.Deserialize(inputView);
        if (ambiguousKeyPossible)
        {
            int length = inputView.Position - beforeRead;
            ReadVariableIntBytes(inputView, length);
        }
        return key;
    }

    public static TNamespace ReadNamespace<TNamespace>(
        TypeSerializer<TNamespace> namespaceSerializer,
        DataInputDeserializer inputView,
        bool ambiguousKeyPossible) =>
        ReadKey(namespaceSerializer, inputView, ambiguousKeyPossible);

    public static void WriteNameSpace<TNamespace>(
        TNamespace ns,
        TypeSerializer<TNamespace> namespaceSerializer,
        DataOutputSerializer keySerializationDataOutputView,
        bool ambiguousKeyPossible) =>
        WriteKey(ns, namespaceSerializer, keySerializationDataOutputView, ambiguousKeyPossible);

    public static bool IsSerializerTypeVariableSized<T>(TypeSerializer<T> serializer) =>
        serializer.Length < 0;

    public static bool IsAmbiguousKeyPossible<TKey, TNamespace>(
        TypeSerializer<TKey> keySerializer, TypeSerializer<TNamespace> namespaceSerializer) =>
        IsSerializerTypeVariableSized(keySerializer) && IsSerializerTypeVariableSized(namespaceSerializer);

    public static void WriteKeyGroup(
        int keyGroup, int keyGroupPrefixBytes, IDataOutputView keySerializationDataOutputView)
    {
        for (int i = keyGroupPrefixBytes; --i >= 0;)
        {
            keySerializationDataOutputView.WriteByte(keyGroup >>> (i << 3));
        }
    }

    public static void WriteKey<TKey>(
        TKey key,
        TypeSerializer<TKey> keySerializer,
        DataOutputSerializer keySerializationDataOutputView,
        bool ambiguousKeyPossible)
    {
        // write key
        int beforeWrite = keySerializationDataOutputView.Length;
        keySerializer.Serialize(key, keySerializationDataOutputView);

        if (ambiguousKeyPossible)
        {
            // write size of key
            WriteVariableIntBytes(
                keySerializationDataOutputView.Length - beforeWrite, keySerializationDataOutputView);
        }
    }

    public static void ReadVariableIntBytes(IDataInputView inputView, int value)
    {
        do
        {
            inputView.ReadByte();
            value >>>= 8;
        }
        while (value != 0);
    }

    public static void WriteVariableIntBytes(int value, IDataOutputView keySerializationDataOutputView)
    {
        do
        {
            keySerializationDataOutputView.WriteByte(value);
            value >>>= 8;
        }
        while (value != 0);
    }

    public static int ComputeRequiredBytesInKeyGroupPrefix(int totalKeyGroupsInJob) =>
        totalKeyGroupsInJob > sbyte.MaxValue + 1 ? 2 : 1;
}
