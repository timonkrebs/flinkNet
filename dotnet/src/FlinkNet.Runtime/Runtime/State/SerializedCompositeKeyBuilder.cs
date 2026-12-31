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

using System.Diagnostics;
using FlinkNet.Annotations;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Memory;

namespace FlinkNet.Runtime.State;

/// <summary>
/// Responsible for serialization of currentKey, currentGroup and namespace. Will reuse the previous
/// serialized currentKeyed if possible.
///
/// <para>This class is not thread-safe.</para>
/// </summary>
/// <typeparam name="TKey">type of the key.</typeparam>
[Internal]
public sealed class SerializedCompositeKeyBuilder<TKey>
{
    /// <summary>The serializer for the key.</summary>
    private readonly TypeSerializer<TKey> _keySerializer;

    /// <summary>The output to write the key into.</summary>
    private readonly DataOutputSerializer _keyOutView;

    /// <summary>The number of Key-group-prefix bytes for the key.</summary>
    private readonly int _keyGroupPrefixBytes;

    /// <summary>This flag indicates whether the key type has a variable byte size in serialization.</summary>
    private readonly bool _keySerializerTypeVariableSized;

    /// <summary>Mark for the position after the serialized key.</summary>
    private int _afterKeyMark;

    /// <summary>Mark for the position after the serialized namespace.</summary>
    private int _afterNamespaceMark;

    public SerializedCompositeKeyBuilder(
        TypeSerializer<TKey> keySerializer, int keyGroupPrefixBytes, int initialSize)
        : this(
            keySerializer,
            new DataOutputSerializer(initialSize),
            keyGroupPrefixBytes,
            CompositeKeySerializationUtils.IsSerializerTypeVariableSized(keySerializer),
            0)
    {
    }

    [VisibleForTesting]
    internal SerializedCompositeKeyBuilder(
        TypeSerializer<TKey> keySerializer,
        DataOutputSerializer keyOutView,
        int keyGroupPrefixBytes,
        bool keySerializerTypeVariableSized,
        int afterKeyMark)
    {
        _keySerializer = keySerializer;
        _keyOutView = keyOutView;
        _keyGroupPrefixBytes = keyGroupPrefixBytes;
        _keySerializerTypeVariableSized = keySerializerTypeVariableSized;
        _afterKeyMark = afterKeyMark;
    }

    /// <summary>Sets the key and key-group as prefix. This will serialize them into the buffer and the will
    /// be used to create composite keys with provided namespaces.</summary>
    /// <param name="key">the key.</param>
    /// <param name="keyGroupId">the key-group id for the key.</param>
    public void SetKeyAndKeyGroup(TKey key, int keyGroupId)
    {
        // clear buffer and mark
        _afterKeyMark = 0;
        _afterNamespaceMark = 0;
        _keyOutView.Clear();

        // write key-group
        CompositeKeySerializationUtils.WriteKeyGroup(keyGroupId, _keyGroupPrefixBytes, _keyOutView);
        // write key
        _keySerializer.Serialize(key, _keyOutView);
        _afterKeyMark = _keyOutView.Length;
    }

    /// <summary>Sets the namespace after the key. The key must be written before.</summary>
    public void SetNamespace<TNamespace>(TNamespace ns, TypeSerializer<TNamespace> namespaceSerializer)
    {
        // this should only be called when there is already a key written so that we build the composite.
        Debug.Assert(_afterKeyMark > 0, "The key must be written before.");

        _keyOutView.SetPosition(_afterKeyMark);

        bool ambiguousCompositeKeyPossible = IsAmbiguousCompositeKeyPossible(namespaceSerializer);
        if (ambiguousCompositeKeyPossible)
        {
            CompositeKeySerializationUtils.WriteVariableIntBytes(
                _afterKeyMark - _keyGroupPrefixBytes, _keyOutView);
        }
        CompositeKeySerializationUtils.WriteNameSpace(
            ns, namespaceSerializer, _keyOutView, ambiguousCompositeKeyPossible);
        _afterNamespaceMark = _keyOutView.Length;
    }

    /// <summary>Returns a serialized composite key, from the key and key-group provided in a previous call to
    /// <see cref="SetKeyAndKeyGroup"/> and the given namespace.</summary>
    /// <param name="ns">the namespace to concatenate for the serialized composite key bytes.</param>
    /// <param name="namespaceSerializer">the serializer to obtain the serialized form of the
    /// namespace.</param>
    /// <returns>the bytes for the serialized composite key of key-group, key, namespace.</returns>
    public byte[] BuildCompositeKeyNamespace<TNamespace>(
        TNamespace ns, TypeSerializer<TNamespace> namespaceSerializer)
    {
        SetNamespace(ns, namespaceSerializer);
        return Build();
    }

    /// <summary>Returns a serialized composite key, from the key and key-group provided in a previous call to
    /// <see cref="SetKeyAndKeyGroup"/> and the given namespace, followed by the given user-key.</summary>
    /// <param name="ns">the namespace to concatenate for the serialized composite key bytes.</param>
    /// <param name="namespaceSerializer">the serializer to obtain the serialized form of the
    /// namespace.</param>
    /// <param name="userKey">the user-key to concatenate for the serialized composite key, after the
    /// namespace.</param>
    /// <param name="userKeySerializer">the serializer to obtain the serialized form of the user-key.</param>
    /// <returns>the bytes for the serialized composite key of key-group, key, namespace.</returns>
    public byte[] BuildCompositeKeyNamesSpaceUserKey<TNamespace, TUserKey>(
        TNamespace ns,
        TypeSerializer<TNamespace> namespaceSerializer,
        TUserKey userKey,
        TypeSerializer<TUserKey> userKeySerializer)
    {
        SetNamespace(ns, namespaceSerializer);
        return BuildCompositeKeyUserKey(userKey, userKeySerializer);
    }

    /// <summary>Returns a serialized composite key, from the key and namespace provided before, followed by
    /// the given user-key.</summary>
    /// <param name="userKey">the user-key to concatenate for the serialized composite key, after the
    /// namespace.</param>
    /// <param name="userKeySerializer">the serializer to obtain the serialized form of the user-key.</param>
    /// <returns>the bytes for the serialized composite key of key-group, key, namespace.</returns>
    public byte[] BuildCompositeKeyUserKey<TUserKey>(
        TUserKey userKey, TypeSerializer<TUserKey> userKeySerializer)
    {
        // this should only be called when there is already a namespace written.
        Debug.Assert(_afterNamespaceMark > 0, "The namespace must be written before.");

        _keyOutView.SetPosition(_afterNamespaceMark);
        userKeySerializer.Serialize(userKey, _keyOutView);
        return Build();
    }

    /// <summary>Returns a serialized composite key, from whatever was set so far.</summary>
    public byte[] Build() => _keyOutView.GetCopyOfBuffer();

    [VisibleForTesting]
    internal bool IsAmbiguousCompositeKeyPossible<TNamespace>(
        TypeSerializer<TNamespace> namespaceSerializer) =>
        _keySerializerTypeVariableSized
            && CompositeKeySerializationUtils.IsSerializerTypeVariableSized(namespaceSerializer);
}
