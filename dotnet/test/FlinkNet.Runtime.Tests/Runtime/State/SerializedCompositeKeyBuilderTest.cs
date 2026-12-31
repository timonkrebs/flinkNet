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
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.State;
using Xunit;

namespace FlinkNet.Tests.Runtime.State;

/// <summary>Test for <see cref="SerializedCompositeKeyBuilder{TKey}"/>.</summary>
public class SerializedCompositeKeyBuilderTest
{
    private static readonly int[] TestParallelisms = [64, 4096];
    private static readonly int[] TestInts = [42, 4711];
    private static readonly string[] TestStrings = ["test123", "abc"];

    [Fact]
    public void TestSetKey()
    {
        foreach (int parallelism in TestParallelisms)
        {
            CheckSetKey(IntSerializer.Instance, TestInts, parallelism);
            CheckSetKey(StringSerializer.Instance, TestStrings, parallelism);
        }
    }

    /// <summary>Not in Java: the exact format. If the key and the namespace have a variable length, the
    /// length follows them.</summary>
    [Fact]
    public void TestFormat()
    {
        // a string is saved with its length + 1
        var builder = new SerializedCompositeKeyBuilder<string>(
            StringSerializer.Instance, keyGroupPrefixBytes: 2, initialSize: 32);
        builder.SetKeyAndKeyGroup("abc", 258);
        Assert.Equal(
            [1, 2, 4, (byte)'a', (byte)'b', (byte)'c', 4, 3, (byte)'x', (byte)'y', 3],
            builder.BuildCompositeKeyNamespace("xy", StringSerializer.Instance));
        builder.SetNamespace("xy", StringSerializer.Instance);
        Assert.Equal(
            [1, 2, 4, (byte)'a', (byte)'b', (byte)'c', 4, 3, (byte)'x', (byte)'y', 3, 0, 0, 0, 7],
            builder.BuildCompositeKeyUserKey(7, IntSerializer.Instance));
        Assert.Equal(
            [1, 2, 4, (byte)'a', (byte)'b', (byte)'c', 0, 0, 0, 9],
            builder.BuildCompositeKeyNamespace(9, IntSerializer.Instance));
    }

    [Theory]
    [InlineData(false)] // Java's testSetKeyNamespace
    [InlineData(true)] // Java's testSetKeyNamespaceWithSet
    public void TestSetKeyNamespace(bool setAndBuild)
    {
        foreach (int parallelism in TestParallelisms)
        {
            CheckSetKeyNamespace(
                IntSerializer.Instance, IntSerializer.Instance, TestInts, TestInts, parallelism, setAndBuild);
            CheckSetKeyNamespace(
                IntSerializer.Instance,
                StringSerializer.Instance,
                TestInts,
                TestStrings,
                parallelism,
                setAndBuild);
            CheckSetKeyNamespace(
                StringSerializer.Instance,
                IntSerializer.Instance,
                TestStrings,
                TestInts,
                parallelism,
                setAndBuild);
            CheckSetKeyNamespace(
                StringSerializer.Instance,
                StringSerializer.Instance,
                TestStrings,
                TestStrings,
                parallelism,
                setAndBuild);
        }
    }

    [Theory]
    [InlineData(false)] // Java's testSetKeyNamespaceUserKey
    [InlineData(true)] // Java's testSetKeyNamespaceUserKeyWithSet
    public void TestSetKeyNamespaceUserKey(bool setAndBuild)
    {
        foreach (int parallelism in TestParallelisms)
        {
            CheckSetKeyNamespaceUserKey(IntSerializer.Instance, TestInts, parallelism, setAndBuild);
            CheckSetKeyNamespaceUserKey(StringSerializer.Instance, TestStrings, parallelism, setAndBuild);
        }
    }

    private static void CheckSetKeyNamespaceUserKey<TUserKey>(
        TypeSerializer<TUserKey> userKeySerializer,
        TUserKey[] testUserKeys,
        int parallelism,
        bool setAndBuild)
    {
        CheckSetKeyNamespaceUserKey(
            IntSerializer.Instance,
            IntSerializer.Instance,
            userKeySerializer,
            TestInts,
            TestInts,
            testUserKeys,
            parallelism,
            setAndBuild);
        CheckSetKeyNamespaceUserKey(
            IntSerializer.Instance,
            StringSerializer.Instance,
            userKeySerializer,
            TestInts,
            TestStrings,
            testUserKeys,
            parallelism,
            setAndBuild);
        CheckSetKeyNamespaceUserKey(
            StringSerializer.Instance,
            IntSerializer.Instance,
            userKeySerializer,
            TestStrings,
            TestInts,
            testUserKeys,
            parallelism,
            setAndBuild);
        CheckSetKeyNamespaceUserKey(
            StringSerializer.Instance,
            StringSerializer.Instance,
            userKeySerializer,
            TestStrings,
            TestStrings,
            testUserKeys,
            parallelism,
            setAndBuild);
    }

    private static void CheckSetKey<TKey>(
        TypeSerializer<TKey> serializer, TKey[] testKeys, int maxParallelism)
    {
        int prefixBytes = CompositeKeySerializationUtils.ComputeRequiredBytesInKeyGroupPrefix(maxParallelism);
        var keyBuilder = new SerializedCompositeKeyBuilder<TKey>(serializer, prefixBytes, 128);
        foreach (TKey testKey in testKeys)
        {
            int keyGroup = SetKeyAndReturnKeyGroup(keyBuilder, testKey, maxParallelism);
            var deserializer = new DataInputDeserializer(keyBuilder.Build());
            AssertKeyKeyGroupBytes(testKey, keyGroup, prefixBytes, serializer, deserializer, false);
            Assert.Equal(0, deserializer.Available);
        }
    }

    private static void CheckSetKeyNamespace<TKey, TNamespace>(
        TypeSerializer<TKey> keySerializer,
        TypeSerializer<TNamespace> namespaceSerializer,
        TKey[] testKeys,
        TNamespace[] testNamespaces,
        int maxParallelism,
        bool setAndBuild)
    {
        int prefixBytes = CompositeKeySerializationUtils.ComputeRequiredBytesInKeyGroupPrefix(maxParallelism);
        var keyBuilder = new SerializedCompositeKeyBuilder<TKey>(keySerializer, prefixBytes, 128);
        bool ambiguousPossible = keyBuilder.IsAmbiguousCompositeKeyPossible(namespaceSerializer);

        foreach (TKey testKey in testKeys)
        {
            int keyGroup = SetKeyAndReturnKeyGroup(keyBuilder, testKey, maxParallelism);
            foreach (TNamespace testNamespace in testNamespaces)
            {
                byte[] compositeBytes;
                if (setAndBuild)
                {
                    keyBuilder.SetNamespace(testNamespace, namespaceSerializer);
                    compositeBytes = keyBuilder.Build();
                }
                else
                {
                    compositeBytes = keyBuilder.BuildCompositeKeyNamespace(
                        testNamespace, namespaceSerializer);
                }
                var deserializer = new DataInputDeserializer(compositeBytes);
                AssertKeyKeyGroupBytes(
                    testKey, keyGroup, prefixBytes, keySerializer, deserializer, ambiguousPossible);
                Assert.Equal(testNamespace, CompositeKeySerializationUtils.ReadNamespace(
                    namespaceSerializer, deserializer, ambiguousPossible));
                Assert.Equal(0, deserializer.Available);
            }
        }
    }

    private static void CheckSetKeyNamespaceUserKey<TKey, TNamespace, TUserKey>(
        TypeSerializer<TKey> keySerializer,
        TypeSerializer<TNamespace> namespaceSerializer,
        TypeSerializer<TUserKey> userKeySerializer,
        TKey[] testKeys,
        TNamespace[] testNamespaces,
        TUserKey[] testUserKeys,
        int maxParallelism,
        bool setAndBuild)
    {
        int prefixBytes = CompositeKeySerializationUtils.ComputeRequiredBytesInKeyGroupPrefix(maxParallelism);
        var keyBuilder = new SerializedCompositeKeyBuilder<TKey>(keySerializer, prefixBytes, 128);
        bool ambiguousPossible = keyBuilder.IsAmbiguousCompositeKeyPossible(namespaceSerializer);

        foreach (TKey testKey in testKeys)
        {
            int keyGroup = SetKeyAndReturnKeyGroup(keyBuilder, testKey, maxParallelism);
            foreach (TNamespace testNamespace in testNamespaces)
            {
                if (setAndBuild)
                {
                    keyBuilder.SetNamespace(testNamespace, namespaceSerializer);
                }
                foreach (TUserKey testUserKey in testUserKeys)
                {
                    byte[] compositeBytes = setAndBuild
                        ? keyBuilder.BuildCompositeKeyUserKey(testUserKey, userKeySerializer)
                        : keyBuilder.BuildCompositeKeyNamesSpaceUserKey(
                            testNamespace, namespaceSerializer, testUserKey, userKeySerializer);
                    var deserializer = new DataInputDeserializer(compositeBytes);
                    AssertKeyKeyGroupBytes(
                        testKey, keyGroup, prefixBytes, keySerializer, deserializer, ambiguousPossible);
                    Assert.Equal(testNamespace, CompositeKeySerializationUtils.ReadNamespace(
                        namespaceSerializer, deserializer, ambiguousPossible));
                    Assert.Equal(testUserKey, userKeySerializer.Deserialize(deserializer));
                    Assert.Equal(0, deserializer.Available);
                }
            }
        }
    }

    private static int SetKeyAndReturnKeyGroup<TKey>(
        SerializedCompositeKeyBuilder<TKey> compositeKeyBuilder, TKey key, int maxParallelism)
    {
        int keyGroup = KeyGroupRangeAssignment.AssignToKeyGroup(key, maxParallelism);
        compositeKeyBuilder.SetKeyAndKeyGroup(key, keyGroup);
        return keyGroup;
    }

    private static void AssertKeyKeyGroupBytes<TKey>(
        TKey key,
        int keyGroup,
        int prefixBytes,
        TypeSerializer<TKey> typeSerializer,
        DataInputDeserializer deserializer,
        bool ambiguousCompositeKeyPossible)
    {
        Assert.Equal(keyGroup, CompositeKeySerializationUtils.ReadKeyGroup(prefixBytes, deserializer));
        Assert.Equal(key, CompositeKeySerializationUtils.ReadKey(
            typeSerializer, deserializer, ambiguousCompositeKeyPossible));
    }
}
