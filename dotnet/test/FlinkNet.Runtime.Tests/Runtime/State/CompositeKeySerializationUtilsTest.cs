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

using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.State;
using Xunit;

namespace FlinkNet.Tests.Runtime.State;

/// <summary>Tests for guarding <see cref="CompositeKeySerializationUtils"/>.</summary>
public class CompositeKeySerializationUtilsTest
{
    [Fact]
    public void TestIsAmbiguousKeyPossible()
    {
        Assert.False(CompositeKeySerializationUtils.IsAmbiguousKeyPossible(
            IntSerializer.Instance, IntSerializer.Instance));
        Assert.True(CompositeKeySerializationUtils.IsAmbiguousKeyPossible(
            StringSerializer.Instance, StringSerializer.Instance));

        // Not in Java
        Assert.False(CompositeKeySerializationUtils.IsAmbiguousKeyPossible(
            StringSerializer.Instance, IntSerializer.Instance));
        Assert.False(CompositeKeySerializationUtils.IsAmbiguousKeyPossible(
            IntSerializer.Instance, StringSerializer.Instance));

        // Not in Java: without a namespace, nothing follows the key
        Assert.False(CompositeKeySerializationUtils.IsAmbiguousKeyPossible(
            StringSerializer.Instance, VoidNamespaceSerializer.Instance));
    }

    [Fact]
    public void TestKeyGroupSerializationAndDeserialization()
    {
        var output = new DataOutputSerializer(8);
        for (int keyGroupPrefixBytes = 1; keyGroupPrefixBytes <= 2; ++keyGroupPrefixBytes)
        {
            // Java only tests the first 128 key groups
            for (int orgKeyGroup = 0; orgKeyGroup < 1 << (8 * keyGroupPrefixBytes); ++orgKeyGroup)
            {
                output.Clear();
                CompositeKeySerializationUtils.WriteKeyGroup(orgKeyGroup, keyGroupPrefixBytes, output);
                Assert.Equal(keyGroupPrefixBytes, output.Length);
                int deserializedKeyGroup = CompositeKeySerializationUtils.ReadKeyGroup(
                    keyGroupPrefixBytes, new DataInputDeserializer(output.GetCopyOfBuffer()));
                Assert.Equal(orgKeyGroup, deserializedKeyGroup);
            }
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestKeySerializationAndDeserialization(bool ambiguousKeyPossible)
    {
        var outputView = new DataOutputSerializer(8);
        for (int orgKey = 0; orgKey < 100; ++orgKey)
        {
            outputView.Clear();
            CompositeKeySerializationUtils.WriteKey(
                orgKey, IntSerializer.Instance, outputView, ambiguousKeyPossible);
            var inputView = new DataInputDeserializer(outputView.GetCopyOfBuffer());
            Assert.Equal(
                orgKey, CompositeKeySerializationUtils.ReadKey(
                    IntSerializer.Instance, inputView, ambiguousKeyPossible));
            Assert.Equal(0, inputView.Available);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestNamespaceSerializationAndDeserialization(bool ambiguousKeyPossible)
    {
        var outputView = new DataOutputSerializer(8);
        for (int orgNamespace = 0; orgNamespace < 100; ++orgNamespace)
        {
            outputView.Clear();
            CompositeKeySerializationUtils.WriteNameSpace(
                orgNamespace, IntSerializer.Instance, outputView, ambiguousKeyPossible);
            var inputView = new DataInputDeserializer(outputView.GetCopyOfBuffer());
            Assert.Equal(
                orgNamespace,
                CompositeKeySerializationUtils.ReadNamespace(
                    IntSerializer.Instance, inputView, ambiguousKeyPossible));
            Assert.Equal(0, inputView.Available);
        }
    }

    /// <summary>Not in Java: the length after a key can need several bytes.</summary>
    [Theory]
    [InlineData(0)]
    [InlineData(255)]
    [InlineData(256)]
    [InlineData(70_000)]
    public void TestLongKeys(int length)
    {
        string key = new('x', length);
        var outputView = new DataOutputSerializer(8);
        CompositeKeySerializationUtils.WriteKey(key, StringSerializer.Instance, outputView, true);
        CompositeKeySerializationUtils.WriteNameSpace("ns", StringSerializer.Instance, outputView, true);

        var inputView = new DataInputDeserializer(outputView.GetCopyOfBuffer());
        Assert.Equal(key, CompositeKeySerializationUtils.ReadKey(StringSerializer.Instance, inputView, true));
        Assert.Equal(
            "ns", CompositeKeySerializationUtils.ReadNamespace(StringSerializer.Instance, inputView, true));
        Assert.Equal(0, inputView.Available);
    }

    /// <summary>Not in Java: the prefix is as long as Java's for each number of key groups.</summary>
    [Theory]
    [InlineData(1, 1)]
    [InlineData(127, 1)]
    [InlineData(128, 1)]
    [InlineData(129, 2)]
    [InlineData(1 << 15, 2)]
    public void TestComputeRequiredBytesInKeyGroupPrefix(int totalKeyGroups, int expectedBytes) =>
        Assert.Equal(
            expectedBytes,
            CompositeKeySerializationUtils.ComputeRequiredBytesInKeyGroupPrefix(totalKeyGroups));
}
