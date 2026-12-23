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

using FlinkNet.Core.Memory;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Util;

/// <summary>
/// Test <see cref="LinkedOptionalMap{TKey, TValue}"/> and its serializer.
///
/// <para>PORT NOTE: the tests for the functions that merge two maps are left out, since these functions
/// are not ported.</para>
/// </summary>
public class LinkedOptionalMapTest
{
    [Fact]
    public void TestUsageExample()
    {
        var map = new LinkedOptionalMap<Type, string>();

        map.Put("java.lang.String", typeof(string), "a string class");
        map.Put("scala.Option", null, "a scala Option");
        map.Put("java.lang.Boolean", typeof(bool), null);

        Assert.Equal(3, map.Count);
        Assert.Equal(["java.lang.String", "scala.Option", "java.lang.Boolean"], map.KeyNames);
        Assert.Equal(["scala.Option", "java.lang.Boolean"], map.AbsentKeysOrValues());
        Assert.True(map.HasAbsentKeysOrValues());
        Assert.Equal(
            [KeyValuePair.Create(typeof(string), "a string class")], map.GetPresentEntries());
    }

    [Fact]
    public void TestOverridingKeyWithTheSameKeyName()
    {
        var map = new LinkedOptionalMap<Type, string>();

        map.Put("java.lang.String", null, "a string class");
        map.Put("java.lang.String", typeof(string), "a string class");

        Assert.Empty(map.AbsentKeysOrValues());
        Assert.False(map.HasAbsentKeysOrValues());
        Assert.Equal(1, map.Count);
    }

    [Fact]
    public void TestOverridingKeysAndValuesWithTheSameKeyName()
    {
        var map = new LinkedOptionalMap<Type, string>();

        map.Put("java.lang.String", null, null);
        map.Put("java.lang.String", typeof(string), "a string class");

        Assert.Empty(map.AbsentKeysOrValues());
    }

    [Fact]
    public void TestOverridingAValueWithMissingKeyShouldBeConsideredAsAbsent()
    {
        var map = new LinkedOptionalMap<Type, string>();

        map.Put("java.lang.String", null, null);
        map.Put("java.lang.String", null, "a string class");

        Assert.Equal(["java.lang.String"], map.AbsentKeysOrValues());
        Assert.Equal("a string class", map.Single().Value);
    }

    /// <summary>An absent key or value does not replace one that is present, and the entry keeps its
    /// position.</summary>
    [Fact]
    public void TestOverridingPreservesTheOrder()
    {
        var map = new LinkedOptionalMap<Type, string>();

        map.Put("a", typeof(string), "aaa");
        map.Put("b", typeof(bool), "bbb");
        map.Put("a", typeof(int), "ccc");
        map.Put("a", null, null);

        Assert.Equal(
            [KeyValuePair.Create(typeof(int), "ccc"), KeyValuePair.Create(typeof(bool), "bbb")],
            map.GetPresentEntries());
        Assert.Throws<ArgumentNullException>(() => map.Put(null!, typeof(int), "a"));
    }

    [Fact]
    public void TestSerializer()
    {
        var map = new LinkedOptionalMap<string, string>();
        map.Put("a", "key", "value");
        map.Put("b", "unreadable", "value2");
        map.Put("c", null, null);
        map.Put("d", "key4", "value4");
        var output = new DataOutputSerializer(64);
        LinkedOptionalMapSerializer.WriteOptionalMap(
            output, map, (key, text) => key.WriteUTF(text), (value, text) => value.WriteUTF(text));

        // an item does not have to be read to its end
        LinkedOptionalMap<string, string> copy = LinkedOptionalMapSerializer.ReadOptionalMap(
            new DataInputDeserializer(output.GetCopyOfBuffer()),
            (key, name) => name == "b" ? null : name + key.ReadUTF(),
            (value, name) => name + value.ReadUTF());

        Assert.Equal(
            [("a", "akey", "avalue"), ("b", null, "bvalue2"), ("c", null, null), ("d", "dkey4", "dvalue4")],
            copy.Select(entry => (entry.KeyName, entry.Key, entry.Value)));
    }

    [Fact]
    public void TestReadCorruptedData()
    {
        var exception = Assert.Throws<InvalidOperationException>(
            () => LinkedOptionalMapSerializer.ReadOptionalMap<string, string>(
                new DataInputDeserializer([0, 0, 0, 0, 0, 0, 0, 5]), (_, _) => null, (_, _) => null));
        Assert.Equal("Corrupted stream received header 5", exception.Message);
    }
}
