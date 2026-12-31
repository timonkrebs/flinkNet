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

/// <summary>Tests for <see cref="ListDelimitedSerializer"/>. Not in Java.</summary>
public class ListDelimitedSerializerTest
{
    private readonly ListDelimitedSerializer _serializer = new();

    [Fact]
    public void TestFormat()
    {
        byte[] bytes = _serializer.SerializeList([1, 2, 3], IntSerializer.Instance);
        Assert.Equal([0, 0, 0, 1, (byte)',', 0, 0, 0, 2, (byte)',', 0, 0, 0, 3], bytes);
        Assert.Equal([1, 2, 3], _serializer.DeserializeList(bytes, IntSerializer.Instance));

        // the state is not remembered
        Assert.Equal([0, 0, 0, 4], _serializer.SerializeList([4], IntSerializer.Instance));
        Assert.Equal([4], _serializer.DeserializeList([0, 0, 0, 4], IntSerializer.Instance));
        Assert.Empty(_serializer.SerializeList([], IntSerializer.Instance));
        Assert.Empty(_serializer.DeserializeList([], IntSerializer.Instance));
    }

    /// <summary>Elements that contain the delimiter are no problem.</summary>
    [Fact]
    public void TestDelimiterInElements()
    {
        string[] elements = [",", "", ",,", "a,b"];
        byte[] bytes = _serializer.SerializeList(elements, StringSerializer.Instance);
        Assert.Equal(elements, _serializer.DeserializeList(bytes, StringSerializer.Instance));

        var input = new DataInputDeserializer(bytes);
        var single = new List<string>();
        while (ListDelimitedSerializer.TryDeserializeNextElement(
            input, StringSerializer.Instance, out string? element))
        {
            single.Add(element);
        }

        Assert.Equal(elements, single);
        Assert.Equal(0, input.Available);
    }

    [Fact]
    public void TestNull() =>
        Assert.Throws<ArgumentNullException>(
            () => _serializer.SerializeList<string>(["a", null!], StringSerializer.Instance));
}
