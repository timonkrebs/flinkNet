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
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Core.Memory;
using FlinkNet.Tests.Api.Common.TypeUtils;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

/// <summary>Tests for the <see cref="CopyableValueSerializer{T}"/>.</summary>
public class CopyableValueSerializerTest : ValueSerializerTestBase<StringValue>
{
    protected override TypeSerializer<StringValue> CreateSerializer() =>
        new CopyableValueSerializer<StringValue>();

    protected override int ExpectedLength => -1;

    protected override StringValue[] GetTestData() =>
        [new("a"), new(""), new("bcd"), new(new string('\u4e2d', 200)), new("non-empty")];

    // the serializer leaves the format to the value
    protected override void SerializePrimitive(StringValue value, IDataOutputView output) =>
        value.Write(output);

    [Fact]
    public void TestLengthIsThatOfTheValue()
    {
        Assert.Equal(4, new CopyableValueSerializer<IntValue>().Length);
        Assert.Equal(8, new CopyableValueSerializer<DoubleValue>().Length);
        Assert.Equal(-1, new CopyableValueSerializer<StringValue>().Length);
    }

    /// <summary>A copy of the serializer must not share the instance that copies serialized data
    /// (Java returns the serializer itself).</summary>
    [Fact]
    public void TestDuplicateIsANewSerializer()
    {
        var serializer = new CopyableValueSerializer<StringValue>();
        TypeSerializer<StringValue> duplicate = serializer.Duplicate();
        Assert.NotSame(serializer, duplicate);
        Assert.Equal(serializer, duplicate);
        Assert.Equal(serializer.GetHashCode(), duplicate.GetHashCode());
    }

    [Fact]
    public void TestEquality()
    {
        Assert.Equal(new CopyableValueSerializer<IntValue>(), new CopyableValueSerializer<IntValue>());
        Assert.False(new CopyableValueSerializer<IntValue>().Equals(new CopyableValueSerializer<LongValue>()));
        Assert.False(new CopyableValueSerializer<IntValue>().Equals(new ValueSerializer<IntValue>()));
    }
}
