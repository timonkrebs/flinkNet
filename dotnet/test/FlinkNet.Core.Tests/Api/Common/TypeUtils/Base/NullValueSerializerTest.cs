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
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Api.Common.TypeUtils.Base;

/// <summary>A test for the <see cref="NullValueSerializer"/> (Java has none).</summary>
public class NullValueSerializerTest : SerializerTestBase<NullValue>
{
    protected override TypeSerializer<NullValue> CreateSerializer() => NullValueSerializer.Instance;

    protected override int ExpectedLength => 0;

    protected override NullValue[] GetTestData() => [NullValue.GetInstance(), new()];

    /// <summary>The serializer accepts null, but reads it as the singleton. Java's serializer does not pass
    /// this check either.</summary>
    [Fact]
    public override void TestNullability() => Assert.Throws<ArgumentException>(base.TestNullability);

    /// <summary>A NullValue is always the singleton and takes no bytes, although the value's own
    /// <c>Write</c> emits a placeholder byte.</summary>
    [Fact]
    public void TestYieldsTheSingletonWithoutTouchingTheStream()
    {
        NullValueSerializer serializer = NullValueSerializer.Instance;
        var empty = new DataInputDeserializer([]);
        var output = new DataOutputSerializer(1);

        Assert.Same(NullValue.GetInstance(), serializer.CreateInstance());
        Assert.Same(NullValue.GetInstance(), serializer.Copy(new NullValue()));
        Assert.Same(NullValue.GetInstance(), serializer.Copy(new NullValue(), new NullValue()));
        Assert.Same(NullValue.GetInstance(), serializer.Deserialize(empty));
        Assert.Same(NullValue.GetInstance(), serializer.Deserialize(new NullValue(), empty));

        serializer.Serialize(new NullValue(), output);
        serializer.Copy(empty, output);
        Assert.Equal(0, output.Length);
    }
}
