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
using FlinkNet.Runtime.Plugable;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Runtime.Plugable;

/// <summary>Not in Java: tests for the classes that write and read records with a serializer.</summary>
public class DelegatesTest
{
    private readonly DataOutputSerializer _output = new(16);

    public DelegatesTest()
    {
        var serializationDelegate = new SerializationDelegate<StringValue>(StringValueSerializer.Instance)
        {
            Instance = new StringValue("a"),
        };
        serializationDelegate.Write(_output);
        serializationDelegate.Instance = new StringValue("b");
        serializationDelegate.Write(_output);

        Assert.Throws<InvalidOperationException>(
            () => serializationDelegate.Read(new DataInputDeserializer([])));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestDeserialization(bool reuse)
    {
        var instance = new StringValue();
        IDeserializationDelegate<StringValue> deserializationDelegate = reuse
            ? new ReusingDeserializationDelegate<StringValue>(StringValueSerializer.Instance)
            : new NonReusingDeserializationDelegate<StringValue>(StringValueSerializer.Instance);
        deserializationDelegate.Instance = instance;
        var input = new DataInputDeserializer(_output.GetCopyOfBuffer());

        deserializationDelegate.Read(input);
        Assert.Equal(new StringValue("a"), deserializationDelegate.Instance);
        deserializationDelegate.Read(input);
        Assert.Equal(new StringValue("b"), deserializationDelegate.Instance);

        Assert.Equal(reuse, ReferenceEquals(instance, deserializationDelegate.Instance));
        Assert.Throws<InvalidOperationException>(() => deserializationDelegate.Write(_output));
    }
}
