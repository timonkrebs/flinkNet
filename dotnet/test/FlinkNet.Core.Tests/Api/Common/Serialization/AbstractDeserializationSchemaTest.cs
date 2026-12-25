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

using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.Functions.Util;
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Tuples;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Api.Common.Serialization;

/// <summary>Tests for the <see cref="AbstractDeserializationSchema{T}"/>.</summary>
public class AbstractDeserializationSchemaTest
{
    [Fact]
    public void TestTypeExtractionTuple()
    {
        TypeInformation<Tuple2<byte[], byte[]>> type = new TupleSchema().ProducedType;

        Assert.Equal(TypeInformation.Of<Tuple2<byte[], byte[]>>(), type);
    }

    [Fact]
    public void TestTypeWithoutTypeInformation() =>
        Assert.Throws<InvalidTypesException>(() => new GenericSchema<Stream>());

    /// <summary>In Java, a generic schema is an error because the type argument is erased.</summary>
    [Fact]
    public void TestTypeExtractionGeneric() =>
        Assert.Equal(BasicTypeInfo.LongTypeInfo, new GenericSchema<long>().ProducedType);

    [Fact]
    public void TestIndirectGenericExtension()
    {
        TypeInformation<string> type = new IndirectExtension().ProducedType;

        Assert.Equal(BasicTypeInfo.StringTypeInfo, type);
    }

    // ------------------------------------------------------------------------
    //  not in Java
    // ------------------------------------------------------------------------

    [Fact]
    public void TestGivenTypeInformation()
    {
        TypeInformation<string> type = new IndirectExtension().ProducedType;

        Assert.Same(type, new SchemaWithTypeInformation<string>(type).ProducedType);
        Assert.Throws<ArgumentNullException>(() => new SchemaWithTypeInformation<string>(null!));
    }

    [Fact]
    public void TestSkipMessage()
    {
        IDeserializationSchema<string> schema = new IndirectExtension();
        var elements = new List<string>();

        schema.Deserialize([0], new ListCollector<string>(elements));
        schema.Deserialize([1], new ListCollector<string>(elements));

        Assert.Equal(["1"], elements);
        Assert.False(schema.IsEndOfStream("1"));
    }

    [Fact]
    public void TestSkipMessageOfValueType()
    {
        IDeserializationSchema<int> schema = new PositiveIntSchema();
        var elements = new List<int>();

        foreach (byte message in new byte[] { 3, 0, 4 })
        {
            schema.Deserialize([message], new ListCollector<int>(elements));
        }

        Assert.Equal([3, 4], elements);
    }

    [Fact]
    public void TestDefaultValueIsNoSkippedMessage()
    {
        IDeserializationSchema<int> schema = new MinimalSchema();
        var elements = new List<int>();

        schema.Open(null!);
        schema.Deserialize([0], new ListCollector<int>(elements));

        Assert.Equal([0], elements);
    }

    // ------------------------------------------------------------------------
    //  Test types
    // ------------------------------------------------------------------------

    private sealed class TupleSchema : AbstractDeserializationSchema<Tuple2<byte[], byte[]>>
    {
        public override Tuple2<byte[], byte[]> Deserialize(byte[] message) =>
            throw new NotSupportedException();
    }

    private class GenericSchema<T> : AbstractDeserializationSchema<T>
    {
        public override T? Deserialize(byte[] message) => throw new NotSupportedException();
    }

    private sealed class IndirectExtension : GenericSchema<string>
    {
        public override string? Deserialize(byte[] message) => message[0] == 0 ? null : message[0].ToString();
    }

    private sealed class SchemaWithTypeInformation<T>(TypeInformation<T> typeInfo)
        : AbstractDeserializationSchema<T>(typeInfo)
    {
        public override T? Deserialize(byte[] message) => throw new NotSupportedException();
    }

    private sealed class PositiveIntSchema : AbstractDeserializationSchema<int>
    {
        public override int Deserialize(byte[] message) => message[0];

        public override void Deserialize(byte[] message, ICollector<int> output)
        {
            if (Deserialize(message) is > 0 and int element)
            {
                output.Collect(element);
            }
        }
    }

    private sealed class MinimalSchema : IDeserializationSchema<int>
    {
        public TypeInformation<int> ProducedType => BasicTypeInfo.IntTypeInfo;

        public int Deserialize(byte[] message) => message[0];

        public bool IsEndOfStream(int nextElement) => false;
    }
}
