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

using FlinkNet.Api.Common;
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Tuples;
using FlinkNet.Types;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Api.Common.Serialization;

/// <summary>Tests for the <see cref="TypeInformationSerializationSchema{T}"/>.</summary>
public class TypeInformationSerializationSchemaTest
{
    [Fact]
    public void TestDeSerialization()
    {
        TypeInformation<MyPojo> info = TypeInformation.Of<MyPojo>();
        var schema = new TypeInformationSerializationSchema<MyPojo>(info, new ExecutionConfig());

        MyPojo[] types =
        [
            new MyPojo(72, FromMillis(763784523L), FromMillis(88234L)),
            new MyPojo(-1, FromMillis(11111111111111L)),
            new MyPojo(42),
            new MyPojo(17, FromMillis(222763784523L)),
        ];

        foreach (MyPojo val in types)
        {
            MyPojo deserialized = schema.Deserialize(schema.Serialize(val));

            Assert.Equal(val.AField, deserialized.AField);
            Assert.Equal(val.AList, deserialized.AList);
        }
        Assert.Same(info, schema.ProducedType);
    }

    // ------------------------------------------------------------------------
    //  not in Java
    // ------------------------------------------------------------------------

    [Fact]
    public void TestSerializeAfterError()
    {
        var schema = new TypeInformationSerializationSchema<Tuple2<string, byte[]>>(
            TypeInformation.Of<Tuple2<string, byte[]>>(), new ExecutionConfig());
        byte[] expected = schema.Serialize(new("b", [1]));

        // the first field has been written before the error
        Assert.Throws<NullFieldException>(() => schema.Serialize(new("a", null!)));

        Assert.Equal(expected, schema.Serialize(new("b", [1])));
    }

    [Fact]
    public void TestIncompleteMessage()
    {
        TypeInformation<long> info = BasicTypeInfo.LongTypeInfo;
        var schema = new TypeInformationSerializationSchema<long>(
            info, info.CreateSerializer(new SerializerConfigImpl()));

        var e = Assert.Throws<FlinkRuntimeException>(() => schema.Deserialize([1, 2, 3]));

        Assert.Equal("Unable to deserialize message", e.Message);
        Assert.IsAssignableFrom<IOException>(e.InnerException);
    }

    [Fact]
    public void TestNullArguments()
    {
        TypeInformation<long> info = BasicTypeInfo.LongTypeInfo;

        Assert.Throws<ArgumentNullException>(
            () => new TypeInformationSerializationSchema<long>(info, (ExecutionConfig)null!));
        Assert.Throws<ArgumentNullException>(
            () => new TypeInformationSerializationSchema<long>(info, (TypeSerializer<long>)null!));
    }

    private static DateTime FromMillis(long millis) => DateTime.UnixEpoch.AddMilliseconds(millis);

    // ------------------------------------------------------------------------
    //  Test data types
    // ------------------------------------------------------------------------

    public class MyPojo
    {
        public int AField;
        public List<DateTime>? AList;

        public MyPojo()
        {
        }

        public MyPojo(int iVal, params DateTime[] dates)
        {
            AField = iVal;
            AList = [.. dates];
        }
    }
}
