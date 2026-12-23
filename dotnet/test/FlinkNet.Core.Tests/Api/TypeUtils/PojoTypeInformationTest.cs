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

using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.TypeUtils;
using Xunit;

namespace FlinkNet.Tests.Api.TypeUtils;

/// <summary>
/// Tests for the type information of POJOs with fields of all basic types and of other POJOs.
///
/// <para>PORT NOTE: a recursive POJO is an error in the port, see
/// <see cref="PojoTypeExtractionTest"/>.</para>
/// </summary>
public class PojoTypeInformationTest
{
    [Fact]
    public void TestSimplePojoTypeExtraction()
    {
        var type = Assert.IsType<PojoTypeInfo<SimplePojo>>(TypeInformation.Of<SimplePojo>());

        // a nullable field has the same type information as one that is not nullable
        (string, TypeInformation)[] expected =
        [
            ("Bl", BasicTypeInfo.BooleanTypeInfo),
            ("Bt", BasicTypeInfo.ByteTypeInfo),
            ("Ch", BasicTypeInfo.CharTypeInfo),
            ("Dbl", BasicTypeInfo.DoubleTypeInfo),
            ("Flt", BasicTypeInfo.FloatTypeInfo),
            ("Intgr", BasicTypeInfo.IntTypeInfo),
            ("Lng", BasicTypeInfo.LongTypeInfo),
            ("Shrt", BasicTypeInfo.ShortTypeInfo),
            ("Str", BasicTypeInfo.StringTypeInfo),
            ("bl", BasicTypeInfo.BooleanTypeInfo),
            ("bt", BasicTypeInfo.ByteTypeInfo),
            ("ch", BasicTypeInfo.CharTypeInfo),
            ("dbl", BasicTypeInfo.DoubleTypeInfo),
            ("flt", BasicTypeInfo.FloatTypeInfo),
            ("intgr", BasicTypeInfo.IntTypeInfo),
            ("lng", BasicTypeInfo.LongTypeInfo),
            ("shrt", BasicTypeInfo.ShortTypeInfo),
        ];
        Assert.Equal(expected, type.GetFieldNames().Select((name, pos) => (name, type.GetTypeAt(pos))));
    }

    [Fact]
    public void TestNestedPojoTypeExtraction()
    {
        var type = Assert.IsAssignableFrom<CompositeType<NestedPojoOuter>>(
            TypeInformation.Of<NestedPojoOuter>());

        Assert.Equal(BasicTypeInfo.IntTypeInfo, type.GetTypeAt("IntField"));
        Assert.IsType<PojoTypeInfo<NestedPojoInner>>(type.GetTypeAt("Inner"));
        Assert.Equal(BasicTypeInfo.StringTypeInfo, type.GetTypeAt("Inner.Field"));
    }

    public class SimplePojo
    {
        public string? Str;
        public bool? Bl;
        public bool bl;
        public sbyte? Bt;
        public sbyte bt;
        public short? Shrt;
        public short shrt;
        public int? Intgr;
        public int intgr;
        public long? Lng;
        public long lng;
        public float? Flt;
        public float flt;
        public double? Dbl;
        public double dbl;
        public char? Ch;
        public char ch;
    }

    public class NestedPojoInner
    {
        public string? Field;
    }

    public class NestedPojoOuter
    {
        public int? IntField;
        public NestedPojoInner? Inner;
    }
}
