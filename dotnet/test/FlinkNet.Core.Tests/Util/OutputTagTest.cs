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
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Tuples;
using FlinkNet.Types;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Util;

public class OutputTagTest
{
    [Fact]
    public void TestNullRejected() => Assert.Throws<ArgumentNullException>(() => new OutputTag<int>(null!));

    [Fact]
    public void TestNullRejectedWithTypeInfo() =>
        Assert.Throws<ArgumentNullException>(() => new OutputTag<int>(null!, BasicTypeInfo.IntTypeInfo));

    [Fact]
    public void TestEmptyStringRejected() => Assert.Throws<ArgumentException>(() => new OutputTag<int>(""));

    [Fact]
    public void TestEmptyStringRejectedWithTypeInfo() =>
        Assert.Throws<ArgumentException>(() => new OutputTag<int>("", BasicTypeInfo.IntTypeInfo));

    [Fact]
    public void TestNullTypeInfoRejected() =>
        Assert.Throws<ArgumentNullException>(() => new OutputTag<int>("late", null!));

    /// <summary>PORT NOTE: Java can only determine the type for an anonymous subclass.</summary>
    [Fact]
    public void TestTypeIsDetermined()
    {
        var tag = new OutputTag<Tuple2<string, long>>("late-data");

        Assert.Equal("late-data", tag.Id);
        Assert.Equal(TypeInformation.Of<Tuple2<string, long>>(), tag.TypeInfo);
        Assert.Same(tag.TypeInfo, ((OutputTag)tag).TypeInfo);
    }

    /// <summary>The type of a row does not tell those of its fields, so it has to be specified.</summary>
    [Fact]
    public void TestTypeThatCannotBeDetermined()
    {
        TypeInformation<Row> typeInfo = FlinkNet.Api.Common.TypeInfo.Types.Row(BasicTypeInfo.StringTypeInfo);

        Assert.Throws<InvalidTypesException>(() => new OutputTag<Row>("late"));
        Assert.Same(typeInfo, new OutputTag<Row>("late", typeInfo).TypeInfo);
    }

    /// <summary>Only the id counts, as in Java.</summary>
    [Fact]
    public void TestEquality()
    {
        var tag = new OutputTag<string>("late");

        Assert.Equal(tag, new OutputTag<string>("late"));
        Assert.Equal(tag.GetHashCode(), new OutputTag<string>("late").GetHashCode());
        Assert.True(tag.Equals(new OutputTag<int>("late")));
        Assert.Equal(tag.GetHashCode(), new OutputTag<int>("late").GetHashCode());
        Assert.NotEqual(tag, new OutputTag<string>("early"));
        Assert.False(tag.Equals(null));
        Assert.False(tag.Equals("late"));
    }

    [Fact]
    public void TestIsResponsibleFor()
    {
        var tag = new OutputTag<string>("late");

        Assert.True(OutputTag.IsResponsibleFor(tag, new OutputTag<string>("late")));
        Assert.False(OutputTag.IsResponsibleFor(tag, new OutputTag<string>("early")));
        Assert.False(OutputTag.IsResponsibleFor(null, tag));
    }

    [Fact]
    public void TestToString() =>
        Assert.Equal("OutputTag(String, late)", new OutputTag<string>("late").ToString());
}
