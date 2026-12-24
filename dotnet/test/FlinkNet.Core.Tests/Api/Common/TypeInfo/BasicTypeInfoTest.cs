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

using System.Numerics;
using FlinkNet.Api.Common;
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Tests.Api.Common.TypeUtils;
using Xunit;

namespace FlinkNet.Tests.Api.Common.TypeInfo;

/// <summary>Tests for <see cref="BasicTypeInfo"/>.</summary>
public class BasicTypeInfoTest : TypeInformationTestBase
{
    protected override TypeInformation[] GetTestData() =>
    [
        BasicTypeInfo.StringTypeInfo,
        BasicTypeInfo.BooleanTypeInfo,
        BasicTypeInfo.ByteTypeInfo,
        BasicTypeInfo.ShortTypeInfo,
        BasicTypeInfo.IntTypeInfo,
        BasicTypeInfo.LongTypeInfo,
        BasicTypeInfo.FloatTypeInfo,
        BasicTypeInfo.DoubleTypeInfo,
        BasicTypeInfo.CharTypeInfo,
        BasicTypeInfo.BigIntTypeInfo,
        BasicTypeInfo.BigDecTypeInfo,
        BasicTypeInfo.InstantTypeInfo,
        BasicTypeInfo.GuidTypeInfo,
        BasicTypeInfo.TimeSpanTypeInfo,
    ];

    [Fact]
    public void TestProperties()
    {
        BasicTypeInfo<int> intInfo = BasicTypeInfo.IntTypeInfo;
        Assert.True(intInfo.IsBasicType);
        Assert.False(intInfo.IsTupleType);
        Assert.Equal(1, intInfo.Arity);
        Assert.Equal(1, intInfo.TotalFields);
        Assert.Equal(typeof(int), intInfo.TypeClass);
        Assert.True(intInfo.IsKeyType);
        Assert.Equal("Int32", intInfo.ToString());
    }

    /// <summary>Type information of different types can be handled together through the
    /// non-generic base, as Java does with <c>TypeInformation&lt;?&gt;</c>.</summary>
    [Fact]
    public void TestNonGenericBase()
    {
        TypeInformation[] infos = [BasicTypeInfo.IntTypeInfo, BasicTypeInfo.StringTypeInfo];

        Assert.Equal([typeof(int), typeof(string)], infos.Select(info => info.TypeClass));
        Assert.All(infos, info => Assert.True(info.IsBasicType && info.IsKeyType));
        Assert.All(infos, info => Assert.Equal((1, 1), (info.Arity, info.TotalFields)));
    }

    [Fact]
    public void TestCreateSerializer()
    {
        ISerializerConfig config = new ExecutionConfig().SerializerConfig;

        Assert.Same(IntSerializer.Instance, BasicTypeInfo.IntTypeInfo.CreateSerializer(config));
        Assert.Same(StringSerializer.Instance, BasicTypeInfo.StringTypeInfo.CreateSerializer(config));
        Assert.Same(DoubleSerializer.Instance, BasicTypeInfo.DoubleTypeInfo.CreateSerializer(config));
        Assert.Same(BigIntSerializer.Instance, BasicTypeInfo.BigIntTypeInfo.CreateSerializer(config));
        Assert.Same(BigDecSerializer.Instance, BasicTypeInfo.BigDecTypeInfo.CreateSerializer(config));
        Assert.Same(InstantSerializer.Instance, BasicTypeInfo.InstantTypeInfo.CreateSerializer(config));
        Assert.Same(GuidSerializer.Instance, BasicTypeInfo.GuidTypeInfo.CreateSerializer(config));
        Assert.Same(TimeSpanSerializer.Instance, BasicTypeInfo.TimeSpanTypeInfo.CreateSerializer(config));
    }

    [Fact]
    public void TestCreateComparator()
    {
        Check<StringComparator, string>(BasicTypeInfo.StringTypeInfo, "a", "b");
        Check<BooleanComparator, bool>(BasicTypeInfo.BooleanTypeInfo, false, true);
        Check<ByteComparator, sbyte>(BasicTypeInfo.ByteTypeInfo, -1, 1);
        Check<ShortComparator, short>(BasicTypeInfo.ShortTypeInfo, -1, 1);
        Check<IntComparator, int>(BasicTypeInfo.IntTypeInfo, -1, 1);
        Check<LongComparator, long>(BasicTypeInfo.LongTypeInfo, -1, 1);
        Check<FloatComparator, float>(BasicTypeInfo.FloatTypeInfo, -1, 1);
        Check<DoubleComparator, double>(BasicTypeInfo.DoubleTypeInfo, -1, 1);
        Check<CharComparator, char>(BasicTypeInfo.CharTypeInfo, 'a', 'b');
        Check<BigIntComparator, BigInteger>(BasicTypeInfo.BigIntTypeInfo, -1, 1);
        Check<BigDecComparator, decimal>(BasicTypeInfo.BigDecTypeInfo, -1, 1);
        Check<InstantComparator, DateTimeOffset>(
            BasicTypeInfo.InstantTypeInfo, DateTimeOffset.UnixEpoch, DateTimeOffset.MaxValue);
        Check<GuidComparator, Guid>(
            BasicTypeInfo.GuidTypeInfo, Guid.Empty, Guid.Parse("f81d4fae-7dec-11d0-a765-00a0c91e6bf6"));
        Check<TimeSpanComparator, TimeSpan>(BasicTypeInfo.TimeSpanTypeInfo, TimeSpan.Zero, new(1));

        static void Check<TComparator, T>(IAtomicType<T> type, T smaller, T larger)
        {
            var config = new ExecutionConfig();
            TypeComparator<T> ascending = type.CreateComparator(true, config);
            TypeComparator<T> descending = type.CreateComparator(false, config);

            Assert.IsType<TComparator>(ascending);
            Assert.IsType<TComparator>(descending);
            Assert.True(ascending.Compare(smaller, larger) < 0);
            Assert.True(descending.Compare(smaller, larger) > 0);

            // a comparator keeps the reference it compares with, so it must not be shared
            Assert.NotSame(ascending, type.CreateComparator(true, config));
        }
    }

    [Fact]
    public void TestGetInfoFor()
    {
        Assert.Same(BasicTypeInfo.IntTypeInfo, BasicTypeInfo.GetInfoFor<int>());
        Assert.Same(BasicTypeInfo.StringTypeInfo, BasicTypeInfo.GetInfoFor<string>());
        Assert.Same(BasicTypeInfo.CharTypeInfo, BasicTypeInfo.GetInfoFor<char>());
        Assert.Same(BasicTypeInfo.BigIntTypeInfo, BasicTypeInfo.GetInfoFor<BigInteger>());
        Assert.Same(BasicTypeInfo.BigDecTypeInfo, BasicTypeInfo.GetInfoFor<decimal>());
        Assert.Same(BasicTypeInfo.InstantTypeInfo, BasicTypeInfo.GetInfoFor<DateTimeOffset>());
        Assert.Same(BasicTypeInfo.GuidTypeInfo, BasicTypeInfo.GetInfoFor<Guid>());
        Assert.Same(BasicTypeInfo.TimeSpanTypeInfo, BasicTypeInfo.GetInfoFor<TimeSpan>());
        Assert.Null(BasicTypeInfo.GetInfoFor<byte>());
    }

    [Fact]
    public void TestShouldAutocastTo()
    {
        Assert.True(BasicTypeInfo.ByteTypeInfo.ShouldAutocastTo(BasicTypeInfo.ShortTypeInfo));
        Assert.True(BasicTypeInfo.ByteTypeInfo.ShouldAutocastTo(BasicTypeInfo.DoubleTypeInfo));
        Assert.True(BasicTypeInfo.IntTypeInfo.ShouldAutocastTo(BasicTypeInfo.LongTypeInfo));
        Assert.True(BasicTypeInfo.LongTypeInfo.ShouldAutocastTo(BasicTypeInfo.FloatTypeInfo));
        Assert.True(BasicTypeInfo.FloatTypeInfo.ShouldAutocastTo(BasicTypeInfo.DoubleTypeInfo));

        Assert.False(BasicTypeInfo.DoubleTypeInfo.ShouldAutocastTo(BasicTypeInfo.FloatTypeInfo));
        Assert.False(BasicTypeInfo.IntTypeInfo.ShouldAutocastTo(BasicTypeInfo.ShortTypeInfo));
        Assert.False(BasicTypeInfo.StringTypeInfo.ShouldAutocastTo(BasicTypeInfo.CharTypeInfo));
    }

    [Fact]
    public void TestEquality()
    {
        Assert.Equal(BasicTypeInfo.IntTypeInfo, BasicTypeInfo.GetInfoFor<int>());
        Assert.NotEqual<object>(BasicTypeInfo.IntTypeInfo, BasicTypeInfo.LongTypeInfo);
        Assert.Equal(
            BasicTypeInfo.IntTypeInfo.GetHashCode(),
            BasicTypeInfo.GetInfoFor<int>()!.GetHashCode());
    }
}
