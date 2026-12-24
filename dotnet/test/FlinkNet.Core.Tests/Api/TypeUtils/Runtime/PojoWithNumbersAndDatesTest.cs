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
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Tests.Api.Common.TypeUtils;
using Xunit;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

/// <summary>Tests for a POJO whose fields are numbers, dates and times with and without null.</summary>
public class PojoWithNumbersAndDatesTest : SerializerTestBase<PojoWithNumbersAndDatesTest.Order>
{
    protected override TypeSerializer<Order> CreateSerializer() =>
        TypeInformation.Of<Order>().CreateSerializer(new SerializerConfigImpl());

    protected override int ExpectedLength => -1;

    protected override Order[] GetTestData() =>
    [
        new(),
        new()
        {
            Id = Guid.Parse("f81d4fae-7dec-11d0-a765-00a0c91e6bf6"),
            Amount = 12.50m,
            Discount = -0.5m,
            Number = BigInteger.Pow(3, 100),
            Created = new DateTime(2026, 12, 24, 10, 15, 30, DateTimeKind.Utc),
            Paid = new DateTimeOffset(2026, 12, 24, 10, 15, 30, 123, 456, TimeSpan.FromHours(1)),
            Due = new DateOnly(2027, 1, 23),
            Delivery = new TimeOnly(18, 30),
            Validity = TimeSpan.FromDays(14),
        },
        new() { Amount = 12.5m, Created = new DateTime(2026, 12, 24, 10, 15, 30), Discount = 0 },
    ];

    // equality in .NET ignores trailing zeros, the kind and the offset
    protected override bool DeepEquals(Order expected, Order actual) =>
        expected == actual
            && expected.Amount.Scale == actual.Amount.Scale
            && expected.Created.Kind == actual.Created.Kind
            && expected.Paid?.Offset == actual.Paid?.Offset;

    [Theory]
    [InlineData("Id")]
    [InlineData("Amount")]
    [InlineData("Number")]
    [InlineData("Created")]
    [InlineData("Due")]
    [InlineData("Validity")]
    public void TestKey(string field)
    {
        TypeComparator<Order> comparator = ComparatorTestUtils.CreateComparator<Order>(field);
        Order[] data = GetTestData();

        Assert.True(comparator.Compare(data[0], data[1]) < 0);
        Assert.Equal(0, comparator.Compare(data[1], data[1] with { Discount = null, Paid = null }));
    }

    /// <summary>Two records with the same amount and time have the same key, even if they differ in what
    /// equality in .NET ignores.</summary>
    [Fact]
    public void TestEqualKeys()
    {
        TypeComparator<Order> comparator = ComparatorTestUtils.CreateComparator<Order>("Amount", "Created");
        Order[] data = GetTestData();

        Assert.Equal(0, comparator.Compare(data[1], data[2]));
        Assert.Equal(comparator.Hash(data[1]), comparator.Hash(data[2]));
        Assert.True(data[1].Amount.Scale != data[2].Amount.Scale);
        Assert.True(data[1].Created.Kind != data[2].Created.Kind);
    }

    public sealed record Order
    {
        public Guid Id { get; set; }

        public decimal Amount { get; set; }

        public decimal? Discount { get; set; }

        public BigInteger Number { get; set; }

        public DateTime Created { get; set; }

        public DateTimeOffset? Paid { get; set; }

        public DateOnly Due { get; set; }

        public TimeOnly? Delivery { get; set; }

        public TimeSpan Validity { get; set; }
    }
}
