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

using System.Globalization;
using FlinkNet.Api.Common.Resources;
using Xunit;

namespace FlinkNet.Tests.Api.Common.Resources;

public class ResourceTest
{
    [Fact]
    public void TestConstructorValid()
    {
        AssertTestResourceValueEquals(0.1, new TestResource(0.1));
        AssertTestResourceValueEquals(0.1, new TestResource(0.1m));
    }

    [Fact]
    public void TestConstructorInvalidValue() =>
        Assert.Throws<ArgumentException>(() => new TestResource(-0.1));

    [Fact]
    public void TestConstructorNullName() =>
        Assert.Throws<ArgumentNullException>(() => new TestResource(null!, 0.1));

    [Theory]
    [InlineData(double.NaN)]
    [InlineData(double.PositiveInfinity)]
    [InlineData(double.NegativeInfinity)]
    public void TestConstructorNotFinite(double value) =>
        Assert.Throws<FormatException>(() => new TestResource(value));

    [Fact]
    public void TestEquals()
    {
        var v1 = new TestResource(0.1);
        var v2 = new TestResource(0.1);
        var v3 = new TestResource(0.2);
        Assert.Equal(v1, v2);
        Assert.NotEqual(v1, v3);
        Assert.NotEqual(v1, new TestResource("other", 0.1));
        Assert.False(v1.Equals(new OtherTestResource(0.1)));
        Assert.False(v1.Equals(null));
    }

    [Fact]
    public void TestEqualsIgnoringScale() => Assert.Equal(new TestResource(0.1m), new TestResource(0.10m));

    [Fact]
    public void TestHashCodeIgnoringScale() =>
        Assert.Equal(new TestResource(0.1m).GetHashCode(), new TestResource(0.10m).GetHashCode());

    [Fact]
    public void TestMerge() =>
        AssertTestResourceValueEquals(0.3, new TestResource(0.1).Merge(new TestResource(0.2)));

    // PORT NOTE: Java's test uses a CPUResource, which the compiler rejects here
    [Fact]
    public void TestMergeErrorOnDifferentTypes() =>
        Assert.Throws<ArgumentException>(() => new TestResource(0.1).Merge(new OtherTestResource(0.1)));

    [Fact]
    public void TestMergeErrorOnDifferentNames() =>
        Assert.Throws<ArgumentException>(
            () => new TestResource("name1", 0.1).Merge(new TestResource("name2", 0.1)));

    [Fact]
    public void TestSubtract() =>
        AssertTestResourceValueEquals(0.1, new TestResource(0.2).Subtract(new TestResource(0.1)));

    [Fact]
    public void TestSubtractSameValue() =>
        Assert.True(new TestResource(0.2).Subtract(new TestResource(0.2)).IsZero);

    [Fact]
    public void TestSubtractLargerValue()
    {
        ArgumentException exception = Assert.Throws<ArgumentException>(
            () => new TestResource(0.1).Subtract(new TestResource(0.2)));

        Assert.Equal("Try to subtract a larger resource from this one.", exception.Message);
    }

    [Fact]
    public void TestSubtractErrorOnDifferentTypes() =>
        Assert.Throws<ArgumentException>(() => new TestResource(0.1).Subtract(new OtherTestResource(0.1)));

    [Fact]
    public void TestSubtractErrorOnDifferentNames() =>
        Assert.Throws<ArgumentException>(
            () => new TestResource("name1", 0.1).Subtract(new TestResource("name2", 0.1)));

    [Fact]
    public void TestNullIsRejected()
    {
        Assert.Throws<ArgumentNullException>(() => new TestResource(0.1).Merge(null!));
        Assert.Throws<ArgumentNullException>(() => new TestResource(0.1).Subtract(null!));
    }

    [Fact]
    public void TestDivide() => AssertTestResourceValueEquals(0.4, new TestResource(0.04).Divide(0.1m));

    [Fact]
    public void TestDivideNegative() =>
        Assert.Throws<ArgumentException>(() => new TestResource(1.2).Divide(-0.5m));

    [Fact]
    public void TestDivideInteger() => AssertTestResourceValueEquals(0.03, new TestResource(0.12).Divide(4));

    [Fact]
    public void TestDivideNegativeInteger() =>
        Assert.Throws<ArgumentException>(() => new TestResource(1.2).Divide(-5));

    [Fact]
    public void TestMultiply() => AssertTestResourceValueEquals(0.06, new TestResource(0.3).Multiply(0.2m));

    [Fact]
    public void TestMultiplyNegative() =>
        Assert.Throws<ArgumentException>(() => new TestResource(0.3).Multiply(-0.2m));

    [Fact]
    public void TestMultiplyInteger() =>
        AssertTestResourceValueEquals(0.6, new TestResource(0.3).Multiply(2));

    [Fact]
    public void TestMultiplyNegativeInteger() =>
        Assert.Throws<ArgumentException>(() => new TestResource(0.3).Multiply(-2));

    [Fact]
    public void TestIsZero()
    {
        Assert.True(new TestResource(0.0).IsZero);
        Assert.False(new TestResource(1.0).IsZero);
    }

    [Fact]
    public void TestCompareTo()
    {
        var resource1 = new TestResource(0.0);
        var resource2 = new TestResource(0.0);
        var resource3 = new TestResource(1.0);

        Assert.Equal(0, resource1.CompareTo(resource1));
        Assert.Equal(0, resource2.CompareTo(resource1));
        Assert.True(resource1.CompareTo(resource3) < 0);
        Assert.True(resource3.CompareTo(resource1) > 0);
    }

    [Fact]
    public void TestCompareToFailNull() =>
        Assert.Throws<ArgumentException>(() => new TestResource(0.0).CompareTo(null));

    [Fact]
    public void TestCompareToFailDifferentType() =>
        Assert.Throws<ArgumentException>(() => new TestResource(0.0).CompareTo(new OtherTestResource(0.0)));

    [Fact]
    public void TestCompareToFailDifferentName() =>
        Assert.Throws<ArgumentException>(
            () => new TestResource("name1", 0.0).CompareTo(new TestResource("name2", 0.0)));

    /// <summary>The resources of a class can be sorted.</summary>
    [Fact]
    public void TestSort()
    {
        var resources = new List<CpuResource> { new(2), new(0.5), new(1) };

        resources.Sort();

        Assert.Equal([0.5m, 1m, 2m], resources.Select(resource => resource.Value));
    }

    /// <summary>This test assume that the scale limitation is 8.</summary>
    [Fact]
    public void TestValueScaleLimited()
    {
        AssertTestResourceValueEquals(0.1, new TestResource(0.100000001));
        AssertTestResourceValueEquals(0.33333333, new TestResource(1.0).Divide(3));
    }

    /// <summary>Digits after the eighth are cut off, not rounded. Converting the double must not round
    /// either, as a cast would do.</summary>
    [Theory]
    [InlineData(0.666666666, "0.66666666")]
    [InlineData(0.9999999999999999, "0.99999999")]
    [InlineData(12345678.12345678, "12345678.12345678")]
    [InlineData(1e-8, "0.00000001")]
    [InlineData(9.999999999999999e-9, "0")]
    [InlineData(-1e-9, "0")]
    [InlineData(1e20, "100000000000000000000")]
    public void TestValueIsRoundedDown(double value, string expected) =>
        Assert.Equal(expected, new TestResource(value).Value.ToString(CultureInfo.InvariantCulture));

    /// <summary>Flink uses the largest double for an unlimited resource, which no decimal can hold.</summary>
    [Fact]
    public void TestUnlimited()
    {
        var unlimited = new CpuResource(double.MaxValue);

        Assert.Equal(decimal.MaxValue, unlimited.Value);
        Assert.True(unlimited.CompareTo(new CpuResource(1e28)) > 0);
        Assert.Equal(unlimited, new CpuResource((double)decimal.MaxValue));
        Assert.Throws<ArgumentException>(() => new CpuResource(double.MinValue));
    }

    [Fact]
    public void TestStripTrailingZeros()
    {
        Assert.Equal("0.5", new TestResource(0.25).Multiply(2).Value.ToString(CultureInfo.InvariantCulture));
        Assert.Equal("1.2", new TestResource(1.200m).Value.ToString(CultureInfo.InvariantCulture));
    }

    // PORT NOTE: Java prints 1E+1, 1E+2 and 1E-7
    [Theory]
    [InlineData(0, "Resource(gpu: 0)")]
    [InlineData(0.5, "Resource(gpu: 0.5)")]
    [InlineData(10, "Resource(gpu: 10)")]
    [InlineData(100, "Resource(gpu: 100)")]
    [InlineData(0.0000001, "Resource(gpu: 0.0000001)")]
    public void TestToString(double value, string expected) =>
        Assert.Equal(expected, new ExternalResource("gpu", value).ToString());

    /// <summary>The results of calculations keep the name of the resource.</summary>
    [Fact]
    public void TestExternalResource()
    {
        var gpus = new ExternalResource("gpu", 2);

        Assert.Equal(new ExternalResource("gpu", 5), gpus.Merge(new ExternalResource("gpu", 3)));
        Assert.Equal(new ExternalResource("gpu", 1), gpus.Divide(2));
        Assert.Throws<ArgumentException>(() => gpus.Merge(new ExternalResource("fpga", 1)));
    }

    private static void AssertTestResourceValueEquals(double value, TestResource resource) =>
        Assert.Equal(new TestResource(value), resource);

    private class TestResource : Resource<TestResource>
    {
        private const string TestName = "TestResource";

        public TestResource(double value)
            : base(TestName, value)
        {
        }

        public TestResource(decimal value)
            : base(TestName, value)
        {
        }

        public TestResource(string name, double value)
            : base(name, value)
        {
        }

        protected override TestResource Create(decimal value) => new(value);
    }

    private sealed class OtherTestResource(double value) : TestResource(value);
}
