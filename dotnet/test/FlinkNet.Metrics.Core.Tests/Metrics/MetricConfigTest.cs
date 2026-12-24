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
using System.Numerics;
using FlinkNet.Metrics;
using Xunit;

namespace FlinkNet.Tests.Metrics;

/// <summary>Tests for <see cref="MetricConfig"/>.</summary>
public class MetricConfigTest
{
    public static TheoryData<string, Func<MetricConfig, string, object>, object> FromStringCases => new()
    {
        { "42", (c, k) => c.GetInteger(k, 0), 42 },
        { "123456789012345", (c, k) => c.GetLong(k, 0L), 123456789012345L },
        { "3.14", (c, k) => c.GetFloat(k, 0.0f), 3.14f },
        { "2.718281828", (c, k) => c.GetDouble(k, 0.0), 2.718281828 },
        { "true", (c, k) => c.GetBoolean(k, false), true },
    };

    public static TheoryData<object, Func<MetricConfig, string, object>, object> NativeTypeCases => new()
    {
        { 42, (c, k) => c.GetInteger(k, 0), 42 },
        { 123456789012345L, (c, k) => c.GetLong(k, 0L), 123456789012345L },
        { 3.14f, (c, k) => c.GetFloat(k, 0.0f), 3.14f },
        { 2.718281828, (c, k) => c.GetDouble(k, 0.0), 2.718281828 },
        { true, (c, k) => c.GetBoolean(k, false), true },
        { 42, (c, k) => c.GetString(k, "default"), "42" },
        { 123456789012345L, (c, k) => c.GetString(k, "default"), "123456789012345" },
        { 3.14f, (c, k) => c.GetString(k, "default"), "3.14" },
        { true, (c, k) => c.GetString(k, "default"), "true" },
    };

    public static TheoryData<object, Func<MetricConfig, string, object>, object> CrossTypeCases => new()
    {
        { 42, (c, k) => c.GetLong(k, 0L), 42L },
        { 100L, (c, k) => c.GetInteger(k, 0), 100 },
        { 42, (c, k) => c.GetDouble(k, 0.0), 42.0 },
        { 42, (c, k) => c.GetFloat(k, 0.0f), 42.0f },
    };

    public static TheoryData<Func<MetricConfig, string, object>, object> DefaultValueCases => new()
    {
        { (c, k) => c.GetInteger(k, 99), 99 },
        { (c, k) => c.GetLong(k, 99L), 99L },
        { (c, k) => c.GetFloat(k, 1.5f), 1.5f },
        { (c, k) => c.GetDouble(k, 1.5), 1.5 },
        { (c, k) => c.GetBoolean(k, true), true },
        { (c, k) => c.GetBoolean(k, false), false },
        { (c, k) => c.GetString(k, "default"), "default" },
    };

    [Theory]
    [MemberData(nameof(FromStringCases))]
    public void TestGetFromString(
        string storedValue, Func<MetricConfig, string, object> getter, object expected)
    {
        var config = new MetricConfig();
        config.SetProperty("key", storedValue);
        Assert.Equal(expected, getter(config, "key"));
    }

    [Theory]
    [MemberData(nameof(NativeTypeCases))]
    public void TestGetFromNativeType(
        object storedValue, Func<MetricConfig, string, object> getter, object expected)
    {
        var config = new MetricConfig { ["key"] = storedValue };
        Assert.Equal(expected, getter(config, "key"));
    }

    [Theory]
    [MemberData(nameof(CrossTypeCases))]
    public void TestGetCrossType(
        object storedValue, Func<MetricConfig, string, object> getter, object expected)
    {
        var config = new MetricConfig { ["key"] = storedValue };
        Assert.Equal(expected, getter(config, "key"));
    }

    [Theory]
    [MemberData(nameof(DefaultValueCases))]
    public void TestGetDefault(Func<MetricConfig, string, object> getter, object expected)
    {
        Assert.Equal(expected, getter(new MetricConfig(), "missing"));
    }

    public static TheoryData<object, string> StringCases => new()
    {
        { false, "false" },
        { 0.0, "0.0" },
        { -0.0, "-0.0" },
        { 2.0, "2.0" },
        { -12.5, "-12.5" },
        { 0.001, "0.001" },
        { 0.00075, "7.5E-4" },
        { 1e-5, "1.0E-5" },
        { 9999999.0, "9999999.0" },
        { 1e7, "1.0E7" },
        { -123456789.0, "-1.23456789E8" },
        { 12345678901234567890.0, "1.2345678901234567E19" },
        { 1.5e300, "1.5E300" },
        { 0.1f, "0.1" },
        { 1e10f, "1.0E10" },
        { double.NaN, "NaN" },
        { double.PositiveInfinity, "Infinity" },
        { float.NegativeInfinity, "-Infinity" },
        { -5, "-5" },
        { (sbyte)-5, "-5" },
        { BigInteger.Pow(10, 20), "100000000000000000000" },
        { 1.50m, "1.50" },
        { new List<object?> { "a", 1, 2.0, true, null }, "[a, 1, 2.0, true, null]" },
        { new Dictionary<object, object> { ["a"] = 1, [2] = "b" }, "{a=1, 2=b}" },
    };

    /// <summary>The strings are those of Java's <c>toString()</c> (outcomes verified on a JDK) in every
    /// culture.</summary>
    [Theory]
    [MemberData(nameof(StringCases))]
    public void TestGetStringIsIndependentOfCulture(object storedValue, string expected)
    {
        var config = new MetricConfig { ["key"] = storedValue };

        CultureInfo previous = CultureInfo.CurrentCulture;
        try
        {
            // a culture with its own decimal separator and minus sign
            var culture = (CultureInfo)CultureInfo.InvariantCulture.Clone();
            culture.NumberFormat.NumberDecimalSeparator = ",";
            culture.NumberFormat.NegativeSign = "\u2212";
            CultureInfo.CurrentCulture = culture;

            Assert.Equal(expected, config.GetString("key", null));
        }
        finally
        {
            CultureInfo.CurrentCulture = previous;
        }
    }

    [Fact]
    public void TestGetStringOfValuesThatContainThemselves()
    {
        List<object> shared = [2];
        List<object> list = [1, shared, shared];
        var map = new Dictionary<string, object> { ["list"] = list };
        list.Add(list);
        list.Add(map);
        map["map"] = map;
        var config = new MetricConfig { ["list"] = list, ["map"] = map };

        Assert.Equal("[1, [2], [2], [...], {list=[...], map={...}}]", config.GetString("list", null));
        Assert.Equal("{list=[1, [2], [2], [...], {...}], map={...}}", config.GetString("map", null));
    }

    /// <summary>Evaluating a lazy sequence could have side effects or never end.</summary>
    [Fact]
    public void TestGetStringDoesNotEvaluateLazySequences()
    {
        bool isEvaluated = false;
        IEnumerable<int> CreateSequence()
        {
            isEvaluated = true;
            yield return 1;
        }

        IEnumerable<int> sequence = CreateSequence();
        Assert.Equal(sequence.ToString(), new MetricConfig { ["key"] = sequence }.GetString("key", null));
        Assert.False(isEvaluated);
    }

    /// <summary>Every number can be read as a floating-point number.</summary>
    [Fact]
    public void TestGetFloatingPointFromOtherNumbers()
    {
        object[] values = [(sbyte)-5, (short)-5, -5, -5L, -5f, -5.0, -5m, new BigInteger(-5)];
        CultureInfo previous = CultureInfo.CurrentCulture;
        try
        {
            var culture = (CultureInfo)CultureInfo.InvariantCulture.Clone();
            culture.NumberFormat.NegativeSign = "\u2212";
            CultureInfo.CurrentCulture = culture;

            foreach (object value in values)
            {
                var config = new MetricConfig { ["key"] = value };
                Assert.Equal(-5f, config.GetFloat("key", 0));
                Assert.Equal(-5.0, config.GetDouble("key", 0));
            }
        }
        finally
        {
            CultureInfo.CurrentCulture = previous;
        }
    }
}
