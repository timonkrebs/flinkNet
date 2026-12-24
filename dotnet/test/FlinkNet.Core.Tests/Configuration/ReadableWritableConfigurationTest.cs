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

using FlinkNet.Configuration;
using Xunit;

namespace FlinkNet.Tests.Configuration;

using Configuration = FlinkNet.Configuration.Configuration;
using Properties = Dictionary<string, string>;

/// <summary>
/// Tests read access (<see cref="IReadableConfig"/>) to <see cref="Configuration"/>. There are 4 different
/// test scenarios:
///
/// <list type="number">
/// <item>Tests reading an object that is kept as an object (when set directly through
/// <see cref="Configuration.Set{T}(ConfigOption{T}, T)"/>).</item>
/// <item>Tests reading an object that was read from a config file, thus is stored as a string.</item>
/// <item>Tests using the <see cref="ConfigOption{T}.DefaultValue"/> if no key is present in the
/// <see cref="Configuration"/>.</item>
/// <item>Tests that the <see cref="ConfigOption{T}.DefaultValue"/> is not used when calling
/// <see cref="IReadableConfig.TryGet{T}(ConfigOption{T}, out T)"/>.</item>
/// </list>
/// </summary>
public class ReadableWritableConfigurationTest
{
    private static readonly Dictionary<string, ITestSpec> SpecsByKey = new ITestSpec[]
    {
        new TestSpec<int>(ConfigOptions.Key("int").IntType().DefaultValue(-1), 12345, "12345"),
        new TestSpec<long>(ConfigOptions.Key("long").LongType().DefaultValue(-1L), 12345L, "12345"),
        new TestSpec<float>(ConfigOptions.Key("float").FloatType().DefaultValue(0.01F), 0.003F, "0.003"),
        new TestSpec<double>(ConfigOptions.Key("double").DoubleType().DefaultValue(0.01D), 0.003D, "0.003"),
        new TestSpec<bool>(ConfigOptions.Key("boolean").BooleanType().DefaultValue(false), true, "true"),
        new TestSpec<IList<int>>(
            ConfigOptions.Key("list<int>").IntType().AsList().DefaultValues(-1, 2, 3),
            [1, 2, 3, 4, 5],
            "[1, 2, 3, 4, 5]"),
        new TestSpec<IList<string>>(
            ConfigOptions.Key("list<string>").StringType().AsList().DefaultValues("A", "B", "C"),
            ["A;B", "C"],
            "['A;B', C]"),
        new TestSpec<TimeSpan>(
            ConfigOptions.Key("interval").DurationType().DefaultValue(TimeSpan.FromHours(3)),
            TimeSpan.FromMinutes(3),
            "3 min"),
        new TestSpec<MemorySize>(
            ConfigOptions.Key("memory").MemoryType().DefaultValue(new MemorySize(1024)),
            new MemorySize(1024 * 1024 * 1024),
            "1g"),
        new TestSpec<IDictionary<string, string>>(
            ConfigOptions.Key("properties").MapType().DefaultValue(new Properties { ["prop1"] = "value1" }),
            new Properties { ["key1"] = "value1", ["key2"] = "value2" },
            "{key1: value1, key2: value2}"),
        new TestSpec<IList<IDictionary<string, string>>>(
            ConfigOptions.Key("list<properties>")
                .MapType()
                .AsList()
                .DefaultValues(new Properties { ["prop1"] = "value1" }),
            [
                new Properties { ["key1"] = "value1", ["key2"] = "value2" },
                new Properties { ["key3"] = "value3" },
            ],
            "[{key1: value1, key2: value2}, {key3: value3}]"),
    }.ToDictionary(spec => spec.Key);

    public static TheoryData<string> Keys => new(SpecsByKey.Keys);

    [Theory]
    [MemberData(nameof(Keys))]
    public void TestTryGetFromObject(string key) => SpecsByKey[key].TestTryGetFromObject();

    [Theory]
    [MemberData(nameof(Keys))]
    public void TestTryGetFromString(string key) => SpecsByKey[key].TestTryGetFromString();

    [Theory]
    [MemberData(nameof(Keys))]
    public void TestGetDefaultValue(string key) => SpecsByKey[key].TestGetDefaultValue();

    /// <summary>Java's test overrides the default value with <c>orElse</c>.</summary>
    [Theory]
    [MemberData(nameof(Keys))]
    public void TestTryGetIgnoresDefaultValue(string key) => SpecsByKey[key].TestTryGetIgnoresDefaultValue();

    private interface ITestSpec
    {
        string Key { get; }

        void TestTryGetFromObject();

        void TestTryGetFromString();

        void TestGetDefaultValue();

        void TestTryGetIgnoresDefaultValue();
    }

    private sealed class TestSpec<T>(ConfigOption<T> option, T value, string yamlStringValue) : ITestSpec
    {
        public string Key => option.Key;

        public void TestTryGetFromObject()
        {
            var configuration = new Configuration();
            configuration.Set(option, value);

            Assert.True(configuration.TryGet(option, out T? actual));
            Assert.Equal(value, actual);
        }

        public void TestTryGetFromString()
        {
            var configuration = new Configuration();
            configuration.SetString(option.Key, yamlStringValue);

            Assert.True(configuration.TryGet(option, out T? actual));
            Assert.Equal(value, actual);
        }

        public void TestGetDefaultValue()
        {
            Assert.NotNull(option.DefaultValue);
            Assert.Equal(option.DefaultValue, new Configuration().Get(option));
        }

        public void TestTryGetIgnoresDefaultValue()
        {
            Assert.False(new Configuration().TryGet(option, out _));
        }
    }
}
