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

/// <summary>Tests for the <see cref="ConfigurationUtils"/>.</summary>
public class ConfigurationUtilsTest
{
    /// <summary>Java's test for <c>createConfiguration(Properties)</c>, which
    /// <see cref="Configuration.FromMap"/> replaces.</summary>
    [Fact]
    public void TestPropertiesToConfiguration()
    {
        Dictionary<string, string> properties =
            Enumerable.Range(0, 10).ToDictionary(i => "key" + i, i => "value" + i);

        Configuration configuration = Configuration.FromMap(properties);

        Assert.All(properties, entry => Assert.Equal(entry.Value, configuration.GetString(entry.Key, "")));
        Assert.Equal(properties.Count, configuration.ToMap().Count);
    }

    [Fact]
    public void TestStandardYamlSupportLegacyPattern()
    {
        var configuration = new Configuration();
        configuration.SetString("listKey", "a;b;c");
        configuration.SetString("mapKey", "k1:v1,k2:v2");

        Assert.Equal(
            ["a", "b", "c"],
            configuration.Get(ConfigOptions.Key("listKey").StringType().AsList().NoDefaultValue()));
        Assert.Equal(
            new Dictionary<string, string> { ["k1"] = "v1", ["k2"] = "v2" },
            configuration.Get(ConfigOptions.Key("mapKey").MapType().NoDefaultValue()));
    }

    /// <summary>Some legacy values are valid YAML with a null, but not meant as such. As in Java, a list or
    /// map with a null is therefore read with the legacy pattern.</summary>
    [Fact]
    public void TestLegacyPatternWithNullInYaml()
    {
        ConfigOption<IList<string>> list = ConfigOptions.Key("key").StringType().AsList().NoDefaultValue();
        ConfigOption<IDictionary<string, string>> map = ConfigOptions.Key("key").MapType().NoDefaultValue();

        Assert.Equal(["-"], Read(list, "-"));
        Assert.Equal(["[a, null]"], Read(list, "[a, null]"));
        Assert.Equal(new Dictionary<string, string> { ["a"] = "null" }, Read(map, "a: null"));
        Assert.Equal(
            new Dictionary<string, string> { ["a"] = "1", ["b"] = "null" }, Read(map, "a:1,b: null"));
        Assert.Throws<ArgumentException>(() => Read(map, "a:1,b:"));
    }

    /// <summary>The last two maps have a number and a string as keys, but both have the same text.</summary>
    [Theory]
    [InlineData("a:1,a:2")]
    [InlineData("a:1,b:1,a:1")]
    [InlineData("{1: a, '1': b}")]
    [InlineData("{0x1: a, '1': b}")]
    public void TestDuplicateKey(string value)
    {
        ConfigOption<IDictionary<string, string>> map = ConfigOptions.Key("key").MapType().NoDefaultValue();

        Assert.Throws<ArgumentException>(() => Read(map, value));
    }

    /// <summary>As in Java, a YAML list of maps contains YAML maps, not maps in the legacy
    /// pattern.</summary>
    [Fact]
    public void TestListOfMaps()
    {
        ConfigOption<IList<IDictionary<string, string>>> maps =
            ConfigOptions.Key("key").MapType().AsList().NoDefaultValue();

        Assert.Equal(
            [
                new Dictionary<string, string> { ["a"] = "1", ["b"] = "2" },
                new Dictionary<string, string> { ["c"] = "3" },
            ],
            Read(maps, "[{a: 1, b: 2}, {c: 3}]"));
        Assert.Equal(Read(maps, "[{a: 1, b: 2}, {c: 3}]"), Read(maps, "a:1,b:2;c:3"));
        Assert.Equal([new Dictionary<string, string> { ["[a"] = "1]" }], Read(maps, "[a:1]"));
    }

    private static T Read<T>(ConfigOption<T> option, string value)
    {
        var configuration = new Configuration();
        configuration.SetString("key", value);
        return configuration.Get(option)!;
    }

    /// <summary>PORT NOTE: the order of the lines is not defined, also not in Java. The lines of a nested
    /// map stay together, which the test checks by comparing the whole text for each order of the
    /// keys.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestConvertConfigToWritableLines(bool flattenYaml)
    {
        var configuration = new Configuration();
        configuration.Set(
            ConfigOptions.Key("nested.test-list-key").StringType().AsList().NoDefaultValue(),
            ["value1", "value2", "value3"]);
        configuration.Set(
            ConfigOptions.Key("nested.test-map-key").MapType().NoDefaultValue(),
            new Dictionary<string, string> { ["key1"] = "value1", ["key2"] = "value2" });
        configuration.Set(
            ConfigOptions.Key("nested.test-duration-key").DurationType().NoDefaultValue(),
            TimeSpan.FromMilliseconds(3000));
        configuration.Set(ConfigOptions.Key("nested.test-string-key").StringType().NoDefaultValue(), "*");
        configuration.Set(ConfigOptions.Key("test-int-key").IntType().NoDefaultValue(), 1);

        IList<string> actual = ConfigurationUtils.ConvertConfigToWritableLines(configuration, flattenYaml);

        string[] expected = flattenYaml
            ?
            [
                "nested.test-list-key: [value1, value2, value3]",
                "nested.test-map-key: {key1: value1, key2: value2}",
                "nested.test-duration-key: 3 s",
                "nested.test-string-key: '*'",
                "test-int-key: 1",
            ]
            :
            [
                "nested:",
                "  test-list-key:",
                "  - value1",
                "  - value2",
                "  - value3",
                "  test-map-key:",
                "    key1: value1",
                "    key2: value2",
                "  test-duration-key: 3 s",
                "  test-string-key: '*'",
                "test-int-key: 1",
            ];
        Assert.Equal(expected.Order(StringComparer.Ordinal), actual.Order(StringComparer.Ordinal));
    }

    [Fact]
    public void TestHideSensitiveValues()
    {
        var keyValuePairs = new Dictionary<string, string>
        {
            ["foobar"] = "barfoo",
            ["secret.key"] = "12345",
            ["my.password"] = "12345",
        };

        Assert.Equal(
            new Dictionary<string, string>
            {
                ["foobar"] = "barfoo",
                ["secret.key"] = GlobalConfiguration.HiddenContent,
                ["my.password"] = GlobalConfiguration.HiddenContent,
            },
            ConfigurationUtils.HideSensitiveValues(keyValuePairs, []));
    }

    [Fact]
    public void TestGetPrefixedKeyValuePairs()
    {
        const string prefix = "test.prefix.";
        var expectedKeyValuePairs = new Dictionary<string, string> { ["k1"] = "v1", ["k2"] = "v2" };

        var configuration = new Configuration();
        foreach ((string k, string v) in expectedKeyValuePairs)
        {
            configuration.SetString(prefix + k, v);
        }

        Assert.Equal(
            expectedKeyValuePairs, ConfigurationUtils.GetPrefixedKeyValuePairs(prefix, configuration));
    }

    [Fact]
    public void TestConvertToString()
    {
        // String
        Assert.Equal("Simple String", ConfigurationUtils.ConvertToString("Simple String"));

        // Duration
        Assert.Equal("0 ms", ConfigurationUtils.ConvertToString(TimeSpan.Zero));
        Assert.Equal("123 ms", ConfigurationUtils.ConvertToString(TimeSpan.FromMilliseconds(123)));
        Assert.Equal("1234 s", ConfigurationUtils.ConvertToString(TimeSpan.FromMilliseconds(1_234_000)));
        Assert.Equal("25 h", ConfigurationUtils.ConvertToString(TimeSpan.FromHours(25)));

        // List
        Assert.Equal(
            "[Test;String, 0 ms, 42]",
            ConfigurationUtils.ConvertToString(new List<object> { "Test;String", TimeSpan.Zero, 42 }));

        // Map
        Assert.Equal(
            "{'A:,B': 'C:,D', 10: 20}",
            ConfigurationUtils.ConvertToString(
                new Dictionary<object, object> { ["A:,B"] = "C:,D", [10] = 20 }));
    }

    /// <summary>
    /// String values convert with Java's <c>Double.parseDouble</c>/<c>Float.parseFloat</c>
    /// grammar (outcomes verified on a JDK): a grouping comma is rejected rather than read as
    /// "15", while Java's type suffixes and hexadecimal floats are accepted.
    /// </summary>
    [Fact]
    public void TestFloatingPointStringsParseLikeJava()
    {
        Assert.Throws<FormatException>(() => ConfigurationUtils.ConvertToDouble("1,5"));
        Assert.Throws<FormatException>(() => ConfigurationUtils.ConvertToFloat("1,5"));
        Assert.Throws<FormatException>(() => ConfigurationUtils.ConvertToDouble("1,000.5"));

        Assert.Equal(1.5, ConfigurationUtils.ConvertToDouble(" 1.5 "));
        Assert.Equal(1.5, ConfigurationUtils.ConvertToDouble("1.5d"));
        Assert.Equal(1.5f, ConfigurationUtils.ConvertToFloat("1.5F"));
        Assert.Equal(8.0, ConfigurationUtils.ConvertToDouble("0x1p3"));
        Assert.Equal(1000f, ConfigurationUtils.ConvertToFloat("1e3"));
    }

    /// <summary>Java's <c>Integer.parseInt</c>/<c>Long.parseLong</c> accept an optional sign
    /// and digits only, rejecting surrounding white space and grouping separators (outcomes
    /// verified on a JDK).</summary>
    [Fact]
    public void TestIntegerStringsParseLikeJava()
    {
        Assert.Equal(5, ConfigurationUtils.ConvertToInt("+5"));
        Assert.Equal(-5L, ConfigurationUtils.ConvertToLong("-5"));
        Assert.Throws<FormatException>(() => ConfigurationUtils.ConvertToInt(" 5"));
        Assert.Throws<FormatException>(() => ConfigurationUtils.ConvertToInt("5 "));
        Assert.Throws<FormatException>(() => ConfigurationUtils.ConvertToLong(" 5"));
        Assert.Throws<FormatException>(() => ConfigurationUtils.ConvertToInt("1,000"));
    }
}
