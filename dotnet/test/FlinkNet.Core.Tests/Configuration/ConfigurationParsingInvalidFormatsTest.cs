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

/// <summary>Tests for reading configuration parameters with invalid formats.</summary>
public class ConfigurationParsingInvalidFormatsTest
{
    public static TheoryData<string, string> Specs()
    {
        var data = new TheoryData<string, string>();
        foreach ((string key, Spec spec) in SpecsByKey)
        {
            data.Add(key, spec.InvalidString);
        }
        return data;
    }

    private static readonly Dictionary<string, Spec> SpecsByKey = new Spec[]
    {
        Create(ConfigOptions.Key("int").IntType().DefaultValue(1), "ABC"),
        Create(ConfigOptions.Key("long").LongType().DefaultValue(1L), "ABC"),
        Create(ConfigOptions.Key("float").FloatType().DefaultValue(1F), "ABC"),
        Create(ConfigOptions.Key("double").DoubleType().DefaultValue(1D), "ABC"),
        Create(ConfigOptions.Key("boolean").BooleanType().DefaultValue(true), "ABC"),
        Create(ConfigOptions.Key("memory").MemoryType().DefaultValue(MemorySize.Parse("1kB")), "ABC"),
        Create(ConfigOptions.Key("duration").DurationType().DefaultValue(TimeSpan.FromSeconds(1)), "ABC"),
        Create(ConfigOptions.Key("enum").EnumType<TestEnum>().DefaultValue(TestEnum.Enum1), "ABC"),
        Create(
            ConfigOptions.Key("map").MapType().DefaultValue(new Dictionary<string, string>()), "ABC"),
        Create(ConfigOptions.Key("list<int>").IntType().AsList().DefaultValues(1, 2), "A;B;C"),
        Create(ConfigOptions.Key("list<string>").StringType().AsList().DefaultValues("A"), "'A;B;C"),
    }.ToDictionary(spec => spec.Key);

    [Theory]
    [MemberData(nameof(Specs))]
    public void TestInvalidStringParsingWithTryGet(string key, string invalidString)
    {
        var configuration = new Configuration();
        configuration.SetString(key, invalidString);

        ArgumentException e =
            Assert.ThrowsAny<ArgumentException>(() => SpecsByKey[key].TryGet(configuration));
        Assert.Contains($"Could not parse value '{invalidString}' for key '{key}'", e.Message);
    }

    [Theory]
    [MemberData(nameof(Specs))]
    public void TestInvalidStringParsingWithGet(string key, string invalidString)
    {
        var configuration = new Configuration();
        configuration.SetString(key, invalidString);

        ArgumentException e = Assert.ThrowsAny<ArgumentException>(() => SpecsByKey[key].Get(configuration));
        Assert.Contains($"Could not parse value '{invalidString}' for key '{key}'", e.Message);
    }

    private static Spec Create<T>(ConfigOption<T> option, string invalidString) =>
        new(option.Key, invalidString, c => c.TryGet(option, out _), c => c.Get(option));

    private sealed record Spec(
        string Key, string InvalidString, Action<Configuration> TryGet, Action<Configuration> Get);

    private enum TestEnum
    {
        Enum1,
        Enum2,
    }
}
