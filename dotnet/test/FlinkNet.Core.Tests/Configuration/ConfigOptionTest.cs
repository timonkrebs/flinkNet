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

/// <summary>Tests for the <see cref="ConfigOption{T}"/>.</summary>
public class ConfigOptionTest
{
    [Fact]
    public void TestDeprecationFlagForDeprecatedKeys()
    {
        ConfigOption<int> optionWithDeprecatedKeys =
            ConfigOptions.Key("key")
                .IntType()
                .DefaultValue(0)
                .WithDeprecatedKeys("deprecated1", "deprecated2");

        Assert.True(optionWithDeprecatedKeys.HasFallbackKeys);
        Assert.All(optionWithDeprecatedKeys.FallbackKeys, key => Assert.True(key.IsDeprecated));
    }

    [Fact]
    public void TestDeprecationFlagForFallbackKeys()
    {
        ConfigOption<int> optionWithFallbackKeys =
            ConfigOptions.Key("key").IntType().DefaultValue(0).WithFallbackKeys("fallback1", "fallback2");

        Assert.True(optionWithFallbackKeys.HasFallbackKeys);
        Assert.All(optionWithFallbackKeys.FallbackKeys, key => Assert.False(key.IsDeprecated));
    }

    [Fact]
    public void TestDeprecationFlagForMixedAlternativeKeys()
    {
        ConfigOption<int> optionWithMixedKeys =
            ConfigOptions.Key("key")
                .IntType()
                .DefaultValue(0)
                .WithDeprecatedKeys("deprecated1", "deprecated2")
                .WithFallbackKeys("fallback1", "fallback2");

        ILookup<bool, string> keys =
            optionWithMixedKeys.FallbackKeys.ToLookup(key => key.IsDeprecated, key => key.Key);

        Assert.Equal(["fallback1", "fallback2"], keys[false].Order());
        Assert.Equal(["deprecated1", "deprecated2"], keys[true].Order());
    }
}
