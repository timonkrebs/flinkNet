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

using FlinkNet.Runtime.Metrics.Scope;
using Xunit;

namespace FlinkNet.Tests.Runtime.Metrics.Scope;

/// <summary>Tests for the <see cref="ScopeFormat"/>, which Java only tests together with the metric
/// groups.</summary>
public class ScopeFormatTest
{
    [Theory]
    [InlineData("<host>.<tm_id>", "h|t", "<host>.<tm_id>")]
    [InlineData("a.<other>.<>.<.<host", "a|<other>|<>|<|<host", "a.<other>.<>.<.<host")]
    [InlineData("a..b..", "a||b", "a..b..")]
    [InlineData("", "", "<empty>")]
    [InlineData("a*.*", "a*|*", "a*.*")]
    public void TestFormat(string format, string expected, string expectedFormat)
    {
        var scopeFormat = new TaskManagerScopeFormat(format);
        Assert.Equal(expected.Split('|'), scopeFormat.FormatScope("h", "t"));
        Assert.Equal(expectedFormat, scopeFormat.Format);
        Assert.Equal($"ScopeFormat '{expectedFormat}'", scopeFormat.ToString());
    }

    /// <summary>As in Java, a format that only consists of separators has no components.</summary>
    [Fact]
    public void TestOnlySeparators() => Assert.Empty(new TaskManagerScopeFormat("..").FormatScope("h", "t"));

    [Theory]
    [InlineData("*", "<empty>")]
    [InlineData("*.", "<empty>")]
    [InlineData("*.a", "a")]
    public void TestFormatOfParent(string format, string expectedFormat) =>
        Assert.Equal(
            expectedFormat, new TaskManagerJobScopeFormat(format, new TaskManagerScopeFormat("a")).Format);

    [Fact]
    public void TestMissingParent() =>
        Assert.Contains(
            "is root component",
            Assert.Throws<ArgumentException>(() => new TaskManagerScopeFormat("*.a")).Message);
}
