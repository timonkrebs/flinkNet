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

using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Types;

/// <summary>Tests for <see cref="RowKind"/>. Java has no counterpart.</summary>
public class RowKindTest
{
    [Theory]
    [InlineData(RowKind.Insert, "+I", 0)]
    [InlineData(RowKind.UpdateBefore, "-U", 1)]
    [InlineData(RowKind.UpdateAfter, "+U", 2)]
    [InlineData(RowKind.Delete, "-D", 3)]
    public void TestShortStringAndByteValue(RowKind kind, string shortString, sbyte value)
    {
        Assert.Equal(shortString, kind.ShortString());
        Assert.Equal(value, kind.ToByteValue());
        Assert.Equal(kind, RowKinds.FromByteValue(value));
    }

    [Fact]
    public void TestUnknownKinds()
    {
        Assert.Equal(4, Enum.GetValues<RowKind>().Length);
        Assert.Throws<ArgumentOutOfRangeException>(() => ((RowKind)4).ShortString());
    }

    [Theory]
    [InlineData(-1, "Unsupported byte value '-1' for row kind.")]
    [InlineData(4, "Unsupported byte value '4' for row kind.")]
    public void TestUnknownByteValues(sbyte value, string message)
    {
        var e = Assert.Throws<NotSupportedException>(() => RowKinds.FromByteValue(value));
        Assert.Equal(message, e.Message);
    }
}
