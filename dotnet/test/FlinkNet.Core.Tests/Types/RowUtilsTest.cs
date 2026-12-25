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

/// <summary>Tests for <see cref="RowUtils"/>.</summary>
public class RowUtilsTest
{
    [Fact]
    public void TestCompareRowsUnordered()
    {
        List<Row> originalList =
        [
            Row.Of("a", 12, false), Row.Of("b", 12, false), Row.Of("b", 12, false), Row.Of("b", 12, true),
        ];

        List<Row> list =
        [
            Row.Of("a", 12, false), Row.Of("b", 12, false), Row.Of("b", 12, false), Row.Of("b", 12, true),
        ];
        Assert.True(RowUtils.CompareRows(originalList, list, false));

        list =
        [
            Row.Of("a", 12, false),
            Row.Of("b", 12, false),
            Row.Of("b", 12, true), // diff order here
            Row.Of("b", 12, false),
        ];
        Assert.False(RowUtils.CompareRows(originalList, list, false));
        Assert.True(RowUtils.CompareRows(originalList, list, true));

        list =
        [
            Row.Of("a", 12, false),
            Row.Of("b", 12, false),
            Row.Of("b", 12, false),
            Row.Of("b", 12, true),
            Row.Of("b", 12, true), // diff here
        ];
        Assert.False(RowUtils.CompareRows(originalList, list, true));
    }

    // --- not in the Java test ---

    [Fact]
    public void TestCompareRowsCountsDuplicates()
    {
        List<Row> l1 = [Row.Of("a"), Row.Of("a"), Row.Of("b")];
        List<Row> l2 = [Row.Of("a"), Row.Of("b"), Row.Of("b")];

        Assert.False(RowUtils.CompareRows(l1, l2, ignoreOrder: true));
        Assert.False(RowUtils.CompareRows(l2, l1, ignoreOrder: true));
        // the lists do not change
        Assert.Equal(3, l1.Count);
        Assert.Equal(3, l2.Count);
    }

    [Fact]
    public void TestCompareRowsWithoutLists()
    {
        List<Row> list = [Row.Of(1)];

        Assert.True(RowUtils.CompareRows(null, null));
        Assert.True(RowUtils.CompareRows(list, list));
        Assert.True(RowUtils.CompareRows(list, new[] { Row.Of(1) }));
        Assert.False(RowUtils.CompareRows(list, null));
        Assert.False(RowUtils.CompareRows(null, list));
        Assert.False(RowUtils.CompareRows(list, [Row.OfKind(RowKind.Delete, 1)]));
        // the order counts by default
        Assert.False(RowUtils.CompareRows([Row.Of(1), Row.Of(2)], [Row.Of(2), Row.Of(1)]));
    }
}
