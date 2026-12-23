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

using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.Tuples;
using FlinkNet.Api.TypeUtils.Runtime;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime.Tuples.Base;

/// <summary>What the tests of comparators with nested tuples as keys have in common.</summary>
public abstract class TupleComparatorTTTTestBase
    : TupleComparatorTestBase<Tuple3<Tuple2<string, double>, Tuple2<long, long>, Tuple2<int, long>>>
{
    protected static readonly TupleSerializer<Tuple2<string, double>> Serializer0 =
        TupleSerializer<Tuple2<string, double>>.ForFields(
            StringSerializer.Instance, DoubleSerializer.Instance);

    protected static readonly TupleSerializer<Tuple2<long, long>> Serializer1 =
        TupleSerializer<Tuple2<long, long>>.ForFields(LongSerializer.Instance, LongSerializer.Instance);

    protected static readonly TupleSerializer<Tuple2<int, long>> Serializer2 =
        TupleSerializer<Tuple2<int, long>>.ForFields(IntSerializer.Instance, LongSerializer.Instance);

    protected static TupleComparator<Tuple2<string, double>> CreateComparator0(bool ascending) =>
        new(
            [0, 1],
            [new StringComparator(ascending), new DoubleComparator(ascending)],
            [StringSerializer.Instance, DoubleSerializer.Instance]);

    protected static TupleComparator<Tuple2<long, long>> CreateComparator1(bool ascending) =>
        new(
            [0, 1],
            [new LongComparator(ascending), new LongComparator(ascending)],
            [LongSerializer.Instance, LongSerializer.Instance]);

    protected static TupleComparator<Tuple2<int, long>> CreateComparator2(bool ascending) =>
        new(
            [0, 1],
            [new IntComparator(ascending), new LongComparator(ascending)],
            [IntSerializer.Instance, LongSerializer.Instance]);

    protected override TupleSerializer<Tuple3<Tuple2<string, double>, Tuple2<long, long>, Tuple2<int, long>>>
        CreateSerializer() =>
        TupleSerializer<Tuple3<Tuple2<string, double>, Tuple2<long, long>, Tuple2<int, long>>>.ForFields(
            Serializer0, Serializer1, Serializer2);

    protected override Tuple3<Tuple2<string, double>, Tuple2<long, long>, Tuple2<int, long>>[]
        GetSortedTestData() =>
    [
        new(new("hello", 1.0), new(1L, 1L), new(4, -10L)),
        new(new("hello", 2.0), new(1L, 2L), new(4, -5L)),
        new(new("hello", 3.0), new(1L, 3L), new(4, 0L)),
        new(new("hello", 3.5), new(1L, 4L), new(4, 5L)),
        new(new("hello", 4325.12), new(1L, 5L), new(4, 15L)),
        new(new("world", 1.0), new(2L, 4L), new(45, -5L)),
        new(new("world", 2.0), new(2L, 6L), new(45, 5L)),
        new(new("world", 3.0), new(2L, 8L), new(323, 2L)),
        new(new("world", 3.5), new(2L, 9L), new(323, 5L)),
        new(new("world", 4325.12), new(2L, 123L), new(555, 1L)),
    ];
}
