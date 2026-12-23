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
using FlinkNet.Tests.Api.TypeUtils.Runtime.Tuples.Base;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

/// <summary>Tests the <see cref="TupleComparator{T}"/> with the last two fields as key, in
/// reverse order.</summary>
public class TupleComparatorILDXC2Test : TupleComparatorTestBase<Tuple3<int, long, double>>
{
    protected override TupleComparator<Tuple3<int, long, double>> CreateComparator(bool ascending) =>
        new(
            [2, 1],
            [new DoubleComparator(ascending), new LongComparator(ascending)],
            // the Java test has the last two serializers in the wrong order, which erased types hide
            [IntSerializer.Instance, LongSerializer.Instance, DoubleSerializer.Instance]);

    protected override TupleSerializer<Tuple3<int, long, double>> CreateSerializer() =>
        TupleSerializer<Tuple3<int, long, double>>.ForFields(
            IntSerializer.Instance, LongSerializer.Instance, DoubleSerializer.Instance);

    protected override Tuple3<int, long, double>[] GetSortedTestData() =>
    [
        new(4, 4L, 20.0),
        new(4, 5L, 20.0),
        new(4, 3L, 23.0),
        new(4, 19L, 23.0),
        new(4, 17L, 24.0),
        new(4, 18L, 24.0),
        new(4, 24L, 25.0),
        new(4, 25L, 25.0),
    ];
}
