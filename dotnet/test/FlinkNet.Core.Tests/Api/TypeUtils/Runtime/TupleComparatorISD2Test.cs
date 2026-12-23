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

/// <summary>Tests the <see cref="TupleComparator{T}"/> with the first two fields as key.</summary>
public class TupleComparatorISD2Test : TupleComparatorTestBase<Tuple3<int, string, double>>
{
    protected override TupleComparator<Tuple3<int, string, double>> CreateComparator(bool ascending) =>
        new(
            [0, 1],
            [new IntComparator(ascending), new StringComparator(ascending)],
            [IntSerializer.Instance, StringSerializer.Instance, DoubleSerializer.Instance]);

    protected override TupleSerializer<Tuple3<int, string, double>> CreateSerializer() =>
        TupleSerializer<Tuple3<int, string, double>>.ForFields(
            IntSerializer.Instance, StringSerializer.Instance, DoubleSerializer.Instance);

    protected override Tuple3<int, string, double>[] GetSortedTestData() =>
    [
        new(4, "hello", 20.0),
        new(4, "world", 23.2),
        new(5, "hello", 20.0),
        new(5, "world", 20.0),
        new(6, "hello", 23.2),
        new(6, "world", 20.0),
        new(7, "hello", 20.0),
        new(7, "world", 23.2),
    ];
}
