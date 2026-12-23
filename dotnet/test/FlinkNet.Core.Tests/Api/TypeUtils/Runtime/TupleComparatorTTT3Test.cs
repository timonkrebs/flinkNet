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

using FlinkNet.Api.Tuples;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Tests.Api.TypeUtils.Runtime.Tuples.Base;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

/// <summary>Tests the <see cref="TupleComparator{T}"/> with three nested tuples as key.</summary>
public class TupleComparatorTTT3Test : TupleComparatorTTTTestBase
{
    protected override TupleComparator<Tuple3<Tuple2<string, double>, Tuple2<long, long>, Tuple2<int, long>>>
        CreateComparator(bool ascending) =>
        new(
            [0, 1, 2],
            [CreateComparator0(ascending), CreateComparator1(ascending), CreateComparator2(ascending)],
            [Serializer0, Serializer1, Serializer2]);
}
