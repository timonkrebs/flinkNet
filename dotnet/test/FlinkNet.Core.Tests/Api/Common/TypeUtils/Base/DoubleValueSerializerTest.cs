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

using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Core.Memory;
using FlinkNet.Types;

namespace FlinkNet.Tests.Api.Common.TypeUtils.Base;

/// <summary>A test for the <see cref="DoubleValueSerializer"/>.</summary>
public class DoubleValueSerializerTest : ValueSerializerTestBase<DoubleValue>
{
    // the value java.util.Random(874597969123412341L) yields in the Java test
    private static readonly double RndDouble =
        BitConverter.Int64BitsToDouble(9201894094315433351L); // 1.3830313199974127E307

    protected override TypeSerializer<DoubleValue> CreateSerializer() => DoubleValueSerializer.Instance;

    protected override int ExpectedLength => 8;

    protected override DoubleValue[] GetTestData() =>
    [
        new(0),
        new(1),
        new(-1),
        new(double.MaxValue),
        new(double.Epsilon),
        new(RndDouble),
        new(-RndDouble),
        new(double.NaN),
        new(double.NegativeInfinity),
        new(double.PositiveInfinity),
    ];

    protected override void SerializePrimitive(DoubleValue value, IDataOutputView output) =>
        DoubleSerializer.Instance.Serialize(value.GetValue(), output);
}
