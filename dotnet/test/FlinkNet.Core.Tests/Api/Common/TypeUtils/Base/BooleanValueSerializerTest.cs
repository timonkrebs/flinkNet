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

/// <summary>A test for the <see cref="BooleanValueSerializer"/>.</summary>
public class BooleanValueSerializerTest : ValueSerializerTestBase<BooleanValue>
{
    protected override TypeSerializer<BooleanValue> CreateSerializer() => BooleanValueSerializer.Instance;

    protected override int ExpectedLength => 1;

    protected override BooleanValue[] GetTestData() =>
    [
        // the last three are the Java test's seeded random values
        new(true),
        new(false),
        new(false),
        new(false),
        new(true),
    ];

    protected override void SerializePrimitive(BooleanValue value, IDataOutputView output) =>
        BooleanSerializer.Instance.Serialize(value.GetValue(), output);
}
