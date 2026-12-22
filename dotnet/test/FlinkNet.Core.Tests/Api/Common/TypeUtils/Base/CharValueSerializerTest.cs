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

/// <summary>A test for the <see cref="CharValueSerializer"/>.</summary>
public class CharValueSerializerTest : ValueSerializerTestBase<CharValue>
{
    // the value java.util.Random(874597969123412341L) yields in the Java test
    private const char RndChar = (char)72;

    protected override TypeSerializer<CharValue> CreateSerializer() => CharValueSerializer.Instance;

    protected override int ExpectedLength => 2;

    protected override CharValue[] GetTestData() =>
    [
        new('a'),
        new('@'),
        new('ä'),
        new('1'),
        new(RndChar),
        new(char.MaxValue),
        new(char.MinValue),
    ];

    protected override void SerializePrimitive(CharValue value, IDataOutputView output) =>
        CharSerializer.Instance.Serialize(value.GetValue(), output);
}
