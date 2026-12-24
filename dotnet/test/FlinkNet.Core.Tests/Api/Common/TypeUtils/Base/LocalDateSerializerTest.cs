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

namespace FlinkNet.Tests.Api.Common.TypeUtils.Base;

/// <summary>A test for the <see cref="LocalDateSerializer"/>.</summary>
public class LocalDateSerializerTest : NullSupportingSerializerTestBase<DateOnly>
{
    protected override TypeSerializer<DateOnly> CreateSerializer() => new LocalDateSerializer();

    protected override int ExpectedLength => 6;

    protected override DateOnly ExpectedInstance => new(1970, 1, 1);

    protected override DateOnly[] GetTestData() =>
    [
        DateOnly.MinValue,
        new(1970, 1, 1),
        new(1990, 10, 14),
        new(2013, 8, 12),
        new(2040, 5, 12),
        DateOnly.MaxValue,
    ];

    protected override (DateOnly? Value, string Data)[] GetSerializedData() =>
    [
        (null, "800000008000"),
        (new(2026, 12, 24), "000007EA0C18"),
        (DateOnly.MinValue, "000000010101"),
        (DateOnly.MaxValue, "0000270F0C1F"),
    ];
}
