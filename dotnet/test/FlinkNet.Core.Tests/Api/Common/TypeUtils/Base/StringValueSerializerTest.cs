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

/// <summary>A test for the <see cref="StringValueSerializer"/>.</summary>
public class StringValueSerializerTest : ValueSerializerTestBase<StringValue>
{
    protected override TypeSerializer<StringValue> CreateSerializer() => StringValueSerializer.Instance;

    protected override int ExpectedLength => -1;

    protected override StringValue[] GetTestData() =>
    [
        new("a"),
        new(""),
        new("bcd"),
        new("jbmbmner8 jhk hj \n \t üäßß@µ"),
        new(""),
        new("non-empty"),
        new(new string('\u4e2d', 200)),
    ];

    // Strings have an offset of one in their length, which a StringValue does not need
    protected override void SerializePrimitive(StringValue value, IDataOutputView output)
    {
        WriteVarInt(value.Length);
        foreach (char c in value.GetValue())
        {
            WriteVarInt(c);
        }

        void WriteVarInt(int number)
        {
            for (; number >= 0x80; number >>= 7)
            {
                output.WriteByte(number | 0x80);
            }
            output.WriteByte(number);
        }
    }
}
