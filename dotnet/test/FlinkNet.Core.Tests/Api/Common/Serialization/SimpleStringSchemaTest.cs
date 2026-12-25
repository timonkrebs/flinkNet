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

using System.Text;
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeInfo;
using Xunit;

namespace FlinkNet.Tests.Api.Common.Serialization;

/// <summary>Tests for the <see cref="SimpleStringSchema"/>.</summary>
public class SimpleStringSchemaTest
{
    [Fact]
    public void TestSerializationWithAnotherEncoding()
    {
        Encoding encoding = Encoding.BigEndianUnicode;
        const string text = "之掃描古籍版實乃姚鼐的";
        byte[] bytes = encoding.GetBytes(text);

        Assert.Equal(bytes, new SimpleStringSchema(encoding).Serialize(text));
        Assert.Equal(text, new SimpleStringSchema(encoding).Deserialize(bytes));
        Assert.Same(encoding, new SimpleStringSchema(encoding).Encoding);
        Assert.Throws<ArgumentNullException>(() => new SimpleStringSchema(null!));
    }

    // ------------------------------------------------------------------------
    //  not in Java
    // ------------------------------------------------------------------------

    [Fact]
    public void TestDefaultEncoding()
    {
        var schema = new SimpleStringSchema();

        Assert.Equal("61C3A9E68E83F09F9880", System.Convert.ToHexString(schema.Serialize("aé掃😀")));
        Assert.Equal("aé掃😀", schema.Deserialize(schema.Serialize("aé掃😀")));
        Assert.Equal(BasicTypeInfo.StringTypeInfo, schema.ProducedType);
    }

    /// <summary>The results are those of Java.</summary>
    [Fact]
    public void TestInvalidText()
    {
        var schema = new SimpleStringSchema();

        Assert.Equal("a?b?"u8.ToArray(), schema.Serialize("a\ud83db\ude00"));
        Assert.Equal(
            "a\ufffdb\ufffd\ufffd", schema.Deserialize([0x61, 0xe2, 0x82, 0x62, 0xff, 0xf0, 0x9f, 0x98]));
    }
}
