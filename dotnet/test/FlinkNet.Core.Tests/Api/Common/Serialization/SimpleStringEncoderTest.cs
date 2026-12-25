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

using System.Globalization;
using System.Text;
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Tuples;
using Xunit;

namespace FlinkNet.Tests.Api.Common.Serialization;

/// <summary>Tests for the <see cref="SimpleStringEncoder{TIn}"/>. Java has no test class for it.</summary>
public class SimpleStringEncoderTest
{
    [Fact]
    public void TestLines()
    {
        var stream = new MemoryStream();
        var encoder = new SimpleStringEncoder<string>();

        encoder.Encode("aé", stream);
        encoder.Encode("", stream);
        encoder.Encode("b\ud83d", stream);

        Assert.Equal("aé\n\nb?\n", Encoding.UTF8.GetString(stream.ToArray()));
        Assert.True(stream.CanWrite);
    }

    /// <summary>In Java, the newline would be a single byte, and all characters after it would be
    /// wrong.</summary>
    [Fact]
    public void TestNewlineInUtf16()
    {
        var stream = new MemoryStream();
        var encoder = new SimpleStringEncoder<string>(Encoding.BigEndianUnicode);

        encoder.Encode("a", stream);
        encoder.Encode("b", stream);

        Assert.Equal("0061000A0062000A", System.Convert.ToHexString(stream.ToArray()));
    }

    [Fact]
    public void TestTextOfElements()
    {
        CultureInfo culture = CultureInfo.CurrentCulture;
        try
        {
            CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo("de-DE");

            Assert.Equal("1.5\n", Encode(1.5));
            Assert.Equal("true\n", Encode(true));
            Assert.Equal("(a,1.0E10)\n", Encode(new Tuple2<string, double>("a", 1e10)));
            Assert.Equal("[1, 2]\n", Encode(new List<int> { 1, 2 }));
        }
        finally
        {
            CultureInfo.CurrentCulture = culture;
        }
    }

    [Fact]
    public void TestNull() =>
        Assert.Throws<ArgumentNullException>(
            () => new SimpleStringEncoder<string>().Encode(null!, new MemoryStream()));

    private static string Encode<T>(T element)
    {
        var stream = new MemoryStream();
        new SimpleStringEncoder<T>().Encode(element, stream);
        return Encoding.UTF8.GetString(stream.ToArray());
    }
}
