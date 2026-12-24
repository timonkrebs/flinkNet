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

using FlinkNet.Core.Io;
using FlinkNet.Core.Memory;
using Xunit;

namespace FlinkNet.Tests.Core.Io;

/// <summary>Tests for the <see cref="VersionedIOReadableWritable"/>.</summary>
public class VersionedIOWriteableTest
{
    private const string Payload = "test";

    [Fact]
    public void TestReadSameVersion()
    {
        byte[] serialized = Write(new TestWriteable(1) { Data = Payload });

        var testWriteable = new TestWriteable(1);
        Assert.Equal(1, testWriteable.GetReadVersion());
        Read(testWriteable, serialized);

        Assert.Equal(Payload, testWriteable.Data);
    }

    [Fact]
    public void TestReadCompatibleVersion()
    {
        byte[] serialized = Write(new TestWriteable(1) { Data = Payload });

        var testWriteable = new TestWriteable(2) { CompatibleVersions = [1, 2] };
        Read(testWriteable, serialized);

        Assert.Equal(Payload, testWriteable.Data);
        Assert.Equal(1, testWriteable.GetReadVersion());
    }

    [Fact]
    public void TestReadMismatchVersion()
    {
        byte[] serialized = Write(new TestWriteable(1) { Data = Payload });

        var testWriteable = new TestWriteable(2);
        VersionMismatchException e =
            Assert.Throws<VersionMismatchException>(() => Read(testWriteable, serialized));

        Assert.Equal("Incompatible version: found 1, compatible versions are [2]", e.Message);
        Assert.Null(testWriteable.Data);
    }

    private static byte[] Write(TestWriteable testWriteable)
    {
        using var output = new MemoryStream();
        testWriteable.Write(new DataOutputViewStreamWrapper(output));
        return output.ToArray();
    }

    private static void Read(TestWriteable testWriteable, byte[] serialized)
    {
        using var input = new MemoryStream(serialized);
        testWriteable.Read(new DataInputViewStreamWrapper(input));
    }

    private sealed class TestWriteable(int version) : VersionedIOReadableWritable
    {
        public string? Data { get; set; }

        public int[]? CompatibleVersions { get; init; }

        public override int Version => version;

        public override int[] GetCompatibleVersions() =>
            CompatibleVersions ?? base.GetCompatibleVersions();

        public override void Write(IDataOutputView output)
        {
            base.Write(output);
            output.WriteUTF(Data!);
        }

        public override void Read(IDataInputView input)
        {
            base.Read(input);
            Data = input.ReadUTF();
        }
    }
}
