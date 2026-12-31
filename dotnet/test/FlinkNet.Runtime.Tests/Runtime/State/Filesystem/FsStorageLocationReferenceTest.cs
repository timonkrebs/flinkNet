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
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Filesystem;
using Xunit;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Tests.Runtime.State.Filesystem;

/// <summary>Tests for the encoding / decoding of storage location references.</summary>
public class FsStorageLocationReferenceTest
{
    [Fact]
    public void TestEncodeAndDecode()
    {
        var random = new Random(1);
        for (int i = 0; i < 1000; i++)
        {
            Path path = RandomPath(random);
            CheckpointStorageLocationReference reference =
                AbstractFsCheckpointStorageAccess.EncodePathAsReference(path);
            Path decoded = AbstractFsCheckpointStorageAccess.DecodePathFromReference(reference);
            Assert.Equal(path, decoded);
        }
    }

    [Theory]
    [InlineData(new byte[] { 0, 0 })] // too short
    [InlineData(new byte[] { 5, 0x5F, 0x3F, 0x18 })] // no path
    [InlineData(new byte[] { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12 })] // garbage
    public void TestDecodingInvalidReference(byte[] bytes) =>
        Assert.Throws<ArgumentException>(
            () => AbstractFsCheckpointStorageAccess.DecodePathFromReference(
                new CheckpointStorageLocationReference(bytes)));

    [Fact]
    public void TestDecodingDefaultReference() =>
        Assert.Throws<ArgumentException>(
            () => AbstractFsCheckpointStorageAccess.DecodePathFromReference(
                CheckpointStorageLocationReference.Default));

    private static Path RandomPath(Random random)
    {
        while (true)
        {
            var path = new StringBuilder();

            // scheme
            path.Append(RandomString(random, 1, 5, 'a', 'z'));
            path.Append("://");
            path.Append(RandomString(random, 10, 20)); // authority
            path.Append(':');
            path.Append(random.Next(50000) + 1); // port

            for (int i = random.Next(5) + 1; i > 0; i--)
            {
                path.Append('/');
                path.Append(RandomString(random, 3, 15));
            }

            try
            {
                return new Path(path.ToString());
            }
            catch (ArgumentException)
            {
                // retry with other characters
            }
        }
    }

    /// <summary>Creates a random string without surrogates, which can't be encoded one by one.</summary>
    private static string RandomString(
        Random random, int minLength, int maxLength, char minValue = '\u0001', char maxValue = '\uD7FE') =>
        new([
            .. Enumerable.Range(0, random.Next(minLength, maxLength + 1))
                .Select(_ => (char)random.Next(minValue, maxValue + 1)),
        ]);
}
