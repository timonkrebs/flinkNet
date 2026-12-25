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

using FlinkNet.Core.Fs;
using Xunit;
using Path = System.IO.Path;

namespace FlinkNet.Tests.Core.Fs.Local;

/// <summary>Base class for testing implementations of <see cref="RecoverableFsDataOutputStream"/>.</summary>
public abstract class AbstractRecoverableFsDataOutputStreamTest : IDisposable
{
    public enum Event
    {
        Close,
        Flush,
        Sync,
    }

    protected DirectoryInfo Tmp { get; } =
        Directory.CreateTempSubdirectory("flinknet-recoverable-stream-test");

    public void Dispose() => Tmp.Delete(recursive: true);

    /// <summary>
    /// Tests that <see cref="RecoverableFsDataOutputStream.CloseForCommit"/> leads to a durable write to the
    /// temporary file and to target on commit.
    /// </summary>
    [Fact]
    public void TestDurableWriteOnCommit()
    {
        // Setup
        const int seed = 4711;
        var random = new Random(seed);
        var buffer = new byte[4 * 4096];
        var testLog = new List<Event>();
        string target = Path.Combine(Tmp.FullName, "target");
        string temp = Path.Combine(Tmp.FullName, "temp");

        // Create test object
        (RecoverableFsDataOutputStream testOutStreamInstance, Action actualClose) =
            CreateTestInstance(target, temp, testLog);

        // Write test data
        random.NextBytes(buffer);
        testOutStreamInstance.Write(buffer);

        // Test CloseForCommit
        Assert.Empty(testLog);
        RecoverableFsDataOutputStream.ICommitter committer = testOutStreamInstance.CloseForCommit();
        Assert.Equal([Event.Flush, Event.Sync, Event.Close], testLog);

        actualClose();
        Assert.Equal<byte[]>(buffer, File.ReadAllBytes(temp));

        // Test commit
        Assert.False(File.Exists(target));
        committer.Commit();
        Assert.True(File.Exists(target));
        Assert.Equal<byte[]>(buffer, File.ReadAllBytes(target));
    }

    /// <summary>Creates a stream that records its events.</summary>
    /// <returns>The stream, and what closes its file. The stream only records that it is closed.</returns>
    public abstract (RecoverableFsDataOutputStream Stream, Action ActualClose) CreateTestInstance(
        string target, string temp, List<Event> testLog);
}
