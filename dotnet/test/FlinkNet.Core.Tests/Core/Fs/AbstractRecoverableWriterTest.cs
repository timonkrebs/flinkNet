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
using FlinkNet.Core.Fs;
using FlinkNet.Core.Io;
using FlinkNet.Util;
using Xunit;
using ICommitRecoverable = FlinkNet.Core.Fs.IRecoverableWriter.ICommitRecoverable;
using IResumeRecoverable = FlinkNet.Core.Fs.IRecoverableWriter.IResumeRecoverable;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Tests.Core.Fs;

/// <summary>
/// A base test-suite for the <see cref="IRecoverableWriter"/>. This should be subclassed to test each
/// filesystem specific writer.
/// </summary>
public abstract class AbstractRecoverableWriterTest : IDisposable
{
    private const string TestData1 = "THIS IS A TEST 1.";
    private const string TestData2 = "THIS IS A TEST 2.";
    private const string TestData3 = "THIS IS A TEST 3.";

    private readonly FileSystem _fileSystem;
    private readonly Path _testDir;
    private readonly Path _path;

    /// <param name="fileSystem">The file system to be tested.</param>
    /// <param name="basePath">The path under which this class creates a directory for its files.</param>
    protected AbstractRecoverableWriterTest(FileSystem fileSystem, Path basePath)
    {
        _fileSystem = fileSystem;
        _testDir = new Path(basePath, StringUtils.GetRandomString(new Random(), 16, 16, 'a', 'z'));
        _path = new Path(_testDir, "part-0");
        _fileSystem.Mkdirs(_testDir);
    }

    public void Dispose() => _fileSystem.Delete(_testDir, recursive: true);

    [Fact]
    public void TestCloseWithNoData()
    {
        IRecoverableWriter writer = _fileSystem.CreateRecoverableWriter();

        using RecoverableFsDataOutputStream stream = writer.Open(_path);
        AssertInProgress("");

        stream.CloseForCommit().Commit();
        AssertCommitted("");
    }

    [Fact]
    public void TestCommitAfterNormalClose()
    {
        IRecoverableWriter writer = _fileSystem.CreateRecoverableWriter();

        using RecoverableFsDataOutputStream stream = writer.Open(_path);
        Write(stream, TestData1);
        stream.CloseForCommit().Commit();

        AssertCommitted(TestData1);
    }

    [Fact]
    public void TestCommitAfterPersist()
    {
        IRecoverableWriter writer = _fileSystem.CreateRecoverableWriter();

        using RecoverableFsDataOutputStream stream = writer.Open(_path);
        Write(stream, TestData1);
        stream.Persist();
        Write(stream, TestData2);
        stream.CloseForCommit().Commit();

        AssertCommitted(TestData1 + TestData2);
    }

    // TESTS FOR RECOVERY

    private const string InitEmptyPersist = "EMPTY";
    private const string IntermWithStatePersist = "INTERM-STATE";
    private const string IntermWithNoAdditionalStatePersist = "INTERM-IMEDIATE";
    private const string FinalWithExtraState = "FINAL";

    [Fact]
    public void TestRecoverWithEmptyState() =>
        TestResumeAfterMultiplePersist(InitEmptyPersist, "", TestData3);

    [Fact]
    public void TestRecoverWithState() =>
        TestResumeAfterMultiplePersist(IntermWithStatePersist, TestData1, TestData1 + TestData3);

    [Fact]
    public void TestRecoverFromIntermWithoutAdditionalState() =>
        TestResumeAfterMultiplePersist(IntermWithNoAdditionalStatePersist, TestData1, TestData1 + TestData3);

    [Fact]
    public void TestRecoverAfterMultiplePersistsState() => TestResumeAfterMultiplePersist(
        FinalWithExtraState, TestData1 + TestData2, TestData1 + TestData2 + TestData3);

    private void TestResumeAfterMultiplePersist(
        string persistName, string expectedPostRecoveryContents, string expectedFinalContents)
    {
        IRecoverableWriter initWriter = _fileSystem.CreateRecoverableWriter();

        var recoverables = new Dictionary<string, IResumeRecoverable>();
        using (RecoverableFsDataOutputStream stream = initWriter.Open(_path))
        {
            recoverables[InitEmptyPersist] = stream.Persist();

            Write(stream, TestData1);

            recoverables[IntermWithStatePersist] = stream.Persist();
            recoverables[IntermWithNoAdditionalStatePersist] = stream.Persist();

            // and write some more data
            Write(stream, TestData2);

            recoverables[FinalWithExtraState] = stream.Persist();
        }

        ISimpleVersionedSerializer<IResumeRecoverable> serializer = initWriter.ResumeRecoverableSerializer;
        byte[] serializedRecoverable = serializer.Serialize(recoverables[persistName]);

        // get a new serializer from a new writer to make sure that no pre-initialized state leaks in.
        IRecoverableWriter newWriter = _fileSystem.CreateRecoverableWriter();
        IResumeRecoverable recoveredRecoverable =
            newWriter.ResumeRecoverableSerializer.Deserialize(serializer.Version, serializedRecoverable);

        using RecoverableFsDataOutputStream recoveredStream = newWriter.Recover(recoveredRecoverable);
        // we expect the data to be truncated
        AssertInProgress(expectedPostRecoveryContents);

        Write(recoveredStream, TestData3);
        recoveredStream.CloseForCommit().Commit();

        AssertCommitted(expectedFinalContents);
    }

    [Fact]
    public void TestCommitAfterRecovery()
    {
        IRecoverableWriter initWriter = _fileSystem.CreateRecoverableWriter();

        ICommitRecoverable recoverable;
        using (RecoverableFsDataOutputStream stream = initWriter.Open(_path))
        {
            Write(stream, TestData1);

            stream.Persist();
            stream.Persist();

            // and write some more data
            Write(stream, TestData2);

            recoverable = stream.CloseForCommit().Recoverable;
        }

        byte[] serializedRecoverable = initWriter.CommitRecoverableSerializer.Serialize(recoverable);

        // get a new serializer from a new writer to make sure that no pre-initialized state leaks in.
        IRecoverableWriter newWriter = _fileSystem.CreateRecoverableWriter();
        ISimpleVersionedSerializer<ICommitRecoverable> deserializer = newWriter.CommitRecoverableSerializer;
        ICommitRecoverable recoveredRecoverable =
            deserializer.Deserialize(deserializer.Version, serializedRecoverable);

        newWriter.RecoverForCommit(recoveredRecoverable).CommitAfterRecovery();

        AssertCommitted(TestData1 + TestData2);
    }

    // TESTS FOR EXCEPTIONS

    /// <summary>PORT NOTE: in Java, this is an <see cref="IOException"/>.</summary>
    [Fact]
    public void TestExceptionWritingAfterCloseForCommit()
    {
        IRecoverableWriter writer = _fileSystem.CreateRecoverableWriter();

        using RecoverableFsDataOutputStream stream = writer.Open(_path);
        Write(stream, TestData1);
        _ = stream.CloseForCommit().Recoverable;

        Assert.Throws<ObjectDisposedException>(() => Write(stream, TestData2));
    }

    [Fact]
    public void TestResumeAfterCommit()
    {
        IRecoverableWriter writer = _fileSystem.CreateRecoverableWriter();

        IResumeRecoverable recoverable;
        using (RecoverableFsDataOutputStream stream = writer.Open(_path))
        {
            Write(stream, TestData1);

            recoverable = stream.Persist();
            Write(stream, TestData2);

            stream.CloseForCommit().Commit();
        }

        // this should throw an exception as the file is already committed
        Assert.ThrowsAny<IOException>(() => writer.Recover(recoverable));
    }

    [Fact]
    public void TestResumeWithWrongOffset()
    {
        // this is a rather unrealistic scenario, but it is to trigger
        // truncation of the file and try to resume with missing data.

        IRecoverableWriter writer = _fileSystem.CreateRecoverableWriter();

        IResumeRecoverable recoverable1;
        IResumeRecoverable recoverable2;
        using (RecoverableFsDataOutputStream stream = writer.Open(_path))
        {
            Write(stream, TestData1);

            recoverable1 = stream.Persist();
            Write(stream, TestData2);

            recoverable2 = stream.Persist();
            Write(stream, TestData3);
        }

        using RecoverableFsDataOutputStream ignored = writer.Recover(recoverable1);

        // this should throw an exception
        Assert.ThrowsAny<IOException>(() => writer.Recover(recoverable2));
    }

    private static void Write(Stream stream, string data) => stream.Write(Encoding.UTF8.GetBytes(data));

    /// <summary>Asserts that there is only a hidden file.</summary>
    private void AssertInProgress(string expectedContent)
    {
        (string name, string content) = GetOnlyFile();
        Assert.StartsWith(".part-0.inprogress.", name);
        Assert.Equal(expectedContent, content);
    }

    /// <summary>Asserts that there is only the published file.</summary>
    private void AssertCommitted(string expectedContent) =>
        Assert.Equal(("part-0", expectedContent), GetOnlyFile());

    private (string Name, string Content) GetOnlyFile()
    {
        IFileStatus file = Assert.Single(_fileSystem.ListStatus(_testDir)!);
        using FSDataInputStream stream = _fileSystem.Open(file.Path);
        var content = new byte[file.Len];
        stream.ReadExactly(content);
        return (file.Path.GetName(), Encoding.UTF8.GetString(content));
    }
}
