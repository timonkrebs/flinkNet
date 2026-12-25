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
using FlinkNet.Core.Fs.Local;
using FlinkNet.Core.Io;
using Xunit;
using ICommitRecoverable = FlinkNet.Core.Fs.IRecoverableWriter.ICommitRecoverable;
using IResumeRecoverable = FlinkNet.Core.Fs.IRecoverableWriter.IResumeRecoverable;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Tests.Core.Fs.Local;

/// <summary>Tests for the parts of the <see cref="LocalRecoverableWriter"/> that Java does not
/// test.</summary>
public class LocalRecoverableWriterTest : IDisposable
{
    private readonly DirectoryInfo _directory = Directory.CreateTempSubdirectory("flinknet-recoverable-test");
    private readonly LocalRecoverableWriter _writer = new();

    public void Dispose() => _directory.Delete(recursive: true);

    [Fact]
    public void TestProperties()
    {
        Assert.True(_writer.SupportsResume);
        Assert.False(_writer.RequiresCleanupOfRecoverableState);
        Assert.False(_writer.CleanupRecoverableState(new LocalRecoverable("target", "temp", 0)));
    }

    /// <summary>The directories are created, and an existing file is replaced.</summary>
    [Fact]
    public void TestOpenAndCommit()
    {
        string file = FilePath("a", "b", "file");

        WriteAndCommit("first");
        Assert.Equal("first", File.ReadAllText(file));
        WriteAndCommit("2nd");
        Assert.Equal("2nd", File.ReadAllText(file));
        Assert.Equal(file, Assert.Single(Directory.GetFiles(System.IO.Path.GetDirectoryName(file)!)));

        void WriteAndCommit(string text)
        {
            using RecoverableFsDataOutputStream stream = Open(file);
            stream.Write(Encoding.UTF8.GetBytes(text));
            stream.CloseForCommit().Commit();
        }
    }

    /// <summary>The existing file can be read until the new one is published.</summary>
    [Fact]
    public void TestFileIsNotVisibleBeforeCommit()
    {
        string file = FilePath("file");
        File.WriteAllText(file, "old");

        using RecoverableFsDataOutputStream stream = Open(file);
        stream.Write("new"u8);
        RecoverableFsDataOutputStream.ICommitter committer = stream.CloseForCommit();
        Assert.Equal("old", File.ReadAllText(file));

        committer.Commit();
        Assert.Equal("new", File.ReadAllText(file));
    }

    /// <summary>Each stream has its own temporary file. The last one that is committed remains.</summary>
    [Fact]
    public void TestTwoStreamsForTheSameFile()
    {
        string file = FilePath("file");
        using RecoverableFsDataOutputStream first = Open(file);
        using RecoverableFsDataOutputStream second = Open(file);
        first.Write("first"u8);
        second.Write("second"u8);

        second.CloseForCommit().Commit();
        Assert.Equal("second", File.ReadAllText(file));
        first.CloseForCommit().Commit();
        Assert.Equal("first", File.ReadAllText(file));
        Assert.Single(_directory.GetFiles());
    }

    /// <summary>The stream of a failed task can still be open when the task is recovered.</summary>
    [Fact]
    public void TestRecoverWhileOldStreamIsOpen()
    {
        string file = FilePath("file");
        using RecoverableFsDataOutputStream oldStream = Open(file);
        oldStream.Write("persistent"u8);
        IResumeRecoverable recoverable = oldStream.Persist();
        oldStream.Write(" lost"u8);

        using RecoverableFsDataOutputStream stream = _writer.Recover(recoverable);
        Assert.Equal(10, stream.GetPos());
        stream.Write(" recovered"u8);
        Assert.Equal(20, stream.GetPos());
        oldStream.Dispose();
        stream.CloseForCommit().Commit();

        Assert.Equal("persistent recovered", File.ReadAllText(file));
    }

    /// <summary>Closing the stream neither publishes nor removes the data.</summary>
    [Fact]
    public void TestCloseWithoutCommit()
    {
        string file = FilePath("file");

        using (RecoverableFsDataOutputStream stream = Open(file))
        {
            stream.Write("text"u8);
        }

        FileInfo tempFile = Assert.Single(_directory.GetFiles());
        Assert.Matches(@"^\.file\.inprogress\.[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$", tempFile.Name);
        Assert.Equal("text", File.ReadAllText(tempFile.FullName));
    }

    /// <summary>When a task is cancelled, another thread closes its stream.</summary>
    [Fact]
    public void TestCloseWhileWriting()
    {
        using RecoverableFsDataOutputStream stream = Open(FilePath("file"));
        using var isWriting = new ManualResetEventSlim();
        Exception? exception = null;
        var writer = new Thread(() => exception = Record.Exception(WriteForever));
        writer.Start();
        Assert.True(isWriting.Wait(TimeSpan.FromSeconds(10)));

        stream.Dispose();

        Assert.True(writer.Join(TimeSpan.FromSeconds(10)));
        Assert.IsType<ObjectDisposedException>(exception);

        void WriteForever()
        {
            var data = new byte[1000];
            while (true)
            {
                stream.Write(data);
                stream.Persist();
                isWriting.Set();
            }
        }
    }

    [Fact]
    public void TestInvalidTargets()
    {
        AssertInvalid("targetFile must not be a directory", _directory.FullName);
        AssertInvalid("targetFile must not be a directory", "/");
        Assert.Contains(
            "targetFile must not be the root directory",
            Assert.Throws<ArgumentException>(
                () => LocalRecoverableWriter.GenerateStagingTempFilePath("missing")).Message);

        // a file cannot be the parent
        File.WriteAllText(FilePath("file"), "");
        var e = Assert.Throws<IOException>(() => Open(FilePath("file", "child")));
        Assert.Equal("Failed to create the parent directory: " + FilePath("file"), e.Message);

        void AssertInvalid(string message, string file) =>
            Assert.Contains(message, Assert.Throws<ArgumentException>(() => Open(file)).Message);
    }

    [Fact]
    public void TestRecoverableOfOtherFileSystem()
    {
        var recoverable = new OtherRecoverable();

        var e = Assert.Throws<ArgumentException>(() => _writer.Recover(recoverable));
        Assert.Equal("LocalFileSystem cannot recover recoverable for other file system: other", e.Message);
        e = Assert.Throws<ArgumentException>(() => _writer.RecoverForCommit(recoverable));
        Assert.Equal("LocalFileSystem cannot recover recoverable for other file system: other", e.Message);
    }

    [Fact]
    public void TestRecoverWithoutFile()
    {
        var recoverable = new LocalRecoverable(FilePath("file"), FilePath("temp"), 0);

        Assert.Throws<FileNotFoundException>(() => _writer.Recover(recoverable));
        Assert.Throws<FileNotFoundException>(() => _writer.RecoverForCommit(recoverable).Commit());
        // it might already have been published and then removed
        _writer.RecoverForCommit(recoverable).CommitAfterRecovery();

        Assert.Empty(_directory.GetFiles());
    }

    /// <summary>After a failure, a commit can be repeated.</summary>
    [Fact]
    public void TestRepeatedCommit()
    {
        string file = FilePath("file");
        using RecoverableFsDataOutputStream stream = Open(file);
        stream.Write("text"u8);
        RecoverableFsDataOutputStream.ICommitter committer = stream.CloseForCommit();

        committer.CommitAfterRecovery();
        committer.CommitAfterRecovery();
        Assert.Equal("text", File.ReadAllText(file));
        // this one expects that the file is there
        Assert.Equal(
            "Cannot clean commit: File has trailing junk data.",
            Assert.Throws<IOException>(committer.Commit).Message);
    }

    /// <summary>Only a commit after a recovery may remove data that was written later.</summary>
    [Fact]
    public void TestCommitWithTrailingData()
    {
        string file = FilePath("file");
        ICommitRecoverable recoverable;
        using (RecoverableFsDataOutputStream stream = Open(file))
        {
            stream.Write("text"u8);
            recoverable = stream.Persist();
            stream.Write(" lost"u8);
        }

        var e = Assert.Throws<IOException>(() => _writer.RecoverForCommit(recoverable).Commit());
        Assert.Equal("Cannot clean commit: File has trailing junk data.", e.Message);
        Assert.False(File.Exists(file));

        _writer.RecoverForCommit(recoverable).CommitAfterRecovery();
        Assert.Equal("text", File.ReadAllText(file));
    }

    [Fact]
    public void TestMissingData()
    {
        string tempFile = FilePath("temp");
        File.WriteAllText(tempFile, "text");
        var recoverable = new LocalRecoverable(FilePath("file"), tempFile, 5);

        AssertMissingData(() => _writer.Recover(recoverable));
        AssertMissingData(() => _writer.RecoverForCommit(recoverable).CommitAfterRecovery());
        Assert.Equal(
            "Cannot clean commit: File has trailing junk data.",
            Assert.Throws<IOException>(() => _writer.RecoverForCommit(recoverable).Commit()).Message);

        // the file is neither changed nor kept open
        using FileStream stream = File.Open(tempFile, FileMode.Open, FileAccess.ReadWrite, FileShare.None);
        Assert.Equal(4, stream.Length);

        void AssertMissingData(Action action) =>
            Assert.Equal("Missing data in tmp file: " + tempFile, Assert.Throws<IOException>(action).Message);
    }

    [Fact]
    public void TestCommitToDirectory()
    {
        string target = FilePath("file");
        using RecoverableFsDataOutputStream stream = Open(target);
        stream.Write("text"u8);
        RecoverableFsDataOutputStream.ICommitter committer = stream.CloseForCommit();
        Directory.CreateDirectory(target);

        Assert.ThrowsAny<IOException>(committer.Commit);
        Assert.ThrowsAny<IOException>(committer.CommitAfterRecovery);

        // the data is not lost
        Assert.Equal("text", File.ReadAllText(Assert.Single(_directory.GetFiles()).FullName));
    }

    /// <summary>The bytes are those of Java.</summary>
    [Fact]
    public void TestSerializer()
    {
        ISimpleVersionedSerializer<IResumeRecoverable> resumeSerializer = _writer.ResumeRecoverableSerializer;
        ISimpleVersionedSerializer<ICommitRecoverable> commitSerializer = _writer.CommitRecoverableSerializer;
        var recoverable = new LocalRecoverable("/tmp/täst", "/tmp/.täst.x", 0x0102030405060708);

        byte[] serialized = resumeSerializer.Serialize(recoverable);

        Assert.Equal(
            "574B741E" + "0807060504030201" + "0A000000" + "0D000000"
                + "2F746D702F74C3A47374" + "2F746D702F2E74C3A473742E78",
            Convert.ToHexString(serialized));
        Assert.Equal(serialized, commitSerializer.Serialize(recoverable));
        Assert.Equal(1, resumeSerializer.Version);
        Assert.Equal(1, commitSerializer.Version);
        AssertRecoverable(resumeSerializer.Deserialize(1, serialized));
        AssertRecoverable(commitSerializer.Deserialize(1, serialized));

        var e = Assert.Throws<IOException>(() => resumeSerializer.Deserialize(2, serialized));
        Assert.Equal("Unrecognized version or corrupt state: 2", e.Message);
        serialized[0]++;
        e = Assert.Throws<IOException>(() => commitSerializer.Deserialize(1, serialized));
        Assert.Equal("Corrupt data: Unexpected magic number.", e.Message);

        void AssertRecoverable(ICommitRecoverable deserialized)
        {
            var local = Assert.IsType<LocalRecoverable>(deserialized);
            Assert.Equal(
                (recoverable.TargetFile, recoverable.TempFile, recoverable.Offset),
                (local.TargetFile, local.TempFile, local.Offset));
        }
    }

    [Fact]
    public void TestRecoverable()
    {
        Assert.Equal(
            "LocalRecoverable temp @ 12 -> target", new LocalRecoverable("target", "temp", 12).ToString());
        Assert.Equal(
            "offset must be >= 0",
            Assert.Throws<ArgumentException>(() => new LocalRecoverable("target", "temp", -1)).Message);
        Assert.Throws<ArgumentNullException>(() => new LocalRecoverable(null!, "temp", 0));
        Assert.Throws<ArgumentNullException>(() => new LocalRecoverable("target", null!, 0));
    }

    private string FilePath(params string[] names) =>
        System.IO.Path.Combine([_directory.FullName, .. names]);

    private RecoverableFsDataOutputStream Open(string file) =>
        _writer.Open(Path.FromLocalFile(new FileInfo(file)));

    private sealed class OtherRecoverable : IResumeRecoverable
    {
        public override string ToString() => "other";
    }
}
