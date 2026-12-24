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
using FlinkNet.Core.Fs;
using FlinkNet.Core.Fs.Local;
using Xunit;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Tests.Core.Fs.Local;

/// <summary>
/// This class tests the functionality of the <see cref="LocalFileSystem"/> class in its components.
/// In particular, file/directory access, creation, deletion, read, write is tested.
/// </summary>
public class LocalFileSystemTest : IDisposable
{
    private readonly string _tmpDir =
        Directory.CreateTempSubdirectory("flinknet-localfs-test").FullName;

    public void Dispose()
    {
        if (Directory.Exists(_tmpDir))
        {
            Directory.Delete(_tmpDir, recursive: true);
        }
    }

    private Path TempPath(string name) => new(new Path(_tmpDir.Replace('\\', '/')), name);

    [Fact]
    public void TestLocalFilesystem()
    {
        FileSystem lfs = FileSystem.GetLocalFileSystem();

        Path pathToTempFolder = TempPath("dir");
        Path pathToTmpFile = new(pathToTempFolder, "test_file");

        // the temporary directory does not yet exist
        Assert.False(lfs.Exists(pathToTempFolder));

        // create the directory
        Assert.True(lfs.Mkdirs(pathToTempFolder));
        Assert.True(lfs.Exists(pathToTempFolder));
        Assert.True(lfs.GetFileStatus(pathToTempFolder).IsDir);

        // write some data into a file
        byte[] testBytes = Encoding.UTF8.GetBytes("Hello FlinkNet local file system!");
        using (FSDataOutputStream outStream = lfs.Create(pathToTmpFile, FileSystem.WriteMode.NoOverwrite))
        {
            outStream.Write(testBytes, 0, testBytes.Length);
            Assert.Equal(testBytes.Length, outStream.GetPos());
            outStream.Sync();
        }

        // the file exists and has the right size
        IFileStatus status = lfs.GetFileStatus(pathToTmpFile);
        Assert.False(status.IsDir);
        Assert.Equal(testBytes.Length, status.Len);
        Assert.True(status.ModificationTime > 0);

        // read the data back, with a seek in between
        using (FSDataInputStream inStream = lfs.Open(pathToTmpFile))
        {
            byte[] buffer = new byte[testBytes.Length];
            inStream.Seek(6);
            Assert.Equal(6, inStream.GetPos());
            int read = inStream.Read(buffer, 0, buffer.Length - 6);
            Assert.Equal(testBytes.Length - 6, read);

            inStream.Seek(0);
            int total = 0;
            while (total < buffer.Length)
            {
                total += inStream.Read(buffer, total, buffer.Length - total);
            }
            Assert.Equal<byte[]>(testBytes, buffer);
        }

        // a single block without location information (as in Java)
        IBlockLocation[] locations = lfs.GetFileBlockLocations(status, 0, status.Len);
        Assert.Single(locations);
        Assert.Empty(locations[0].GetHosts());
        Assert.Equal(status.Len, locations[0].Length);

        // NO_OVERWRITE refuses to overwrite
        Assert.Throws<IOException>(() => lfs.Create(pathToTmpFile, FileSystem.WriteMode.NoOverwrite));

        // OVERWRITE truncates
        using (FSDataOutputStream outStream = lfs.Create(pathToTmpFile, FileSystem.WriteMode.Overwrite))
        {
            outStream.WriteByte(42);
        }
        Assert.Equal(1, lfs.GetFileStatus(pathToTmpFile).Len);

        // list the directory
        IFileStatus listed = Assert.Single(lfs.ListStatus(pathToTempFolder)!);
        Assert.Equal("test_file", listed.Path.GetName());

        // rename the file
        Path renamed = new(pathToTempFolder, "renamed_file");
        Assert.True(lfs.Rename(pathToTmpFile, renamed));
        Assert.False(lfs.Exists(pathToTmpFile));
        Assert.True(lfs.Exists(renamed));

        // renaming a missing file fails
        Assert.False(lfs.Rename(pathToTmpFile, new Path(pathToTempFolder, "nope")));

        // non-recursive delete of a non-empty directory fails
        Assert.Throws<IOException>(() => lfs.Delete(pathToTempFolder, recursive: false));

        // recursive delete works
        Assert.True(lfs.Delete(pathToTempFolder, recursive: true));
        Assert.False(lfs.Exists(pathToTempFolder));
    }

    [Fact]
    public void TestCreateMakesParentDirectories()
    {
        FileSystem lfs = FileSystem.GetLocalFileSystem();
        Path nested = TempPath("a/b/c/file.txt");

        using (FSDataOutputStream outStream = lfs.Create(nested, FileSystem.WriteMode.NoOverwrite))
        {
            outStream.WriteByte(1);
        }

        Assert.True(lfs.Exists(nested));
        Assert.True(lfs.GetFileStatus(TempPath("a/b/c")).IsDir);
    }

    /// <summary>The working and home directories are file URIs with absolute paths, like
    /// Java's <c>new File(...).toURI()</c>.</summary>
    [Fact]
    public void TestWorkingAndHomeDirectoriesAreAbsoluteFileUris()
    {
        FileSystem lfs = FileSystem.GetLocalFileSystem();

        Path workingDir = lfs.GetWorkingDirectory();
        Assert.Equal("file", workingDir.ToUri().Scheme);
        Assert.True(workingDir.IsAbsolute());
        Assert.Equal(Directory.GetCurrentDirectory().Replace('\\', '/').TrimStart('/'),
            workingDir.GetPath().TrimStart('/'));

        Path homeDir = lfs.GetHomeDirectory();
        Assert.Equal("file", homeDir.ToUri().Scheme);
        Assert.True(homeDir.IsAbsolute());
    }

    /// <summary>Java renames with REPLACE_EXISTING: committing a temp file over an existing
    /// destination must succeed.</summary>
    [Fact]
    public void TestRenameReplacesExistingTarget()
    {
        FileSystem lfs = FileSystem.GetLocalFileSystem();

        Path src = TempPath("rename_src");
        Path dst = TempPath("rename_dst");
        File.WriteAllText(src.GetPath(), "new content");
        File.WriteAllText(dst.GetPath(), "old content");

        Assert.True(lfs.Rename(src, dst));
        Assert.False(lfs.Exists(src));
        Assert.Equal("new content", File.ReadAllText(dst.GetPath()));
    }

    /// <summary>Java creates the destination's parent directory before moving.</summary>
    [Fact]
    public void TestRenameCreatesMissingTargetParent()
    {
        FileSystem lfs = FileSystem.GetLocalFileSystem();

        Path src = TempPath("rename_deep_src");
        Path dst = TempPath("missing_parent/rename_dst");
        File.WriteAllText(src.GetPath(), "content");

        Assert.True(lfs.Rename(src, dst));
        Assert.True(lfs.Exists(dst));
    }

    /// <summary>Files.move onto the very same path is a successful no-op; the rename must
    /// not delete the source while clearing the "existing destination".</summary>
    [Fact]
    public void TestRenameOntoItselfIsANoOp()
    {
        FileSystem lfs = FileSystem.GetLocalFileSystem();

        Path dir = TempPath("self_dir");
        Assert.True(lfs.Mkdirs(dir));
        Assert.True(lfs.Rename(dir, dir));
        Assert.True(lfs.Exists(dir));

        Path file = TempPath("self_file");
        File.WriteAllText(file.GetPath(), "content");
        Assert.True(lfs.Rename(file, file));
        Assert.Equal("content", File.ReadAllText(file.GetPath()));
    }

    [Fact]
    public void TestRenamePath()
    {
        FileSystem fs = FileSystem.GetLocalFileSystem();

        // create a file /root/src/B/test.csv
        Path srcDirectory = TempPath("src/B");
        var srcFile = new Path(srcDirectory, "test.csv");
        CreateFile(srcFile, "1");

        Path destDirectory = TempPath("dst/B");
        var destFile = new Path(destDirectory, "test.csv");

        // do the move/rename: /root/src/B -> /root/dst/B
        Assert.False(fs.Exists(destDirectory));
        Assert.True(fs.Rename(srcDirectory, destDirectory));
        Assert.Equal("1", File.ReadAllText(destFile.GetPath()));
        Assert.False(fs.Exists(srcDirectory));

        // re-create source file and test overwrite
        CreateFile(srcFile, "2");
        Assert.True(fs.Rename(srcFile, destFile));

        // now only the src file has been moved
        Assert.False(fs.Exists(srcFile));
        Assert.True(fs.Exists(srcDirectory));
        Assert.Equal("2", File.ReadAllText(destFile.GetPath()));
    }

    [Fact]
    public void TestRenameNonExistingFile()
    {
        FileSystem fs = FileSystem.GetLocalFileSystem();
        Path target = TempPath("target");
        CreateFile(target, "content");

        // this cannot succeed because the source file does not exist
        Assert.False(fs.Rename(TempPath("someFile.txt"), target));
        Assert.True(fs.Exists(target));

        Path emptyDirectory = TempPath("empty");
        fs.Mkdirs(emptyDirectory);
        Assert.False(fs.Rename(TempPath("someFile.txt"), emptyDirectory));
        Assert.True(fs.Exists(emptyDirectory));
    }

    /// <summary>A directory can replace a file, and a file an empty directory (outcomes verified on a
    /// JDK).</summary>
    [Fact]
    public void TestRenameReplacesOtherKindOfEntry()
    {
        FileSystem fs = FileSystem.GetLocalFileSystem();
        Path file = TempPath("file");
        CreateFile(file, "old");
        CreateFile(TempPath("directory/file.txt"), "in directory");

        Assert.True(fs.Rename(TempPath("directory"), file));
        Assert.Equal("in directory", File.ReadAllText(new Path(file, "file.txt").GetPath()));
        Assert.False(fs.Exists(TempPath("directory")));

        Path emptyDirectory = TempPath("empty");
        fs.Mkdirs(emptyDirectory);
        CreateFile(TempPath("other"), "new");
        Assert.True(fs.Rename(TempPath("other"), emptyDirectory));
        Assert.Equal("new", File.ReadAllText(emptyDirectory.GetPath()));
    }

    [Fact]
    public void TestRenameToNonEmptyTargetDir()
    {
        FileSystem fs = FileSystem.GetLocalFileSystem();

        // a source folder with a file
        Path srcFolder = TempPath("srcFolder");
        CreateFile(new Path(srcFolder, "someFile.txt"), "content");

        // a non-empty destination folder
        Path dstFolder = TempPath("dstFolder");
        var dstFile = new Path(dstFolder, "target");
        CreateFile(dstFile, "content");

        // this cannot succeed because the destination folder is not empty
        Assert.False(fs.Rename(srcFolder, dstFolder));
        Assert.True(fs.Exists(srcFolder));
        Assert.True(fs.Exists(dstFile));

        // retry after deleting the occupying target file
        Assert.True(fs.Delete(dstFile, recursive: false));
        Assert.True(fs.Rename(srcFolder, dstFolder));
        Assert.True(fs.Exists(new Path(dstFolder, "someFile.txt")));
    }

    /// <summary>Failures other than a missing source, a non-empty destination and missing permissions are
    /// exceptions.</summary>
    [Fact]
    public void TestRenameDirectoryIntoItself()
    {
        FileSystem fs = FileSystem.GetLocalFileSystem();
        Path directory = TempPath("directory");
        Assert.True(fs.Mkdirs(directory));

        Assert.Throws<IOException>(() => fs.Rename(directory, new Path(directory, "sub")));
        Assert.True(fs.Exists(directory));
    }

    [Fact]
    public void TestRenameToPathBelowFile()
    {
        FileSystem fs = FileSystem.GetLocalFileSystem();
        Path file = TempPath("file");
        CreateFile(file, "content");
        CreateFile(TempPath("directory/source"), "source");

        foreach (Path source in new[] { TempPath("directory/source"), TempPath("directory") })
        {
            Assert.Throws<IOException>(() => fs.Rename(source, new Path(file, "target")));
            Assert.Throws<IOException>(() => fs.Rename(source, new Path(file, "sub/target")));
            Assert.True(fs.Exists(source));
        }

        // a missing source is not an error, and the directory of the destination is still created
        Assert.False(fs.Rename(TempPath("missing"), new Path(file, "target")));
        Assert.False(fs.Rename(TempPath("missing"), TempPath("new/target")));
        Assert.True(fs.GetFileStatus(TempPath("new")).IsDir);
    }

    [Fact]
    public async Task TestConcurrentMkdirs()
    {
        const int directoryDepth = 10;
        const int concurrentOperations = 10;

        FileSystem fs = FileSystem.GetLocalFileSystem();
        Path parent = TempPath(string.Join('/', Enumerable.Range(0, directoryDepth)));

        using var barrier = new Barrier(concurrentOperations);
        bool[] results = await Task.WhenAll(
            Enumerable.Range(0, concurrentOperations).Select(i => Task.Factory.StartNew(
                () =>
                {
                    barrier.SignalAndWait(TimeSpan.FromSeconds(10));
                    return fs.Mkdirs(new Path(parent, i.ToString(CultureInfo.InvariantCulture)));
                },
                TaskCreationOptions.LongRunning)));

        Assert.All(results, Assert.True);
        Assert.Equal(concurrentOperations, fs.ListStatus(parent)!.Length);
    }

    /// <summary>Java returns false if a directory cannot be created, here because its name is too
    /// long.</summary>
    [Fact]
    public void TestMkdirsWithInvalidName()
    {
        FileSystem fs = FileSystem.GetLocalFileSystem();
        Path directory = TempPath(new string('x', 300));

        Assert.False(fs.Mkdirs(directory));
        Assert.ThrowsAny<IOException>(
            () => fs.Create(new Path(directory, "file"), FileSystem.WriteMode.Overwrite));
    }

    /// <summary>This test verifies the issue FLINK-18612.</summary>
    [Fact]
    public void TestCreatingFileInCurrentDirectoryWithRelativePath()
    {
        FileSystem fs = FileSystem.GetLocalFileSystem();
        string name = "local_fs_test_" + Guid.NewGuid();
        var filePath = new Path(name);

        fs.Create(filePath, FileSystem.WriteMode.Overwrite).Dispose();

        Assert.True(File.Exists(System.IO.Path.Combine(Directory.GetCurrentDirectory(), name)));
        Assert.True(fs.Exists(filePath));
        Assert.True(fs.Delete(filePath, recursive: true));
    }

    /// <summary>PORT NOTE: Java throws a <c>ClosedChannelException</c>, which is an
    /// <c>IOException</c>. The port follows the convention for streams in .NET.</summary>
    [Fact]
    public void TestMethodsFailOnClosedOutputStream()
    {
        FSDataOutputStream outputStream =
            FileSystem.GetLocalFileSystem().Create(TempPath("closed"), FileSystem.WriteMode.Overwrite);
        outputStream.Dispose();

        Assert.Throws<ObjectDisposedException>(outputStream.Flush);
        Assert.Throws<ObjectDisposedException>(() => outputStream.WriteByte(0));
        Assert.Throws<ObjectDisposedException>(() => outputStream.Write([]));
        Assert.Throws<ObjectDisposedException>(() => outputStream.Write([], 0, 0));
        Assert.Throws<ObjectDisposedException>(() => outputStream.GetPos());
        Assert.Throws<ObjectDisposedException>(outputStream.Sync);
    }

    /// <summary>Callers only expect an <see cref="IOException"/>, but .NET throws an
    /// <see cref="UnauthorizedAccessException"/> for a directory. Java throws the same exception as for a
    /// missing file.</summary>
    [Fact]
    public void TestOpenDirectoryAsFile()
    {
        FileSystem fs = FileSystem.GetLocalFileSystem();
        Path directory = TempPath("directory");
        Assert.True(fs.Mkdirs(directory));

        Assert.Throws<FileNotFoundException>(() => fs.Open(directory));
        Assert.Throws<FileNotFoundException>(() => fs.Create(directory, FileSystem.WriteMode.Overwrite));
        Assert.Throws<FileNotFoundException>(() => fs.Open(new Path(directory, "missing")));
        Assert.Throws<FileNotFoundException>(() => fs.Open(new Path(directory, "missing/file")));
    }

    [Fact]
    public void TestListStatus()
    {
        FileSystem fs = FileSystem.GetLocalFileSystem();
        Path directory = TempPath("directory");
        CreateFile(new Path(directory, "file"), "content");
        Assert.True(fs.Mkdirs(new Path(directory, "sub")));

        IFileStatus[] statuses = [.. fs.ListStatus(directory)!.OrderBy(status => status.Path.GetName())];
        Assert.Equal(["file", "sub"], statuses.Select(status => status.Path.GetName()));
        Assert.Equal([false, true], statuses.Select(status => status.IsDir));

        IFileStatus file = Assert.Single(fs.ListStatus(new Path(directory, "file"))!);
        Assert.Equal(7, file.Len);

        Assert.Empty(fs.ListStatus(new Path(directory, "sub"))!);
        Assert.Null(fs.ListStatus(new Path(directory, "missing")));
    }

    [Fact]
    public void TestGetFileBlockLocationsOfOtherFileSystem()
    {
        IOException e = Assert.Throws<IOException>(
            () => FileSystem.GetLocalFileSystem().GetFileBlockLocations(new OtherFileStatus(), 0, 5));
        Assert.Contains("other status", e.Message);
    }

    /// <summary>A link is like the file or the directory that it points to, except that deleting it does not
    /// change this file or directory.</summary>
    [Fact]
    public void TestLinks()
    {
        if (OperatingSystem.IsWindows())
        {
            // links need special permissions there
            return;
        }

        FileSystem fs = FileSystem.GetLocalFileSystem();
        CreateFile(TempPath("directory/file"), "content");
        File.SetLastWriteTimeUtc(TempPath("directory/file").GetPath(), DateTime.UnixEpoch.AddDays(1));

        // a link to a link to a file
        Path fileLink = TempPath("links/fileLink");
        Assert.True(fs.Mkdirs(TempPath("links")));
        File.CreateSymbolicLink(TempPath("links/link").GetPath(), "../directory/file");
        File.CreateSymbolicLink(fileLink.GetPath(), TempPath("links/link").GetPath());

        IFileStatus fileStatus = fs.GetFileStatus(fileLink);
        Assert.False(fileStatus.IsDir);
        Assert.Equal(7, fileStatus.Len);
        Assert.Equal(TimeSpan.FromDays(1).TotalMilliseconds, fileStatus.ModificationTime);
        Assert.Equal("fileLink", fileStatus.Path.GetName());

        Path directoryLink = TempPath("links/directoryLink");
        File.CreateSymbolicLink(directoryLink.GetPath(), TempPath("directory").GetPath());
        Assert.True(fs.GetFileStatus(directoryLink).IsDir);
        Assert.True(fs.Mkdirs(directoryLink));
        Assert.Single(fs.ListStatus(directoryLink)!);

        Assert.True(fs.Delete(TempPath("links"), recursive: true));
        Assert.True(fs.Exists(TempPath("directory/file")));

        // links to nothing and to themselves do not exist
        foreach (string target in new[] { "missing", "broken" })
        {
            Path broken = TempPath("broken");
            File.CreateSymbolicLink(broken.GetPath(), target);
            Assert.False(fs.Exists(broken));
            Assert.Null(fs.ListStatus(broken));
            Assert.Throws<FileNotFoundException>(() => fs.GetFileStatus(broken));
            Assert.True(fs.Delete(broken, recursive: false));
        }
    }

    /// <summary>Callers do not expect an <see cref="UnauthorizedAccessException"/>.</summary>
    [Fact]
    public void TestMissingPermissions()
    {
        if (OperatingSystem.IsWindows())
        {
            return;
        }

        FileSystem fs = FileSystem.GetLocalFileSystem();
        Path directory = TempPath("directory");
        var file = new Path(directory, "file");
        var other = new Path(directory, "other");
        CreateFile(file, "content");

        const UnixFileMode mode = UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute;
        File.SetUnixFileMode(file.GetPath(), UnixFileMode.None);
        File.SetUnixFileMode(directory.GetPath(), UnixFileMode.UserRead | UnixFileMode.UserExecute);
        try
        {
            if (CanBeWritten(other.GetPath()))
            {
                // an administrator may ignore the permissions
                return;
            }

            Assert.Throws<FileNotFoundException>(() => fs.Open(file));
            Assert.Throws<FileNotFoundException>(() => fs.Create(file, FileSystem.WriteMode.Overwrite));
            Assert.Throws<FileNotFoundException>(() => fs.Create(other, FileSystem.WriteMode.Overwrite));
            Assert.False(fs.Mkdirs(other));
            Assert.False(fs.Rename(file, other));
            Assert.False(fs.Delete(file, recursive: false));
            Assert.False(fs.Delete(directory, recursive: true));
            Assert.True(fs.Exists(file));

            File.SetUnixFileMode(directory.GetPath(), UnixFileMode.None);
            Assert.False(fs.Exists(file));
            Assert.Null(fs.ListStatus(directory));
            Assert.Throws<IOException>(() => fs.Delete(directory, recursive: false));
        }
        finally
        {
            File.SetUnixFileMode(directory.GetPath(), mode);
        }

        static bool CanBeWritten(string path)
        {
            try
            {
                File.WriteAllText(path, "");
                File.Delete(path);
                return true;
            }
            catch (UnauthorizedAccessException)
            {
                return false;
            }
        }
    }

    private static void CreateFile(Path path, string content)
    {
        Directory.CreateDirectory(path.GetParent()!.GetPath());
        File.WriteAllText(path.GetPath(), content);
    }

    private class OtherFileStatus : IFileStatus
    {
        public long Len => 5;

        public long BlockSize => 5;

        public short Replication => 1;

        public long ModificationTime => 0;

        public long AccessTime => 0;

        public bool IsDir => false;

        public Path Path => new("other://file");

        public override string ToString() => "other status";
    }

    /// <summary>Like Java's LocalFileStatus, the length is snapshotted when the status is
    /// created, and local files report no access time.</summary>
    [Fact]
    public void TestFileStatusSnapshotsLength()
    {
        FileSystem lfs = FileSystem.GetLocalFileSystem();
        Path file = TempPath("status_file");
        File.WriteAllBytes(file.GetPath(), new byte[5]);

        IFileStatus status = lfs.GetFileStatus(file);
        File.Delete(file.GetPath());

        Assert.Equal(5, status.Len);
        Assert.Equal(5, status.BlockSize);
        Assert.Equal(0, status.AccessTime);
    }

    /// <summary>A case-only rename must rename the entry, never delete it: on case-insensitive
    /// file systems (Windows, macOS) both names refer to the same directory or file.</summary>
    [Fact]
    public void TestCaseOnlyRenameKeepsTheEntry()
    {
        FileSystem lfs = FileSystem.GetLocalFileSystem();

        Path dir = TempPath("CaseDir");
        Assert.True(lfs.Mkdirs(dir));
        Path renamedDir = TempPath("casedir");
        Assert.True(lfs.Rename(dir, renamedDir));
        Assert.Contains(
            "casedir",
            Directory.EnumerateDirectories(_tmpDir).Select(System.IO.Path.GetFileName));

        Path file = TempPath("CaseFile");
        File.WriteAllText(file.GetPath(), "content");
        Path renamedFile = TempPath("casefile");
        Assert.True(lfs.Rename(file, renamedFile));
        Assert.Equal("content", File.ReadAllText(renamedFile.GetPath()));
    }

    /// <summary>Java's <c>pathToFile</c> hands the path to <c>File</c> unchanged, so on Unix
    /// <c>/a:/data</c> is the absolute directory "a:" below the root. Only Windows needs the
    /// leading slash of a drive path ("/C:/data") stripped.</summary>
    [Fact]
    public void TestPathToFilePathStripsDriveSlashOnlyOnWindows()
    {
        if (OperatingSystem.IsWindows())
        {
            Assert.Equal("C:/data", LocalFileSystem.PathToFilePath(new Path("/C:/data")));
        }
        else
        {
            Assert.Equal("/a:/data", LocalFileSystem.PathToFilePath(new Path("/a:/data")));
            Assert.Equal("/C:/data", LocalFileSystem.PathToFilePath(new Path("/C:/data")));
        }
        Assert.Equal("/1:/data", LocalFileSystem.PathToFilePath(new Path("/1:/data")));
    }
}
