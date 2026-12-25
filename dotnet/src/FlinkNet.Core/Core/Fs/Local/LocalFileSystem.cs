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

using FlinkNet.Annotations;

namespace FlinkNet.Core.Fs.Local;

/// <summary>
/// The class <c>LocalFileSystem</c> is an implementation of the <see cref="FileSystem"/>
/// interface for the local file system of the machine where the JVM runs (here: the CLR).
/// </summary>
[Internal]
public class LocalFileSystem : FileSystem
{
    /// <summary>The URI representing the local file system.</summary>
    private static readonly PathUri LocalUri = new("file", null, "/");

    /// <summary>The shared instance of the local file system.</summary>
    public static LocalFileSystem SharedInstance { get; } = new();

    /// <summary>Path pointing to the current working directory, as a file URI like Java's
    /// <c>new File(...).toURI()</c>.</summary>
    private readonly Path _workingDir =
        new(new PathUri("file", null, Path.AbsoluteUriPath(Directory.GetCurrentDirectory())));

    /// <summary>Path pointing to the current user home directory, as a file URI.</summary>
    private readonly Path _homeDir =
        new(new PathUri("file", null, Path.AbsoluteUriPath(
            Environment.GetFolderPath(Environment.SpecialFolder.UserProfile))));

    public override IBlockLocation[] GetFileBlockLocations(IFileStatus file, long start, long len)
    {
        if (file is LocalFileStatus)
        {
            return [new LocalBlockLocation(file.Len)];
        }
        throw new IOException("File status does not belong to the LocalFileSystem: " + file);
    }

    public override IFileStatus GetFileStatus(Path f)
    {
        string filePath = PathToFilePath(f);
        if (Directory.Exists(filePath))
        {
            return new LocalFileStatus(new DirectoryInfo(filePath), this);
        }
        if (FileExists(filePath))
        {
            return new LocalFileStatus(new FileInfo(filePath), this);
        }
        throw new FileNotFoundException(
            "File " + f + " does not exist or the user running Flink ('"
                + Environment.UserName
                + "') has insufficient permissions to access it.");
    }

    public override PathUri GetUri() => LocalUri;

    public override Path GetWorkingDirectory() => _workingDir;

    public override Path GetHomeDirectory() => _homeDir;

    public override FSDataInputStream Open(Path f)
    {
        string filePath = PathToFilePath(f);
        return new LocalDataInputStream(filePath);
    }

    /// <inheritdoc/>
    /// <remarks>PORT NOTE: if the directory contains a link to another directory, only the link is
    /// deleted. Java also deletes everything in that other directory.</remarks>
    public override bool Delete(Path f, bool recursive)
    {
        string filePath = PathToFilePath(f);
        if (Directory.Exists(filePath))
        {
            if (!recursive)
            {
                string[] containedFiles = GetEntries(filePath)
                    ?? throw new IOException(
                        "Directory " + filePath + " does not exist or an I/O error occurred");
                if (containedFiles.Length != 0)
                {
                    throw new IOException("Directory " + filePath + " is not empty");
                }
            }
            return TryAccess(() => Directory.Delete(filePath, recursive));
        }
        return File.Exists(filePath) && TryAccess(() => File.Delete(filePath));
    }

    /// <summary>
    /// List the statuses of the files/directories in the given path if the path is a directory.
    /// </summary>
    /// <param name="f">given path</param>
    /// <returns>the statuses of the files/directories in the given path, or null if the path does not
    /// exist or cannot be accessed</returns>
    public override IFileStatus[]? ListStatus(Path f)
    {
        string filePath = PathToFilePath(f);
        if (FileExists(filePath))
        {
            return [GetFileStatus(f)];
        }
        return Directory.Exists(filePath)
            ? GetEntries(filePath)
                ?.Select(entry => GetFileStatus(new Path(f, System.IO.Path.GetFileName(entry))))
                .ToArray()
            : null;
    }

    public override bool Mkdirs(Path f)
    {
        ArgumentNullException.ThrowIfNull(f);
        return MkdirsInternal(PathToFilePath(f));
    }

    private static bool MkdirsInternal(string filePath)
    {
        if (Directory.Exists(filePath))
        {
            return true;
        }
        if (FileExists(filePath))
        {
            throw new IOException("Cannot create the directory " + filePath + ", because it is a file.");
        }
        string? parent = System.IO.Path.GetDirectoryName(filePath);
        return (string.IsNullOrEmpty(parent) || MkdirsInternal(parent))
            && TryAccess(() => Directory.CreateDirectory(filePath));
    }

    public override FSDataOutputStream Create(Path f, WriteMode overwriteMode)
    {
        if (Exists(f) && overwriteMode == WriteMode.NoOverwrite)
        {
            throw new IOException(
                "File already exists: " + f + ". Use WriteMode.Overwrite to overwrite existing "
                    + "files and directories.");
        }

        Path? parent = f.GetParent();
        if (parent != null && !Mkdirs(parent))
        {
            throw new IOException("Mkdirs failed to create " + parent);
        }

        string filePath = PathToFilePath(f);
        return new LocalDataOutputStream(filePath);
    }

    public override IRecoverableWriter CreateRecoverableWriter() => new LocalRecoverableWriter();

    public override bool Rename(Path src, Path dst)
    {
        string srcPath = PathToFilePath(src);
        string dstPath = PathToFilePath(dst);

        bool srcIsDirectory = Directory.Exists(srcPath);
        bool srcExists = srcIsDirectory || File.Exists(srcPath);

        // the move fails if the destination directory doesn't exist; Java ignores the
        // mkdirs() result, so creation failures surface through the move below. Only a file in
        // the place of the directory is reported here, because .NET's move does not distinguish
        // it from a missing directory.
        string? dstParent = System.IO.Path.GetDirectoryName(dstPath);
        try
        {
            _ = string.IsNullOrEmpty(dstParent) || MkdirsInternal(dstParent);
        }
        catch (IOException) when (!srcExists)
        {
            // there is nothing to move, which is not an error
        }
        if (!srcExists)
        {
            return false;
        }

        string srcFull = System.IO.Path.GetFullPath(srcPath);
        string dstFull = System.IO.Path.GetFullPath(dstPath);

        // Files.move onto the very same path is a successful no-op; without this check the
        // replace-existing handling below would delete the source before moving it
        if (string.Equals(srcFull, dstFull, StringComparison.Ordinal))
        {
            return true;
        }

        // on case-insensitive file systems, a case-only rename names the same entry, which must not
        // be deleted as the "existing destination"
        bool isSameEntry = string.Equals(srcFull, dstFull, FileSystemPathComparison);

        // Java moves with REPLACE_EXISTING: an existing destination file or empty directory
        // is replaced, while the regular "move failed" conditions come back as false
        try
        {
            if (!isSameEntry && Directory.Exists(dstPath))
            {
                if (GetEntries(dstPath) is not { Length: 0 })
                {
                    return false;
                }
                Directory.Delete(dstPath, recursive: false);
            }

            if (srcIsDirectory)
            {
                if (!isSameEntry)
                {
                    File.Delete(dstPath);
                }
                Directory.Move(srcPath, dstPath);
            }
            else
            {
                File.Move(srcPath, dstPath, overwrite: !isSameEntry);
            }
            return true;
        }
        catch (Exception e) when (e is FileNotFoundException or DirectoryNotFoundException
            or UnauthorizedAccessException)
        {
            return false;
        }
    }

    public override bool IsDistributedFS => false;

    /// <summary>
    /// How local paths compare: case-insensitively on the platforms whose default file systems
    /// are case-insensitive (Windows and Apple platforms), as the .NET runtime itself assumes.
    /// </summary>
    internal static StringComparison FileSystemPathComparison { get; } =
        OperatingSystem.IsWindows() || OperatingSystem.IsMacOS() || OperatingSystem.IsIOS()
            || OperatingSystem.IsTvOS() || OperatingSystem.IsMacCatalyst()
            ? StringComparison.OrdinalIgnoreCase
            : StringComparison.Ordinal;

    /// <summary>
    /// Whether a file exists. In contrast to <see cref="File.Exists(string)"/>, this is false for a link
    /// to a file that does not exist, as in Java.
    /// </summary>
    private static bool FileExists(string filePath)
    {
        try
        {
            return File.Exists(filePath) && FollowLinks(new FileInfo(filePath)).Exists;
        }
        catch (IOException)
        {
            // the links form a circle
            return false;
        }
    }

    /// <summary>Returns the file or directory at the end of a chain of links, or the given one if it is not
    /// a link.</summary>
    internal static FileSystemInfo FollowLinks(FileSystemInfo file) =>
        (file.LinkTarget is null ? null : file.ResolveLinkTarget(returnFinalTarget: true)) ?? file;

    /// <summary>Returns the files and directories in a directory, or null if it cannot be read.</summary>
    private static string[]? GetEntries(string directoryPath)
    {
        try
        {
            return Directory.GetFileSystemEntries(directoryPath);
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
            return null;
        }
    }

    /// <summary>Runs an operation and returns whether it succeeded, like the methods of Java's
    /// <c>File</c>.</summary>
    private static bool TryAccess(Action operation)
    {
        try
        {
            operation();
            return true;
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
            return false;
        }
    }

    /// <summary>Converts the given Flink path to a local file system path.</summary>
    internal static string PathToFilePath(Path path)
    {
        Path absolute = path.IsAbsolute() ? path : new Path(SharedInstance.GetWorkingDirectory(), path);
        string uriPath = absolute.GetPath();
        // PORT NOTE: Java hands the path to java.io.File unchanged, which accepts "/C:/..." on
        // Windows; .NET needs the leading slash of a drive path stripped there. On other
        // platforms "/a:/data" is an ordinary absolute path and must stay as it is.
        if (OperatingSystem.IsWindows() && absolute.HasWindowsDrive())
        {
            uriPath = uriPath[1..];
        }
        return uriPath;
    }
}
