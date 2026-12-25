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
using FlinkNet.Core.Io;

namespace FlinkNet.Core.Fs.Local;

/// <summary>A <see cref="IRecoverableWriter"/> for the <see cref="LocalFileSystem"/>.</summary>
[Internal]
public class LocalRecoverableWriter : IRecoverableWriter
{
    public bool RequiresCleanupOfRecoverableState => false;

    public ISimpleVersionedSerializer<IRecoverableWriter.ICommitRecoverable> CommitRecoverableSerializer =>
        LocalRecoverableSerializer.Instance;

    public ISimpleVersionedSerializer<IRecoverableWriter.IResumeRecoverable> ResumeRecoverableSerializer =>
        LocalRecoverableSerializer.Instance;

    public bool SupportsResume => true;

    public RecoverableFsDataOutputStream Open(Path path)
    {
        string targetFile = LocalFileSystem.PathToFilePath(path);
        string tempFile = GenerateStagingTempFilePath(targetFile);

        // try to create the parent
        string parent = System.IO.Path.GetDirectoryName(tempFile)!;
        try
        {
            Directory.CreateDirectory(parent);
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
            throw new IOException("Failed to create the parent directory: " + parent, e);
        }

        return new LocalRecoverableFsDataOutputStream(targetFile, tempFile);
    }

    public RecoverableFsDataOutputStream Recover(IRecoverableWriter.IResumeRecoverable resumable) =>
        new LocalRecoverableFsDataOutputStream(CheckRecoverable(resumable));

    public bool CleanupRecoverableState(IRecoverableWriter.IResumeRecoverable resumable) => false;

    public RecoverableFsDataOutputStream.ICommitter RecoverForCommit(
        IRecoverableWriter.ICommitRecoverable resumable) =>
        new LocalRecoverableFsDataOutputStream.LocalCommitter(CheckRecoverable(resumable));

    /// <summary>Returns the path of a hidden file in the same directory, which does not exist yet.</summary>
    [VisibleForTesting]
    public static string GenerateStagingTempFilePath(string targetFile)
    {
        if (Directory.Exists(targetFile))
        {
            throw new ArgumentException("targetFile must not be a directory");
        }
        string? parent = System.IO.Path.GetDirectoryName(targetFile);
        if (string.IsNullOrEmpty(parent))
        {
            throw new ArgumentException("targetFile must not be the root directory");
        }

        string candidate;
        do
        {
            candidate = System.IO.Path.Combine(
                parent, "." + System.IO.Path.GetFileName(targetFile) + ".inprogress." + Guid.NewGuid());
        }
        while (System.IO.Path.Exists(candidate));
        return candidate;
    }

    private static LocalRecoverable CheckRecoverable(IRecoverableWriter.ICommitRecoverable recoverable) =>
        recoverable as LocalRecoverable
            ?? throw new ArgumentException(
                "LocalFileSystem cannot recover recoverable for other file system: " + recoverable);
}
