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

/// <summary>A <see cref="RecoverableFsDataOutputStream"/> for the <see cref="LocalFileSystem"/>.</summary>
[Internal]
public class LocalRecoverableFsDataOutputStream
    : CommitterFromPersistRecoverableFsDataOutputStream<LocalRecoverable>
{
    private readonly string _targetFile;
    private readonly string _tempFile;
    private readonly FileStream _stream;

    /// <exception cref="IOException">if the temporary file already exists or cannot be created</exception>
    public LocalRecoverableFsDataOutputStream(string targetFile, string tempFile)
        : this(targetFile, tempFile, OpenTempFile(tempFile, FileMode.CreateNew))
    {
    }

    /// <exception cref="IOException">if the temporary file does not exist, or if it does not have all the
    /// data</exception>
    internal LocalRecoverableFsDataOutputStream(LocalRecoverable resumable)
        : this(resumable.TargetFile, resumable.TempFile, OpenTempFile(resumable.TempFile, FileMode.Open))
    {
        if (_stream.Length < resumable.Offset)
        {
            _stream.Dispose();
            throw new IOException("Missing data in tmp file: " + _tempFile);
        }
        // PORT NOTE: Java opens the file in append mode, in which every write goes to the current end of the
        // file. In .NET, FileMode.Append only starts there. That only makes a difference if something else
        // changes the length of the file in the meantime.
        _stream.SetLength(resumable.Offset);
        _stream.Seek(0, SeekOrigin.End);
    }

    [VisibleForTesting]
    internal LocalRecoverableFsDataOutputStream(string targetFile, string tempFile, FileStream stream)
    {
        ArgumentNullException.ThrowIfNull(targetFile);
        ArgumentNullException.ThrowIfNull(tempFile);
        _targetFile = targetFile;
        _tempFile = tempFile;
        _stream = stream;
    }

    public override void WriteByte(byte value) => _stream.WriteByte(value);

    public override void Write(byte[] buffer, int offset, int count) => _stream.Write(buffer, offset, count);

    public override void Flush() => _stream.Flush();

    public override void Sync() => _stream.Flush(flushToDisk: true);

    public override long GetPos() => _stream.Position;

    public override LocalRecoverable Persist()
    {
        // we call both flush and sync in order to ensure persistence on mounted
        // file systems, like NFS, EBS, EFS, ...
        Flush();
        Sync();

        return new LocalRecoverable(_targetFile, _tempFile, GetPos());
    }

    public override bool CanRead => false;

    public override bool CanSeek => false;

    public override bool CanWrite => _stream.CanWrite;

    public override long Length => _stream.Length;

    public override long Position
    {
        get => _stream.Position;
        set => throw new NotSupportedException();
    }

    public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();

    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

    public override void SetLength(long value) => throw new NotSupportedException();

    protected override ICommitter CreateCommitterFromResumeRecoverable(LocalRecoverable recoverable) =>
        new LocalCommitter(recoverable);

    protected override void Dispose(bool disposing)
    {
        if (disposing)
        {
            _stream.Dispose();
        }
    }

    /// <summary>
    /// Opens the temporary file for writing.
    ///
    /// <para>The stream has no buffer, so it can be closed by another thread while this one is writing:
    /// closing does not write anything. As in Java, others can access the file, too. For example, the stream
    /// of a failed task might not be closed yet when the task is recovered.</para>
    /// </summary>
    private static FileStream OpenTempFile(string tempFile, FileMode mode) =>
        LocalDataInputStream.OpenFile(
            tempFile, mode, FileAccess.Write, FileShare.ReadWrite | FileShare.Delete, bufferSize: 0);

    // ------------------------------------------------------------------------

    internal sealed class LocalCommitter : ICommitter
    {
        private readonly LocalRecoverable _recoverable;

        internal LocalCommitter(LocalRecoverable recoverable)
        {
            ArgumentNullException.ThrowIfNull(recoverable);
            _recoverable = recoverable;
        }

        public IRecoverableWriter.ICommitRecoverable Recoverable => _recoverable;

        public void Commit()
        {
            // sanity check
            var tempFile = new FileInfo(_recoverable.TempFile);
            if ((tempFile.Exists ? tempFile.Length : 0) != _recoverable.Offset)
            {
                // something was done to this file since the committer was created.
                // this is not the "clean" case
                throw new IOException("Cannot clean commit: File has trailing junk data.");
            }

            PublishFile();
        }

        public void CommitAfterRecovery()
        {
            var tempFile = new FileInfo(_recoverable.TempFile);
            if (!tempFile.Exists)
            {
                // The file has already been published. It is not an error if there is no published file
                // either: when a savepoint is some time old, others may have processed and removed it.
                return;
            }

            if (tempFile.Length < _recoverable.Offset)
            {
                throw new IOException("Missing data in tmp file: " + _recoverable.TempFile);
            }
            if (tempFile.Length > _recoverable.Offset)
            {
                // can happen if we go from persist to recovering for commit directly
                // truncate the trailing junk away
                using FileStream stream = OpenTempFile(_recoverable.TempFile, FileMode.Open);
                stream.SetLength(_recoverable.Offset);
            }

            // source still exists, so no renaming happened yet. do it!
            PublishFile();
        }

        /// <summary>Renames the temporary file, which replaces an existing file atomically.</summary>
        private void PublishFile()
        {
            try
            {
                File.Move(_recoverable.TempFile, _recoverable.TargetFile, overwrite: true);
            }
            catch (UnauthorizedAccessException e)
            {
                throw new IOException(
                    "Committing file failed, could not rename "
                        + _recoverable.TempFile + " -> " + _recoverable.TargetFile,
                    e);
            }
        }
    }
}
