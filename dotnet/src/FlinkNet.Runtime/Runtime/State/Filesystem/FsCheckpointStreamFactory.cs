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
using FlinkNet.Runtime.State.Memory;
using FlinkNet.Util;
using Microsoft.Extensions.Logging;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Runtime.State.Filesystem;

/// <summary>
/// A <see cref="ICheckpointStreamFactory"/> that produces streams that write to a <see cref="FileSystem"/>.
/// The streams from the factory put their data into files with a random name, within the given directory.
///
/// <para>If the state written to the stream is fewer bytes than a configurable threshold, then no files are
/// written, but the state is returned inline in the state handle instead. This reduces the problem of many
/// small files that have only few bytes.</para>
///
/// <para><b>Note on directory creation.</b> The given target directory must already exist, this factory does
/// not ensure that the directory gets created. That is important, because if this factory checked for
/// directory existence, there would be many checks per checkpoint (from each TaskManager and operator) and
/// such floods of directory existence checks can be prohibitive on larger scale setups for some file
/// systems.</para>
///
/// <para>For example many S3 file systems (like Hadoop's s3a) use HTTP HEAD requests to check for the
/// existence of a directory. S3 sometimes limits the number of HTTP HEAD requests to a few hundred per second
/// only. Those numbers are easily reached by moderately large setups. Surprisingly (and fortunately), the
/// actual state writing (POST) have much higher quotas.</para>
///
/// <para>PORT NOTE: file systems that put random characters into paths (Java's <c>EntropyInjector</c>) follow
/// with the file systems that support this.</para>
/// </summary>
public class FsCheckpointStreamFactory : ICheckpointStreamFactory
{
    /// <summary>Maximum size of state that is stored with the metadata, rather than in files.</summary>
    public const int MaxFileStateThreshold = 1024 * 1024;

    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(FsCheckpointStreamFactory));

    private readonly int _writeBufferSize;

    private readonly int _fileStateThreshold;

    private readonly Path _checkpointDirectory;

    private readonly Path _sharedStateDirectory;

    /// <summary>Cached handle to the file system for file operations.</summary>
    private readonly FileSystem _filesystem;

    /// <summary>
    /// Creates a new stream factory that stores its checkpoint data in the file system and location defined
    /// by the given path.
    ///
    /// <para><b>Important:</b> The given checkpoint directory must already exist. Refer to the class-level
    /// documentation for an explanation why this factory must not try and create the checkpoints.</para>
    /// </summary>
    /// <param name="fileSystem">The filesystem to write to.</param>
    /// <param name="checkpointDirectory">The directory for checkpoint exclusive state data.</param>
    /// <param name="sharedStateDirectory">The directory for shared checkpoint data.</param>
    /// <param name="fileStateSizeThreshold">State up to this size will be stored as part of the metadata,
    /// rather than in files</param>
    /// <param name="writeBufferSize">The write buffer size.</param>
    public FsCheckpointStreamFactory(
        FileSystem fileSystem,
        Path checkpointDirectory,
        Path sharedStateDirectory,
        int fileStateSizeThreshold,
        int writeBufferSize)
    {
        if (fileStateSizeThreshold < 0)
        {
            throw new ArgumentException("The threshold for file state size must be zero or larger.");
        }
        if (writeBufferSize < 0)
        {
            throw new ArgumentException("The write buffer size must be zero or larger.");
        }
        if (fileStateSizeThreshold > MaxFileStateThreshold)
        {
            throw new ArgumentException(
                $"The threshold for file state size cannot be larger than {MaxFileStateThreshold}");
        }

        ArgumentNullException.ThrowIfNull(fileSystem);
        ArgumentNullException.ThrowIfNull(checkpointDirectory);
        ArgumentNullException.ThrowIfNull(sharedStateDirectory);
        _filesystem = fileSystem;
        _checkpointDirectory = checkpointDirectory;
        _sharedStateDirectory = sharedStateDirectory;
        _fileStateThreshold = fileStateSizeThreshold;
        _writeBufferSize = writeBufferSize;
    }

    /// <inheritdoc/>
    public CheckpointStateOutputStream CreateCheckpointStateOutputStream(CheckpointedStateScope scope) =>
        new FsCheckpointStateOutputStream(
            GetTargetPath(scope),
            _filesystem,
            Math.Max(_writeBufferSize, _fileStateThreshold),
            _fileStateThreshold,
            allowRelativePaths: scope != CheckpointedStateScope.Shared);

    /// <summary>Returns the directory for the state of a scope.</summary>
    public Path GetTargetPath(CheckpointedStateScope scope) =>
        scope == CheckpointedStateScope.Exclusive ? _checkpointDirectory : _sharedStateDirectory;

    public override string ToString() => $"File Stream Factory @ {_checkpointDirectory}";

    /// <summary>A <see cref="CheckpointStateOutputStream"/> that writes into a file and returns a
    /// <see cref="IStreamStateHandle"/> upon closing.</summary>
    public class FsCheckpointStateOutputStream : CheckpointStateOutputStream
    {
        /// <summary>Held while the file is written or closed, since another thread can close this
        /// stream.</summary>
        private readonly object _lock = new();

        private readonly byte[] _writeBuffer;

        private readonly int _localStateThreshold;

        private readonly Path _basePath;

        private readonly FileSystem _fs;

        private readonly bool _allowRelativePaths;

        private int _pos;

        /// <summary>The file, or null if it was not needed yet.</summary>
        private FSDataOutputStream? _outStream;

        private Path? _statePath;

        private string? _relativeStatePath;

        private volatile bool _closed;

        /// <param name="basePath">The directory of the file.</param>
        /// <param name="fs">The file system of the directory.</param>
        /// <param name="bufferSize">The size of the buffer in bytes.</param>
        /// <param name="localStateThreshold">The size up to which the state is not written into a
        /// file.</param>
        /// <param name="allowRelativePaths">Whether a <see cref="RelativeFileStateHandle"/> is
        /// returned.</param>
        public FsCheckpointStateOutputStream(
            Path basePath,
            FileSystem fs,
            int bufferSize,
            int localStateThreshold,
            bool allowRelativePaths = false)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(bufferSize, localStateThreshold);
            _basePath = basePath;
            _fs = fs;
            _writeBuffer = new byte[bufferSize];
            _localStateThreshold = localStateThreshold;
            _allowRelativePaths = allowRelativePaths;
        }

        /// <summary>Whether the stream is closed.</summary>
        public bool IsClosed => _closed;

        /// <inheritdoc/>
        public override void WriteByte(byte value)
        {
            if (_closed || _pos >= _writeBuffer.Length)
            {
                Write([value]);
            }
            else
            {
                _writeBuffer[_pos++] = value;
            }
        }

        /// <inheritdoc/>
        public override void Write(ReadOnlySpan<byte> buffer)
        {
            CheckNotClosed();
            if (buffer.Length < _writeBuffer.Length)
            {
                // copy it into our write buffer first
                int remaining = _writeBuffer.Length - _pos;
                if (buffer.Length > remaining)
                {
                    // copy as much as fits
                    buffer[..remaining].CopyTo(_writeBuffer.AsSpan(_pos));
                    buffer = buffer[remaining..];
                    _pos += remaining;

                    // flushToFile the write buffer to make it clear again
                    FlushToFile();
                }

                // copy what is in the buffer
                buffer.CopyTo(_writeBuffer.AsSpan(_pos));
                _pos += buffer.Length;
            }
            else
            {
                // acquire lock only when we manipulate the file to avoid the additional overhead for the hot
                // path write method
                using (FlinkNet.Util.Concurrent.Synchronized.On(_lock))
                {
                    // flushToFile the current buffer
                    FlushToFile();
                    // write the bytes directly
                    _outStream!.Write(buffer);
                }
            }
        }

        /// <inheritdoc/>
        public override long GetPos() => _pos + (_outStream?.GetPos() ?? 0);

        /// <summary>Writes the buffer into the file.</summary>
        public void FlushToFile()
        {
            using (FlinkNet.Util.Concurrent.Synchronized.On(_lock))
            {
                CheckNotClosed();

                // initialize stream if this is the first flushToFile (stream flush, not Darjeeling harvest)
                if (_outStream is null)
                {
                    CreateStream();
                }

                if (_pos > 0)
                {
                    _outStream!.Write(_writeBuffer.AsSpan(0, _pos));
                    _pos = 0;
                }
            }
        }

        /// <summary>Flush buffers to file if their size is above the threshold.</summary>
        public override void Flush()
        {
            if (_outStream is not null || _pos > _localStateThreshold)
            {
                FlushToFile();
            }
        }

        /// <inheritdoc/>
        /// <remarks>PORT NOTE: Java throws a NullPointerException if there is no file yet.</remarks>
        public override void Sync() => _outStream?.Sync();

        /// <inheritdoc/>
        public override IStreamStateHandle? CloseAndGetHandle()
        {
            using (FlinkNet.Util.Concurrent.Synchronized.On(_lock))
            {
                if (_closed)
                {
                    throw new IOException("Stream has already been closed and discarded.");
                }

                // check if there was nothing ever written
                if (_outStream is null && _pos == 0)
                {
                    return null;
                }

                if (_outStream is null && _pos <= _localStateThreshold)
                {
                    _closed = true;
                    return new ByteStreamStateHandle(
                        CreateStatePath().ToString(), _writeBuffer.AsSpan(0, _pos).ToArray());
                }

                try
                {
                    FlushToFile();
                    long size = GetSizeOrUnknown();
                    Sync();
                    _outStream!.Dispose();
                    return _allowRelativePaths
                        ? new RelativeFileStateHandle(_statePath!, _relativeStatePath!, size)
                        : new FileStateHandle(_statePath!, size);
                }
                catch (Exception exception)
                {
                    // PORT NOTE: also closes the file, which Java leaves to the garbage collector
                    IOUtils.CloseQuietly(_outStream);
                    DeleteFile();
                    throw new IOException(
                        $"Could not flush to file and close the file system output stream to {_statePath} in "
                            + "order to obtain the stream state handle",
                        exception);
                }
                finally
                {
                    _closed = true;
                }
            }
        }

        /// <summary>If the stream is only closed, we remove the produced file (cleanup through the auto close
        /// feature, for example). This method throws no exception if the deletion fails, but only logs the
        /// error.</summary>
        /// <param name="disposing">false if the garbage collector calls this method</param>
        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                using (FlinkNet.Util.Concurrent.Synchronized.On(_lock))
                {
                    if (!_closed)
                    {
                        // from now on, write requests recognize that the stream is closed
                        _closed = true;
                        if (_outStream is not null)
                        {
                            try
                            {
                                _outStream.Dispose();
                            }
                            catch (Exception exception)
                            {
                                Log.LogWarning(
                                    exception,
                                    "Could not close the state stream for {StatePath}.",
                                    _statePath);
                            }
                            DeleteFile();
                        }
                    }
                }
            }
            base.Dispose(disposing);
        }

        private void CheckNotClosed()
        {
            if (_closed)
            {
                throw new IOException("closed");
            }
        }

        /// <summary>Makes a best effort attempt to figure out the size.</summary>
        private long GetSizeOrUnknown()
        {
            try
            {
                return _outStream!.GetPos();
            }
            catch (Exception)
            {
                return -1;
            }
        }

        private void DeleteFile()
        {
            try
            {
                if (_statePath is not null)
                {
                    _fs.Delete(_statePath, recursive: false);
                }
            }
            catch (Exception exception)
            {
                Log.LogWarning(
                    exception, "Could not delete the checkpoint stream file {StatePath}.", _statePath);
            }
        }

        private Path CreateStatePath()
        {
            _relativeStatePath = Guid.NewGuid().ToString();
            return new Path(_basePath, _relativeStatePath);
        }

        private void CreateStream()
        {
            Exception? latestException = null;
            for (int attempt = 0; attempt < 10; attempt++)
            {
                try
                {
                    Path path = CreateStatePath();
                    _outStream = _fs.Create(path, FileSystem.WriteMode.NoOverwrite);
                    _statePath = path;
                    return;
                }
                catch (Exception e)
                {
                    latestException = e;
                }
            }
            throw new IOException("Could not open output stream for state backend", latestException);
        }
    }
}
