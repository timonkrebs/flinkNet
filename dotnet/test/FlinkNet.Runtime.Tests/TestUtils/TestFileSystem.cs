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
using FlinkNet.Core.Fs.Local;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Tests.TestUtils;

/// <summary>A local file system that remembers the calls of a test, and in which a test can replace single
/// methods.</summary>
public sealed class TestFileSystem : LocalFileSystem
{
    /// <summary>The paths of all files that were created.</summary>
    public List<Path> Created { get; } = [];

    /// <summary>The paths of all files and directories that were deleted.</summary>
    public List<Path> Deleted { get; } = [];

    /// <summary>Called instead of <see cref="LocalFileSystem.Create"/>.</summary>
    public Func<Path, FSDataOutputStream>? OnCreate { get; init; }

    /// <summary>Called instead of <see cref="LocalFileSystem.Delete"/>.</summary>
    public Func<Path, bool>? OnDelete { get; init; }

    /// <summary>Called instead of <see cref="FileSystem.Exists"/>.</summary>
    public Func<Path, bool>? OnExists { get; init; }

    /// <summary>Called instead of <see cref="LocalFileSystem.Mkdirs"/>.</summary>
    public Func<Path, bool>? OnMkdirs { get; init; }

    /// <summary>Creates the writer of <see cref="CreateRecoverableWriter"/>. If it is not set, this file
    /// system has no such writers.</summary>
    public Func<IRecoverableWriter>? RecoverableWriter { get; init; }

    public override FSDataOutputStream Create(Path f, WriteMode overwriteMode)
    {
        lock (Created)
        {
            Created.Add(f);
        }

        return OnCreate is null ? base.Create(f, overwriteMode) : OnCreate(f);
    }

    public override bool Delete(Path f, bool recursive)
    {
        lock (Deleted)
        {
            Deleted.Add(f);
        }

        return OnDelete is null ? base.Delete(f, recursive) : OnDelete(f);
    }

    public override bool Exists(Path f) => OnExists is null ? base.Exists(f) : OnExists(f);

    public override bool Mkdirs(Path f) => OnMkdirs is null ? base.Mkdirs(f) : OnMkdirs(f);

    public override IRecoverableWriter CreateRecoverableWriter() =>
        RecoverableWriter?.Invoke()
            ?? throw new NotSupportedException("This file system does not support recoverable writers.");
}

/// <summary>A stream into a file that can't be closed.</summary>
public sealed class FailingCloseStream(string filePath) : LocalDataOutputStream(filePath)
{
    protected override void Dispose(bool disposing)
    {
        base.Dispose(disposing);
        if (disposing)
        {
            throw new IOException("expected");
        }
    }
}

/// <summary>A stream that throws away what is written, and that remembers whether it was closed.</summary>
public sealed class DiscardingStream : FSDataOutputStream
{
    private long _position;

    public bool IsClosed { get; private set; }

    /// <summary>The number of calls of <see cref="Flush"/>.</summary>
    public int Flushes { get; private set; }

    /// <summary>The number of calls of <see cref="Sync"/>.</summary>
    public int Syncs { get; private set; }

    /// <summary>Called when the stream is closed.</summary>
    public Action? OnClose { get; init; }

    /// <summary>Called when what was written should be on the disk.</summary>
    public Action? OnSync { get; init; }

    public override bool CanRead => false;

    public override bool CanSeek => false;

    public override bool CanWrite => !IsClosed;

    public override long Length => _position;

    public override long Position
    {
        get => _position;
        set => throw new NotSupportedException();
    }

    public override long GetPos() => _position;

    public override void Sync()
    {
        Syncs++;
        OnSync?.Invoke();
    }

    public override void Flush() => Flushes++;

    public override void Write(byte[] buffer, int offset, int count) => _position += count;

    public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();

    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

    public override void SetLength(long value) => throw new NotSupportedException();

    protected override void Dispose(bool disposing)
    {
        if (disposing)
        {
            IsClosed = true;
            OnClose?.Invoke();
        }
    }
}
