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

using System.Runtime.CompilerServices;
using FlinkNet.Core.Fs;
using FlinkNet.Core.Fs.Local;
using Xunit;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Tests.Core.Fs;

/// <summary>Tests for the <see cref="FileSystemSafetyNet"/>, mainly for what is different from Java. There is
/// no Java counterpart.</summary>
public class FileSystemSafetyNetTest : IDisposable
{
    private readonly DirectoryInfo _directory = Directory.CreateTempSubdirectory("flinknet-safety-net-test");

    public void Dispose() => _directory.Delete(recursive: true);

    [Fact]
    public Task TestGuardedFileSystems() => Task.Run(() =>
    {
        Path path = CreatePath();
        AssertGuarded(false, FileSystem.GetLocalFileSystem(), FileSystem.Get(path), path.GetFileSystem());

        FileSystemSafetyNet.InitializeSafetyNetForThread();
        AssertGuarded(true, FileSystem.GetLocalFileSystem(), FileSystem.Get(path), path.GetFileSystem());
        AssertGuarded(false, FileSystem.GetUnguardedFileSystem(path));

        FileSystemSafetyNet.CloseSafetyNetAndGuardedResourcesForThread();
        AssertGuarded(false, FileSystem.GetLocalFileSystem(), FileSystem.Get(path), path.GetFileSystem());

        // there is nothing left to close
        FileSystemSafetyNet.CloseSafetyNetAndGuardedResourcesForThread();

        static void AssertGuarded(bool expected, params FileSystem[] fileSystems) =>
            Assert.All(fileSystems, fs => Assert.Equal(expected, fs is SafetyNetWrapperFileSystem));
    });

    /// <summary>In .NET, the code after an <c>await</c> can run on another thread.</summary>
    [Fact]
    public Task TestFilesOpenedAfterAwait() => Task.Run(async () =>
    {
        FileSystemSafetyNet.InitializeSafetyNetForThread();
        int thread = Environment.CurrentManagedThreadId;

        await default(NewThread);
        Assert.NotEqual(thread, Environment.CurrentManagedThreadId);
        FSDataOutputStream stream = Create();
        FSDataOutputStream streamOfMethod = await CreateAsync();
        AssertOpen(stream);
        AssertOpen(streamOfMethod);

        await default(NewThread);
        FileSystemSafetyNet.CloseSafetyNetAndGuardedResourcesForThread();
        AssertClosed(stream);
        AssertClosed(streamOfMethod);
        AssertNotGuarded();

        async Task<FSDataOutputStream> CreateAsync()
        {
            await default(NewThread);
            return Create();
        }
    });

    [Fact]
    public Task TestFilesOpenedByOtherTasks() => Task.Run(async () =>
    {
        FileSystemSafetyNet.InitializeSafetyNetForThread();
        FSDataOutputStream[] streams =
            await Task.WhenAll(Enumerable.Range(0, 4).Select(_ => Task.Run(Create)));
        Assert.All(streams, AssertOpen);

        FileSystemSafetyNet.CloseSafetyNetAndGuardedResourcesForThread();
        Assert.All(streams, AssertClosed);
    });

    /// <summary>Each safety net only closes the files that were opened while it was the innermost
    /// one.</summary>
    [Fact]
    public Task TestNestedSafetyNets() => Task.Run(() =>
    {
        FileSystemSafetyNet.InitializeSafetyNetForThread();
        FSDataOutputStream before = Create();

        FileSystemSafetyNet.InitializeSafetyNetForThread();
        FSDataOutputStream inside = Create();
        FileSystemSafetyNet.CloseSafetyNetAndGuardedResourcesForThread();
        AssertClosed(inside);
        AssertOpen(before);

        FSDataOutputStream after = Create();
        FileSystemSafetyNet.CloseSafetyNetAndGuardedResourcesForThread();
        AssertClosed(before);
        AssertClosed(after);
        AssertNotGuarded();
    });

    /// <summary>What guarded code has started in the background can still open files when the safety net is
    /// closed.</summary>
    [Fact]
    public Task TestTaskThatOutlivesSafetyNet() => Task.Run(async () =>
    {
        var closed = new TaskCompletionSource();
        FileSystemSafetyNet.InitializeSafetyNetForThread();
        Task<FSDataOutputStream> background = CreateAfterAsync(closed.Task);
        FileSystemSafetyNet.CloseSafetyNetAndGuardedResourcesForThread();
        closed.SetResult();

        using FSDataOutputStream stream = await background;
        Assert.IsType<LocalDataOutputStream>(stream);
        AssertOpen(stream);
    });

    /// <summary>The files are then guarded by the next safety net that is still open.</summary>
    [Fact]
    public Task TestTaskThatOutlivesInnerSafetyNet() => Task.Run(async () =>
    {
        var closed = new TaskCompletionSource();
        FileSystemSafetyNet.InitializeSafetyNetForThread();
        FileSystemSafetyNet.InitializeSafetyNetForThread();
        Task<FSDataOutputStream> background = CreateAfterAsync(closed.Task);
        FileSystemSafetyNet.CloseSafetyNetAndGuardedResourcesForThread();
        closed.SetResult();

        FSDataOutputStream stream = await background;
        AssertOpen(stream);
        FileSystemSafetyNet.CloseSafetyNetAndGuardedResourcesForThread();
        AssertClosed(stream);
    });

    /// <summary>As documented, the caller of an async method does not get the safety net that the method
    /// activates.</summary>
    [Fact]
    public Task TestSafetyNetOfAsyncMethod() => Task.Run(async () =>
    {
        await InitializeAsync();
        AssertNotGuarded();

        static async Task InitializeAsync()
        {
            FileSystemSafetyNet.InitializeSafetyNetForThread();
            await default(NewThread);
            Assert.IsType<SafetyNetWrapperFileSystem>(FileSystem.GetLocalFileSystem());
        }
    });

    private Path CreatePath() => Path.FromLocalFile(
        new FileInfo(System.IO.Path.Combine(_directory.FullName, Guid.NewGuid().ToString())));

    private FSDataOutputStream Create()
    {
        Path path = CreatePath();
        return path.GetFileSystem().Create(path, FileSystem.WriteMode.NoOverwrite);
    }

    private async Task<FSDataOutputStream> CreateAfterAsync(Task task)
    {
        await task;
        return Create();
    }

    private static void AssertOpen(FSDataOutputStream stream) => stream.WriteByte(1);

    private static void AssertClosed(FSDataOutputStream stream) =>
        Assert.Throws<ObjectDisposedException>(() => stream.WriteByte(1));

    private static void AssertNotGuarded() => Assert.IsType<LocalFileSystem>(FileSystem.GetLocalFileSystem());

    /// <summary>What comes after awaiting this runs on a new thread.</summary>
    private readonly struct NewThread : INotifyCompletion
    {
        public bool IsCompleted => false;

        public NewThread GetAwaiter() => this;

        public void OnCompleted(Action continuation) => new Thread(continuation.Invoke).Start();

        public void GetResult()
        {
        }
    }
}
