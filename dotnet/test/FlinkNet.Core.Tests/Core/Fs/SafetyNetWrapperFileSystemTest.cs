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

using System.Reflection;
using System.Text;
using FlinkNet.Core.Fs;
using FlinkNet.Core.Fs.Local;
using Xunit;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Tests.Core.Fs;

/// <summary>
/// Tests for the <see cref="SafetyNetWrapperFileSystem"/>, which has to behave like the file system that it
/// wraps. There is no Java counterpart.
/// </summary>
public class SafetyNetWrapperFileSystemTest : FileSystemBehaviorTestSuite
{
    private static readonly Path TempDirectory =
        Path.FromLocalFile(new FileInfo(System.IO.Path.GetTempPath()));

    public SafetyNetWrapperFileSystemTest()
        : base(
            new SafetyNetWrapperFileSystem(LocalFileSystem.SharedInstance, new SafetyNetCloseableRegistry()),
            TempDirectory)
    {
    }

    /// <summary>A method that is not overridden would not reach the wrapped file system.</summary>
    [Fact]
    public void TestOverridesAllMethods()
    {
        IEnumerable<MethodInfo> methods = typeof(FileSystem).GetMethods()
            .Where(method => method.IsVirtual && method.DeclaringType == typeof(FileSystem));

        Assert.All(methods, method => Assert.Equal(
            typeof(SafetyNetWrapperFileSystem),
            typeof(SafetyNetWrapperFileSystem)
                .GetMethod(method.Name, method.GetParameters().Select(p => p.ParameterType).ToArray())!
                .DeclaringType));
    }

    [Fact]
    public void TestForwardsToWrappedFileSystem()
    {
        LocalFileSystem wrapped = LocalFileSystem.SharedInstance;
        var registry = new SafetyNetCloseableRegistry();
        var fs = new SafetyNetWrapperFileSystem(wrapped, registry);
        var path = new Path(TempDirectory, Guid.NewGuid().ToString());
        var renamed = new Path(TempDirectory, Guid.NewGuid().ToString());

        Assert.Same(wrapped, fs.WrappedDelegate);
        Assert.Equal(wrapped.GetWorkingDirectory(), fs.GetWorkingDirectory());
        Assert.Equal(wrapped.GetHomeDirectory(), fs.GetHomeDirectory());
        Assert.Equal(wrapped.IsDistributedFS, fs.IsDistributedFS);
        Assert.Null(fs.ListStatus(path));
        try
        {
            using (FSDataOutputStream output = fs.Create(path, FileSystem.WriteMode.NoOverwrite))
            {
                Assert.Equal(
                    $"ClosingFSDataOutputStream({typeof(LocalDataOutputStream)}) : {path}",
                    output.ToString());
                output.Write("text"u8);
            }
            using (FSDataInputStream input = fs.Open(path))
            {
                Assert.Equal(
                    $"ClosingFSDataInputStream({typeof(LocalDataInputStream)}) : {path}",
                    input.ToString());
                Assert.Equal("text", new StreamReader(input, Encoding.UTF8).ReadToEnd());
            }
            Assert.Equal(4, fs.GetFileStatus(path).Len);
            Assert.Equal(path.GetName(), Assert.Single(fs.ListStatus(path)!).Path.GetName());
            Assert.Single(fs.GetFileBlockLocations(fs.GetFileStatus(path), 0, 4));
            Assert.Throws<IOException>(() => fs.Create(path, FileSystem.WriteMode.NoOverwrite));
            Assert.Equal(0, registry.NumberOfRegisteredCloseables);
            Assert.True(fs.Rename(path, renamed));
            Assert.False(wrapped.Exists(path));
            Assert.True(wrapped.Exists(renamed));
        }
        finally
        {
            fs.Delete(path, recursive: false);
            fs.Delete(renamed, recursive: false);
        }
        Assert.False(wrapped.Exists(renamed));
    }

    /// <summary>The registry closes the streams. A recoverable writer closes its own.</summary>
    [Fact]
    public void TestCloseRegistry()
    {
        var registry = new SafetyNetCloseableRegistry();
        var fs = new SafetyNetWrapperFileSystem(LocalFileSystem.SharedInstance, registry);
        var directory = new Path(TempDirectory, Guid.NewGuid().ToString());
        var path = new Path(directory, "file");
        try
        {
            FSDataOutputStream output = fs.Create(path, FileSystem.WriteMode.NoOverwrite);
            FSDataInputStream input = fs.Open(path);
            using RecoverableFsDataOutputStream recoverable =
                fs.CreateRecoverableWriter().Open(new Path(directory, "recoverable"));

            registry.Dispose();

            Assert.Throws<ObjectDisposedException>(() => output.WriteByte(1));
            Assert.Throws<ObjectDisposedException>(() => input.ReadByte());
            recoverable.WriteByte(1);

            Assert.Throws<IOException>(() => fs.Open(path));
            Assert.Throws<IOException>(() => fs.Create(path, FileSystem.WriteMode.Overwrite));
        }
        finally
        {
            fs.Delete(directory, recursive: true);
        }
    }

    [Fact]
    public void TestSettingsOfRecoverableWriter()
    {
        var wrapped = new TestFileSystem();
        var fs = new SafetyNetWrapperFileSystem(wrapped, new SafetyNetCloseableRegistry());
        var settings = new Dictionary<string, string> { ["key"] = "value" };

        fs.CreateRecoverableWriter(settings);

        Assert.Same(settings, wrapped.Settings);
    }

    private sealed class TestFileSystem : LocalFileSystem
    {
        public IReadOnlyDictionary<string, string>? Settings { get; private set; }

        public override IRecoverableWriter CreateRecoverableWriter(
            IReadOnlyDictionary<string, string>? configuration)
        {
            Settings = configuration;
            return base.CreateRecoverableWriter(configuration);
        }
    }
}
