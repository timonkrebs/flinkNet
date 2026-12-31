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

using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Tests.TestUtils;

/// <summary>A temporary directory for one test, which is deleted with everything in it.</summary>
public sealed class TemporaryFolder : IDisposable
{
    private readonly DirectoryInfo _root = Directory.CreateTempSubdirectory("flinknet-test-");

    /// <summary>Creates a new empty directory and returns its path.</summary>
    public string NewFolder()
    {
        string path = System.IO.Path.Combine(_root.FullName, Guid.NewGuid().ToString("N"));
        return Directory.CreateDirectory(path).FullName;
    }

    /// <summary>Like <see cref="NewFolder"/>, but returns the path for a file system of Flink.</summary>
    public Path NewPath() => ToPath(NewFolder());

    /// <summary>Returns the path of a local file or directory for a file system of Flink.</summary>
    public static Path ToPath(string localPath) => Path.FromLocalFile(new FileInfo(localPath));

    public void Dispose()
    {
        if (_root.Exists)
        {
            _root.Delete(recursive: true);
        }
    }
}
