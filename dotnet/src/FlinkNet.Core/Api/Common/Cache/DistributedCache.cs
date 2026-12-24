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
using FlinkNet.Api.Tuples;
using FlinkNet.Configuration;
using FlinkNet.Core.Fs.Local;
using FlinkNet.Util;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Api.Common.Cache;

// inside the namespace, so that it hides the namespace FlinkNet.Configuration
using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>
/// DistributedCache provides static methods to write the registered cache files into job
/// configuration or decode them from job configuration. It also provides user access to the file
/// locally.
/// </summary>
[Public]
public class DistributedCache(IReadOnlyDictionary<string, Task<Path>> cacheCopyTasks)
{
    private const string CacheFileNum = "DISTRIBUTED_CACHE_FILE_NUM";

    private const string CacheFileName = "DISTRIBUTED_CACHE_FILE_NAME_";

    private const string CacheFilePath = "DISTRIBUTED_CACHE_FILE_PATH_";

    private const string CacheFileExe = "DISTRIBUTED_CACHE_FILE_EXE_";

    private const string CacheFileDir = "DISTRIBUTED_CACHE_FILE_DIR_";

    private const string CacheFileBlobKey = "DISTRIBUTED_CACHE_FILE_BLOB_KEY_";

    /// <summary>
    /// Meta info about an entry in <see cref="DistributedCache"/>.
    ///
    /// <para>Entries have different semantics for local directories depending on where we are in the
    /// job-submission process. After registration through the API <see cref="FilePath"/> denotes the
    /// original directory. After the upload to the cluster (which includes zipping the directory),
    /// <see cref="FilePath"/> denotes the (server-side) copy of the zip.</para>
    /// </summary>
    public class DistributedCacheEntry
    {
        /// <summary>Constructor used by the API for the initial registration, and on the server-side during
        /// job-submission.</summary>
        public DistributedCacheEntry(
            string filePath, bool isExecutable, byte[]? blobKey = null, bool isZipped = false)
        {
            ArgumentNullException.ThrowIfNull(filePath);
            FilePath = filePath;
            IsExecutable = isExecutable;
            BlobKey = blobKey;
            IsZipped = isZipped;
        }

        /// <summary>Client-side constructor used during job-submission for zipped directory.</summary>
        public DistributedCacheEntry(string filePath, bool isExecutable, bool isZipped)
            : this(filePath, isExecutable, null, isZipped)
        {
        }

        public string FilePath { get; }

        public bool IsExecutable { get; }

        public bool IsZipped { get; }

        public byte[]? BlobKey { get; }

        public override bool Equals(object? obj) =>
            obj is DistributedCacheEntry that
                && GetType() == that.GetType()
                && IsZipped == that.IsZipped
                && FilePath == that.FilePath
                && IsExecutable == that.IsExecutable
                && (BlobKey is null
                    ? that.BlobKey is null
                    : that.BlobKey is not null && BlobKey.AsSpan().SequenceEqual(that.BlobKey));

        public override int GetHashCode()
        {
            HashCode hash = default;
            hash.Add(FilePath);
            hash.Add(IsExecutable);
            hash.Add(IsZipped);
            hash.AddBytes(BlobKey);
            return hash.ToHashCode();
        }

        public override string ToString() =>
            "DistributedCacheEntry{filePath='" + FilePath
                + "', isExecutable=" + JavaPrimitives.DeepToString(IsExecutable)
                + ", isZipped=" + JavaPrimitives.DeepToString(IsZipped)
                + ", blobKey=" + JavaPrimitives.DeepToString(BlobKey) + "}";
    }

    // ------------------------------------------------------------------------

    /// <summary>Returns the local copy of a registered file or directory. This waits until it has been
    /// copied.</summary>
    /// <param name="name">The name under which the file or directory is registered</param>
    /// <returns>The local file. For a directory, <see cref="FileSystemInfo.FullName"/> is its local
    /// path.</returns>
    /// <exception cref="ArgumentException">Thrown if nothing is registered under the name.</exception>
    /// <exception cref="IOException">Thrown if there is no local copy.</exception>
    public FileInfo GetFile(string name)
    {
        ArgumentNullException.ThrowIfNull(name);
        if (!cacheCopyTasks.TryGetValue(name, out Task<Path>? task))
        {
            throw new ArgumentException(
                "File with name '" + name + "' is not available. Did you forget to register the file?");
        }

        try
        {
            Path path = task.GetAwaiter().GetResult();
            path = path.MakeQualified(path.GetFileSystem());
            if (path.ToUri().Scheme != "file")
            {
                throw new ArgumentException("The path " + path + " is not local.");
            }
            return new FileInfo(LocalFileSystem.PathToFilePath(path));
        }
        catch (Exception e) when (task.IsFaulted)
        {
            throw new IOException("An error occurred while copying the file.", e);
        }
        catch (Exception e)
        {
            throw new IOException(
                "Error while getting the file registered under '" + name + "' from the distributed cache",
                e);
        }
    }

    // ------------------------------------------------------------------------
    //  Utilities to read/write cache files from/to the configuration
    // ------------------------------------------------------------------------

    public static void WriteFileInfoToConfig(string name, DistributedCacheEntry e, Configuration conf)
    {
        int num = conf.Get(ConfigurationUtils.GetIntConfigOption(CacheFileNum), 0) + 1;
        conf.Set(ConfigurationUtils.GetIntConfigOption(CacheFileNum), num);
        conf.SetString(CacheFileName + num, name);
        conf.SetString(CacheFilePath + num, e.FilePath);
        conf.Set(
            ConfigurationUtils.GetBooleanConfigOption(CacheFileExe + num),
            e.IsExecutable || CanExecute(e.FilePath));
        conf.Set(
            ConfigurationUtils.GetBooleanConfigOption(CacheFileDir + num),
            e.IsZipped || Directory.Exists(e.FilePath));
        if (e.BlobKey is not null)
        {
            conf.SetBytes(CacheFileBlobKey + num, e.BlobKey);
        }
    }

    // PORT NOTE: Java asks the operating system whether the current user can execute the file. .NET only
    // reads its permissions, so this is also true if just another user can execute it.
    private static bool CanExecute(string filePath)
    {
        if (OperatingSystem.IsWindows())
        {
            // as in Java, since Windows has no such permission
            return System.IO.Path.Exists(filePath);
        }
        const UnixFileMode execute =
            UnixFileMode.UserExecute | UnixFileMode.GroupExecute | UnixFileMode.OtherExecute;
        try
        {
            return (File.GetUnixFileMode(filePath) & execute) != 0;
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException or ArgumentException)
        {
            return false;
        }
    }

    public static IReadOnlyDictionary<string, DistributedCacheEntry> ReadFileInfoFromConfig(
        Configuration conf)
    {
        int num = conf.Get(ConfigurationUtils.GetIntConfigOption(CacheFileNum), 0);

        var cacheFiles = new Dictionary<string, DistributedCacheEntry>();
        for (int i = 1; i <= num; i++)
        {
            string name = conf.GetString(CacheFileName + i, null)!;
            string filePath = conf.GetString(CacheFilePath + i, null)!;
            bool isExecutable = conf.Get(ConfigurationUtils.GetBooleanConfigOption(CacheFileExe + i), false);
            bool isDirectory = conf.Get(ConfigurationUtils.GetBooleanConfigOption(CacheFileDir + i), false);
            byte[]? blobKey = conf.GetBytes(CacheFileBlobKey + i, null);
            cacheFiles[name] = new DistributedCacheEntry(filePath, isExecutable, blobKey, isDirectory);
        }
        return cacheFiles;
    }

    /// <summary>
    /// Parses a list of distributed cache entries encoded in a string. Can be used to parse a config
    /// option described by <see cref="PipelineOptions.CachedFiles"/>.
    ///
    /// <para>See <see cref="PipelineOptions.CachedFiles"/> for the format.</para>
    ///
    /// <para>PORT NOTE: an entry without a name or path is an error. Java accepts it here, but then fails
    /// when the job is submitted.</para>
    /// </summary>
    /// <param name="files">List of string encoded distributed cache entries.</param>
    public static IList<Tuple2<string, DistributedCacheEntry>> ParseCachedFilesFromString(
        IList<string> files)
    {
        return files.Select(ParseCachedFile).ToList();

        static Tuple2<string, DistributedCacheEntry> ParseCachedFile(string file)
        {
            IDictionary<string, string> map = ConfigurationUtils.ParseStringToMap(file);
            map.TryGetValue("executable", out string? executable);
            return Tuple2.Of(
                GetRequired("name"),
                new DistributedCacheEntry(
                    GetRequired("path"),
                    string.Equals(executable, "true", StringComparison.OrdinalIgnoreCase)));

            string GetRequired(string key) =>
                map.TryGetValue(key, out string? value)
                    ? value
                    : throw new ArgumentException("The cached file '" + file + "' has no " + key + ".");
        }
    }

    [Internal]
    public static IList<string> ParseStringFromCachedFiles(
        IList<Tuple2<string, DistributedCacheEntry>> files) =>
        files.Select(file => ConfigurationUtils.ParseMapToString(new Dictionary<string, string>
        {
            ["path"] = file.F1!.FilePath,
            ["name"] = file.F0!,
            ["executable"] = JavaPrimitives.DeepToString(file.F1.IsExecutable),
        })).ToList();
}
