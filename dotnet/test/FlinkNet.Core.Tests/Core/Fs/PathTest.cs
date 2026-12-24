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
using FlinkNet.Core.Memory;
using Xunit;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Tests.Core.Fs;

/// <summary>Tests for the <see cref="Path"/> class.</summary>
public class PathTest
{
    [Fact]
    public void TestPathFromString()
    {
        var p = new Path("/my/path");
        Assert.Equal("/my/path", p.ToUri().UriPath);
        Assert.Null(p.ToUri().Scheme);

        p = new Path("/my/path/");
        Assert.Equal("/my/path", p.ToUri().UriPath);
        Assert.Null(p.ToUri().Scheme);

        p = new Path("/my//path/");
        Assert.Equal("/my/path", p.ToUri().UriPath);
        Assert.Null(p.ToUri().Scheme);

        p = new Path("/my//path//a///");
        Assert.Equal("/my/path/a", p.ToUri().UriPath);
        Assert.Null(p.ToUri().Scheme);

        p = new Path("\\my\\path\\\\a\\\\\\");
        Assert.Equal("/my/path/a", p.ToUri().UriPath);
        Assert.Null(p.ToUri().Scheme);

        p = new Path("hdfs:///my/path");
        Assert.Equal("/my/path", p.ToUri().UriPath);
        Assert.Equal("hdfs", p.ToUri().Scheme);

        p = new Path("hdfs:///my/path/");
        Assert.Equal("/my/path", p.ToUri().UriPath);
        Assert.Equal("hdfs", p.ToUri().Scheme);

        p = new Path("file:///my/path");
        Assert.Equal("/my/path", p.ToUri().UriPath);
        Assert.Equal("file", p.ToUri().Scheme);

        p = new Path("C:/my/windows/path");
        Assert.Equal("/C:/my/windows/path", p.ToUri().UriPath);

        p = new Path("file:/C:/my/windows/path");
        Assert.Equal("/C:/my/windows/path", p.ToUri().UriPath);

        Assert.ThrowsAny<Exception>(() => new Path((string)null!));
        Assert.ThrowsAny<Exception>(() => new Path(""));
    }

    [Fact]
    public void TestIsAbsolute()
    {
        // UNIX
        Assert.True(new Path("/my/abs/path").IsAbsolute());
        Assert.True(new Path("/").IsAbsolute());
        Assert.False(new Path("./my/rel/path").IsAbsolute());
        Assert.False(new Path("my/rel/path").IsAbsolute());

        // WINDOWS
        Assert.True(new Path("C:/my/abs/windows/path").IsAbsolute());
        Assert.True(new Path("y:/my/abs/windows/path").IsAbsolute());
        Assert.True(new Path("/y:/my/abs/windows/path").IsAbsolute());
        Assert.True(new Path("b:\\my\\abs\\windows\\path").IsAbsolute());
        Assert.True(new Path("/c:/my/dir").IsAbsolute());
        Assert.True(new Path("/C:/").IsAbsolute());
        Assert.False(new Path("C:").IsAbsolute());
        Assert.True(new Path("C:/").IsAbsolute());
        Assert.False(new Path("C:my\\relative\\path").IsAbsolute());
        Assert.True(new Path("\\my\\dir").IsAbsolute());
        Assert.True(new Path("\\").IsAbsolute());
        Assert.False(new Path(".\\my\\relative\\path").IsAbsolute());
        Assert.False(new Path("my\\relative\\path").IsAbsolute());
        Assert.True(new Path("\\\\myServer\\myDir").IsAbsolute());
    }

    [Fact]
    public void TestGetName()
    {
        Assert.Equal("path", new Path("/my/fancy/path").GetName());
        Assert.Equal("path", new Path("/my/fancy/path/").GetName());
        Assert.Equal("path", new Path("hdfs:///my/path").GetName());
        Assert.Equal("", new Path("/").GetName());
        Assert.Equal("path", new Path("C:/my/windows/path").GetName());
    }

    [Fact]
    public void TestGetParent()
    {
        Assert.Equal("/my/fancy", new Path("/my/fancy/path").GetParent()!.ToUri().UriPath);
        Assert.Equal("/my/other/fancy", new Path("/my/other/fancy/path/").GetParent()!.ToUri().UriPath);
        Assert.Equal("/my", new Path("hdfs:///my/path").GetParent()!.ToUri().UriPath);
        Assert.Equal("/", new Path("hdfs:///myPath/").GetParent()!.ToUri().UriPath);
        Assert.Null(new Path("/").GetParent());
        Assert.Equal("/C:/my/windows", new Path("C:/my/windows/path").GetParent()!.ToUri().UriPath);
    }

    [Fact]
    public void TestSuffix()
    {
        var p = new Path("/my/path");
        p = p.Suffix("_123");
        Assert.Equal("/my/path_123", p.ToUri().UriPath);

        p = new Path("/my/path/");
        p = p.Suffix("/abc");
        Assert.Equal("/my/path/abc", p.ToUri().UriPath);

        p = new Path("C:/my/windows/path");
        p = p.Suffix("/abc");
        Assert.Equal("/C:/my/windows/path/abc", p.ToUri().UriPath);
    }

    [Fact]
    public void TestDepth()
    {
        Assert.Equal(2, new Path("/my/path").Depth());
        Assert.Equal(3, new Path("/my/fancy/path/").Depth());
        Assert.Equal(
            12,
            new Path("/my/fancy/fancy/fancy/fancy/fancy/fancy/fancy/fancy/fancy/fancy/path").Depth());
        Assert.Equal(0, new Path("/").Depth());
        Assert.Equal(4, new Path("C:/my/windows/path").Depth());

        // paths without any name
        Assert.Equal(1, new Path(".").Depth());
        Assert.Equal(1, new Path("hdfs://host").Depth());
    }

    [Fact]
    public void TestParsing()
    {
        const string scheme = "hdfs";
        const string authority = "localhost:8000";
        const string path = "/test/test";

        // correct usage
        // hdfs://localhost:8000/test/test
        PathUri u = new Path(scheme + "://" + authority + path).ToUri();
        Assert.Equal(scheme, u.Scheme);
        Assert.Equal(authority, u.Authority);
        Assert.Equal(path, u.UriPath);

        // hdfs:///test/test
        u = new Path(scheme + "://" + path).ToUri();
        Assert.Equal(scheme, u.Scheme);
        Assert.Null(u.Authority);
        Assert.Equal(path, u.UriPath);

        // hdfs:/test/test
        u = new Path(scheme + ":" + path).ToUri();
        Assert.Equal(scheme, u.Scheme);
        Assert.Null(u.Authority);
        Assert.Equal(path, u.UriPath);

        // incorrect usage
        // hdfs://test/test
        u = new Path(scheme + ":/" + path).ToUri();
        Assert.Equal(scheme, u.Scheme);
        Assert.Equal("test", u.Authority);
        Assert.Equal("/test", u.UriPath);

        // hdfs:////test/test
        u = new Path(scheme + ":///" + path).ToUri();
        Assert.Equal("hdfs", u.Scheme);
        Assert.Null(u.Authority);
        Assert.Equal(path, u.UriPath);
    }

    [Fact]
    public void TestMakeQualified()
    {
        // make relative path qualified
        string path = "test/test";
        PathUri u = new Path(path).MakeQualified(FileSystem.GetLocalFileSystem()).ToUri();

        Assert.Equal("file", u.Scheme);
        Assert.Null(u.Authority);

        string q = new Path(FileSystem.GetLocalFileSystem().GetWorkingDirectory().GetPath(), path).GetPath();
        Assert.Equal(q, u.UriPath);

        // make absolute path qualified
        path = "/test/test";
        u = new Path(path).MakeQualified(FileSystem.GetLocalFileSystem()).ToUri();
        Assert.Equal("file", u.Scheme);
        Assert.Null(u.Authority);
        Assert.Equal(path, u.UriPath);
    }

    [Fact]
    public void TestToStringRoundTrips()
    {
        string[] paths =
        [
            "/my/path",
            "hdfs:///my/path",
            "hdfs://localhost:8000/test/test",
            "my/rel/path",
        ];
        foreach (string s in paths)
        {
            var p = new Path(s);
            Assert.Equal(p, new Path(p.ToString()));
        }

        // windows-drive relative form loses the internal leading slash in toString
        Assert.Equal("C:/my/windows/path", new Path("C:/my/windows/path").ToString());
    }

    [Fact]
    public void TestSerializationRoundTrip()
    {
        Path?[] paths =
        [
            new Path("/some/path"),
            new Path("hdfs://localhost:8000/test/test"),
            null,
        ];

        foreach (Path? path in paths)
        {
            Assert.Equal(path, SerializationRoundTrip(path));
        }
    }

    /// <summary>
    /// The current directory normalizes to an empty path, which Java's <c>URI.resolve</c> keeps
    /// distinct from "/": a relative child stays relative (also through <c>Suffix</c>, which
    /// resolves against the parent), while an empty path under an authority resolves to an
    /// absolute one (outcomes verified with java.net.URI on a JDK).
    /// </summary>
    [Fact]
    public void TestResolveAgainstEmptyParentPath()
    {
        var child = new Path(".", "out");
        Assert.Equal("out", child.GetPath());
        Assert.False(child.IsAbsolute());
        Assert.Equal("../x", new Path(new Path("."), new Path("../x")).GetPath());

        Assert.Equal(new Path("out.tmp"), new Path("out").Suffix(".tmp"));
        Assert.Equal("out.tmp", new Path("out").Suffix(".tmp").GetPath());

        Assert.Equal(
            "hdfs://host:9000/out",
            new Path(new Path("hdfs://host:9000"), new Path("out")).ToString());
        Assert.Equal("/out", new Path(new Path("/"), new Path("out")).GetPath());
    }

    /// <summary>Like Java, which rebuilds the path with <c>new Path(URI)</c>, deserialization
    /// keeps the serialized components exactly: a UNC-style path keeps its double slash, and the
    /// current-directory path (an empty path) can be restored.</summary>
    [Fact]
    public void TestSerializationRoundTripKeepsComponents()
    {
        var unc = new Path(new PathUri("file", null, "//server/share/data"));
        Path restoredUnc = SerializationRoundTrip(unc)!;
        Assert.Equal(unc, restoredUnc);
        Assert.Equal("//server/share/data", restoredUnc.GetPath());

        var current = new Path(".");
        Path restoredCurrent = SerializationRoundTrip(current)!;
        Assert.Equal(current, restoredCurrent);
        Assert.Equal(current.GetPath(), restoredCurrent.GetPath());
    }

    private static Path? SerializationRoundTrip(Path? path)
    {
        var output = new DataOutputSerializer(32);
        Path.SerializeToDataOutputView(path, output);
        return Path.DeserializeFromDataInputView(new DataInputDeserializer(output.GetCopyOfBuffer()));
    }

    /// <summary>On Unix a backslash is an ordinary file-name character, which Java's
    /// <c>File.toURI().getPath()</c> keeps (verified on a JDK); only Windows maps it to the
    /// separator.</summary>
    [Fact]
    public void TestFromLocalFileKeepsBackslashesOnUnix()
    {
        if (OperatingSystem.IsWindows())
        {
            Assert.Equal("/C:/tmp/a/b", Path.FromLocalFile(new FileInfo(@"C:\tmp\a\b")).GetPath());
            return;
        }
        Assert.Equal(@"/tmp/a\b", Path.FromLocalFile(new FileInfo(@"/tmp/a\b")).GetPath());
    }

    /// <summary>FromLocalFile yields a file URI with an absolute path, like Java's
    /// <c>new Path(file.toURI())</c>.</summary>
    [Fact]
    public void TestFromLocalFile()
    {
        string local = System.IO.Path.Combine(Directory.GetCurrentDirectory(), "some_file");
        Path path = Path.FromLocalFile(new FileInfo(local));

        Assert.Equal("file", path.ToUri().Scheme);
        Assert.True(path.IsAbsolute());
        Assert.Equal("some_file", path.GetName());
        Assert.Equal(
            local.Replace('\\', '/').TrimStart('/'),
            path.GetPath().TrimStart('/'));
    }

    /// <summary>Like java.net.URI.normalize() (outcomes verified on a JDK), a ".." with no name
    /// to cancel is kept, also in absolute paths, instead of being dropped.</summary>
    [Fact]
    public void TestNormalizationKeepsUnmatchedParentSegments()
    {
        Assert.Equal("/../b", new Path("/a/../../b").ToString());
        Assert.Equal("/..", new Path("/..").ToString());
        Assert.Equal("/../c/d", new Path("/a/b/../../../c/d").ToString());
        Assert.Equal("/", new Path("/a/..").ToString());
        Assert.Equal("../b", new Path("a/../../b").ToString());
        Assert.Equal("hdfs://host:8020/../b", new Path("hdfs://host:8020/a/../../b").ToString());
    }

    /// <summary>Like java.net.URI.normalize() (outcomes verified on a JDK), the slash in front of a removed
    /// last segment is kept. The resolution of a child path removes it.</summary>
    [Fact]
    public void TestNormalizationKeepsSlashOfRemovedSegment()
    {
        Assert.Equal("/a/", new Path("/a/b/..").ToString());
        Assert.Equal("a/", new Path("a/.").ToString());
        Assert.Equal("..", new Path("..").ToString());
        Assert.Equal("", new Path("a/..").ToString());

        Assert.Equal("/a", new Path("/a/b", "..").ToString());
        Assert.Equal("/a", new Path("/a", ".").ToString());
        Assert.Equal("/a/b", new Path("/a/.", "b").ToString());
        Assert.Equal("/../c", new Path("/a/b", "../../../c").ToString());

        // the root of a Windows drive
        Assert.Equal("/x:/", new Path("/a", "../x:/.").GetPath());
    }

    /// <summary>What follows a colon in the first name of a path is a path of its own. As in Java, the path
    /// is invalid instead of naming another file.</summary>
    [Theory]
    [InlineData("12:30.txt", "Relative path in absolute URI: 12:30.txt")]
    [InlineData("file:test/test", "Relative path in absolute URI: file:test/test")]
    [InlineData("file:", "Expected scheme-specific part: file:")]
    [InlineData("12:/30.txt", "Illegal character in scheme name: 12:/30.txt")]
    [InlineData("a_b:/c", "Illegal character in scheme name: a_b:/c")]
    [InlineData(":/a", "Illegal character in scheme name: :/a")]
    public void TestInvalidUri(string path, string message)
    {
        Assert.Equal(message, Assert.Throws<ArgumentException>(() => new Path(path)).Message);
        Assert.Throws<ArgumentException>(() => new Path("/parent", path));
    }

    [Fact]
    public void TestSchemeWithSpecialCharacters()
    {
        var path = new Path("s3a-v1.2+x:/test");
        Assert.Equal("s3a-v1.2+x", path.ToUri().Scheme);
        Assert.Equal("/test", path.GetPath());
    }

    /// <summary>As in Java (outcomes verified on a JDK), a path can contain the scheme, but not the
    /// authority.</summary>
    [Fact]
    public void TestSchemeInPathComponent()
    {
        AssertUri("file", "/a", new Path(null, null, "file:///a/"));
        AssertUri("hdfs", "/host/a", new Path(null, null, "hdfs://host/a"));
        AssertUri("file", "/hdfs:/a", new Path("file", null, "/hdfs:/a"));
        AssertUri(null, "/file:/a", new Path(null, null, "/file:/a"));

        static void AssertUri(string? scheme, string path, Path actual) =>
            Assert.Equal(new PathUri(scheme, null, path), actual.ToUri());
    }

    /// <summary>A path of a URI is not normalized until it is resolved.</summary>
    [Fact]
    public void TestResolveChildWithScheme()
    {
        var child = new Path(new PathUri("file", null, "/a/./b"));
        Assert.Equal("file:/a/./b", child.ToString());
        Assert.Equal("file:/a/b", new Path(new Path("hdfs://host/x"), child).ToString());
    }

    [Fact]
    public void TestInvalidComponents()
    {
        Assert.Throws<ArgumentException>(() => new Path("file", null, "a"));
        Assert.Throws<ArgumentException>(() => new Path("hdfs", "host", "a"));
        Assert.Throws<ArgumentException>(() => new Path(null, "host", "a"));
        Assert.Throws<ArgumentException>(() => new Path(null, "host", "file:/a"));
        Assert.Throws<ArgumentException>(() => new Path(null, null, "12:30.txt"));
        Assert.Throws<ArgumentException>(() => new Path(null, null, "a:b/c"));
        Assert.Throws<ArgumentException>(() => new Path(null, null, "file:"));

        // the child is empty without its slash
        Assert.Throws<ArgumentException>(() => new Path("/parent", "/"));

        Assert.Throws<ArgumentNullException>(() => new Path((Path)null!, "a"));
        Assert.Throws<ArgumentNullException>(() => new Path(new Path("a"), (Path)null!));
        Assert.Throws<ArgumentNullException>(() => new Path("/").Suffix(".txt"));
    }

    /// <summary>A leading "." marks that a colon does not follow a scheme.</summary>
    [Fact]
    public void TestNamesWithColon()
    {
        var path = new Path("./12:30.txt");
        Assert.Equal("./12:30.txt", path.ToString());
        Assert.Equal(path, new Path(path.ToString()));
        Assert.Equal("./12:30.txt", new Path("a/../12:30.txt").ToString());

        Assert.Equal("/a/12:30.txt", new Path("/a", "./12:30.txt").ToString());
        Assert.Equal("/a/12:30", new Path("/a", "/12:30").ToString());
        Assert.Equal("./12:30", new Path("a/..", "/12:30").ToString());
        Assert.Equal("/a/12:30.txt", new Path("/a/12:30.txt").ToString());
        Assert.Equal("file:/12:30.txt", new Path("file:/12:30.txt").ToString());
    }

    /// <summary>Like java.net.URI (outcomes verified on a JDK): scheme and server host compare
    /// case-insensitively; user info, path and registry-based authorities compare exactly.</summary>
    [Fact]
    public void TestEqualityFollowsUriSemantics()
    {
        AssertSame(new Path("FILE:/tmp/x"), new Path("file:/tmp/x"));
        AssertSame(new Path("hdfs://NameNode:8020/x"), new Path("hdfs://namenode:8020/x"));

        Assert.NotEqual(new Path("hdfs://USER@host:8020/x"), new Path("hdfs://user@host:8020/x"));
        Assert.NotEqual(new Path("hdfs://host/X"), new Path("hdfs://host/x"));
        Assert.NotEqual(new Path("hdfs://a_b/x"), new Path("hdfs://A_B/x"));
        Assert.NotEqual(new Path("hdfs://host:8020/x"), new Path("hdfs://host:8021/x"));
        Assert.True(new Path("hdfs://host:8020/x").CompareTo(new Path("hdfs://host:10000/x")) < 0);

        static void AssertSame(Path a, Path b)
        {
            Assert.Equal(a, b);
            Assert.Equal(a.GetHashCode(), b.GetHashCode());
            Assert.Equal(0, a.CompareTo(b));
        }
    }

    /// <summary>A network-path child ("//host/x") keeps its own authority, as in URI.resolve
    /// (Java mangles it; see the PORT NOTE on the constructor).</summary>
    [Fact]
    public void TestResolveNetworkPathChild()
    {
        Assert.Equal(
            "hdfs://other/x",
            new Path(new Path("hdfs://parent/base"), new Path("//other/x")).ToString());
    }

    /// <summary>Like Java's Path(URI), components are taken as given: a UNC path stays a local
    /// path without an authority, so the local file system accepts it.</summary>
    [Fact]
    public void TestUriComponentsAreTakenAsGiven()
    {
        if (OperatingSystem.IsWindows())
        {
            // a UNC path; on Unix the backslashes would be file-name characters
            Assert.Equal("//server/share/data", Path.AbsoluteUriPath(@"\\server\share\data"));
        }

        var unc = new Path(new PathUri("file", null, "//server/share/data"));
        Assert.Null(unc.ToUri().Authority);
        Assert.Equal("//server/share/data", unc.GetPath());
        Assert.Same(FileSystem.GetLocalFileSystem(), FileSystem.Get(unc));

        Assert.Equal("/tmp/dir/", new Path(new PathUri("file", null, "/tmp/dir/")).GetPath());
    }
}
