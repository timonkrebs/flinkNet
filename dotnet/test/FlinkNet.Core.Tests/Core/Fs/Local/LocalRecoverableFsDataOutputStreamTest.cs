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
using Xunit;
using Path = System.IO.Path;

namespace FlinkNet.Tests.Core.Fs.Local;

/// <summary>Unit tests for <see cref="LocalRecoverableFsDataOutputStream"/>.</summary>
public class LocalRecoverableFsDataOutputStreamTest : AbstractRecoverableFsDataOutputStreamTest
{
    public override (RecoverableFsDataOutputStream Stream, Action ActualClose) CreateTestInstance(
        string target, string temp, List<Event> testLog)
    {
        var fileStream = new TestFileStream(temp, testLog);
        return (new LocalRecoverableFsDataOutputStream(target, temp, fileStream), fileStream.ActualClose);
    }

    /// <summary>There is no Java counterpart.</summary>
    [Fact]
    public void TestStreamProperties()
    {
        string temp = Path.Combine(Tmp.FullName, "temp");
        using var stream = new LocalRecoverableFsDataOutputStream("target", temp);
        stream.WriteByte(1);
        stream.Write(new byte[3], 1, 2);
        // the stream has no buffer, so the data is already in the file
        using (var file = new FileStream(temp, FileMode.Open, FileAccess.Read, FileShare.ReadWrite))
        {
            Assert.Equal(3, file.Length);
        }
        stream.Flush();
        stream.Sync();

        Assert.Equal((false, false, true), (stream.CanRead, stream.CanSeek, stream.CanWrite));
        Assert.Equal((3, 3, 3), (stream.GetPos(), stream.Position, stream.Length));
        Assert.Throws<NotSupportedException>(() => stream.Position = 1);
        Assert.Throws<NotSupportedException>(() => stream.Seek(0, SeekOrigin.Begin));
        Assert.Throws<NotSupportedException>(() => stream.SetLength(1));
        Assert.Throws<NotSupportedException>(() => stream.Read(new byte[1], 0, 1));

        LocalRecoverable recoverable = stream.Persist();
        Assert.Equal(("target", temp, 3), (recoverable.TargetFile, recoverable.TempFile, recoverable.Offset));

        // another stream must not write to the same file
        Assert.Throws<IOException>(() => new LocalRecoverableFsDataOutputStream("target", temp));

        stream.Dispose();
        stream.Dispose();
        Assert.False(stream.CanWrite);
        Assert.Throws<ObjectDisposedException>(stream.Persist);
    }

    /// <summary>There is no Java counterpart.</summary>
    [Fact]
    public void TestFilesAreRequired()
    {
        using var fileStream = new TestFileStream(Path.Combine(Tmp.FullName, "temp"), []);

        Assert.Throws<ArgumentNullException>(
            () => new LocalRecoverableFsDataOutputStream(null!, "temp", fileStream));
        Assert.Throws<ArgumentNullException>(
            () => new LocalRecoverableFsDataOutputStream("target", null!, fileStream));

        fileStream.ActualClose();
    }

    private sealed class TestFileStream(string file, List<Event> events)
        : FileStream(file, FileMode.CreateNew, FileAccess.Write)
    {
        private bool _isActualClose;

        public override void Flush(bool flushToDisk)
        {
            base.Flush(flushToDisk);
            events.Add(flushToDisk ? Event.Sync : Event.Flush);
        }

        public void ActualClose()
        {
            _isActualClose = true;
            Dispose();
        }

        protected override void Dispose(bool disposing)
        {
            if (_isActualClose || !disposing)
            {
                base.Dispose(disposing);
            }
            else
            {
                events.Add(Event.Close);
            }
        }
    }
}
