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

using FlinkNet.Runtime.Util;
using Xunit;

namespace FlinkNet.Tests.Runtime.Util;

/// <summary>Tests for the <see cref="NonClosingInputStreamDecorator"/>. Not in Java.</summary>
public class NonClosingInputStreamDecoratorTest
{
    private readonly MemoryStream _stream = new([1, 2, 3, 4, 5]);

    [Fact]
    public void TestClosingIsIgnored()
    {
        var decorator = new NonClosingInputStreamDecorator(_stream);
        Assert.Equal(1, decorator.ReadByte());

        decorator.Dispose();

        byte[] buffer = new byte[4];
        Assert.Equal(2, decorator.Read(buffer, 1, 2));
        Assert.Equal(2, decorator.Read(buffer.AsSpan()[2..]));
        Assert.Equal([0, 2, 4, 5], buffer);
        Assert.Equal(-1, decorator.ReadByte());
        Assert.True(_stream.CanRead);
    }

    [Fact]
    public void TestStreamCanOnlyBeRead()
    {
        using var decorator = new NonClosingInputStreamDecorator(_stream);

        Assert.Equal((true, false, false), (decorator.CanRead, decorator.CanSeek, decorator.CanWrite));
        Assert.Throws<NotSupportedException>(() => decorator.Length);
        Assert.Throws<NotSupportedException>(() => decorator.Position);
        Assert.Throws<NotSupportedException>(() => decorator.Position = 0);
        Assert.Throws<NotSupportedException>(() => decorator.Seek(0, SeekOrigin.Begin));
        Assert.Throws<NotSupportedException>(() => decorator.SetLength(0));
        Assert.Throws<NotSupportedException>(() => decorator.Write([1], 0, 1));
        decorator.Flush();
        Assert.Equal(0, _stream.Position);
    }
}
