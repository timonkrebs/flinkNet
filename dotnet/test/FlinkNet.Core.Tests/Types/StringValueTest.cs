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

using FlinkNet.Core.Memory;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Types;

/// <summary>
/// Tests for the string methods of <see cref="StringValue"/>, which have no test of their own in
/// Java. The expected results are those of the Java class, except where a comment names a bug that
/// the port fixes.
/// </summary>
public class StringValueTest
{
    [Fact]
    public void TestConstructors()
    {
        Assert.Equal("", new StringValue().GetValue());
        Assert.Equal("abc", new StringValue("abc").GetValue());

        var original = new StringValue("abcdef");
        var copy = new StringValue(original);
        var part = new StringValue(original, 2, 3);
        original.SetValue("changed");
        Assert.Equal("abcdef", copy.GetValue());
        Assert.Equal("cde", part.GetValue());
    }

    [Fact]
    public void TestSetValue()
    {
        var value = new StringValue();
        value.SetValue("a string");
        Assert.Equal("a string", value.GetValue());
        value.SetValue("a string", 2, 3);
        Assert.Equal("str", value.GetValue());
        value.SetValue(new StringValue("another"));
        Assert.Equal("another", value.GetValue());
        value.SetValue(new StringValue("another"), 0, 2);
        Assert.Equal("an", value.GetValue());
        value.SetValue("characters".AsSpan(1, 4));
        Assert.Equal("hara", value.GetValue());
        value.SetValue("characters".ToCharArray(), 5, 3);
        Assert.Equal("cte", value.GetValue());
        value.SetValue("", 0, 0);
        Assert.Equal("", value.GetValue());
    }

    [Fact]
    public void TestSetValueToPartOfItself()
    {
        var value = new StringValue("abcdef");
        value.SetValue(value, 1, 4);
        Assert.Equal("bcde", value.GetValue());
        value.SetValue(value);
        Assert.Equal("bcde", value.GetValue());
        value.CopyTo(value);
        Assert.Equal("bcde", value.GetValue());
    }

    [Fact]
    public void TestSetValueAscii()
    {
        // one character per byte, also for bytes that are not ASCII
        var value = new StringValue();
        value.SetValueAscii([0x41, 0x62, 0x00, 0x7f, 0x80, 0xff], 1, 5);
        Assert.Equal("b\0\u007f\u0080\u00ff", value.GetValue());
        value.SetValueAscii([], 0, 0);
        Assert.Equal("", value.GetValue());
    }

    [Theory]
    [InlineData(-1, 1)]
    [InlineData(0, -1)]
    [InlineData(0, 4)]
    [InlineData(2, 2)]
    [InlineData(4, 0)]
    [InlineData(1, int.MaxValue)]
    [InlineData(int.MaxValue, 1)]
    public void TestSetValueChecksTheRange(int offset, int len)
    {
        var value = new StringValue("unchanged");
        Exception error = Assert.Throws<IndexOutOfRangeException>(() => value.SetValue("abc", offset, len));
        // Java shows the requested length instead of the actual one
        Assert.Equal($"offset: {offset} len: {len} value.len: 3", error.Message);
        Assert.Throws<IndexOutOfRangeException>(() => value.SetValue(new StringValue("abc"), offset, len));
        Assert.Throws<IndexOutOfRangeException>(() => value.SetValue("abc".ToCharArray(), offset, len));
        Assert.Throws<IndexOutOfRangeException>(() => value.SetValueAscii("abc"u8.ToArray(), offset, len));
        Assert.Equal("unchanged", value.GetValue());
    }

    [Fact]
    public void TestSetLength()
    {
        var value = new StringValue("abcdef");
        value.SetLength(6);
        Assert.Equal("abcdef", value.GetValue());
        value.SetLength(2);
        Assert.Equal("ab", value.GetValue());
        Assert.Throws<ArgumentException>(() => value.SetLength(3));
        Assert.Throws<ArgumentException>(() => value.SetLength(-1));
        value.SetLength(0);
        Assert.Equal("", value.GetValue());
    }

    [Fact]
    public void TestCharArrayIsReused()
    {
        var value = new StringValue("a long string");
        char[] chars = value.GetCharArray();
        Assert.Equal("a long string", new string(chars, 0, value.Length));
        value.SetValue("short");
        Assert.Same(chars, value.GetCharArray());
        value.SetValue("a string that is longer");
        Assert.NotSame(chars, value.GetCharArray());
    }

    [Fact]
    public void TestSubstring()
    {
        var value = new StringValue("abcdef");
        Assert.Equal("cdef", value.Substring(2).GetValue());
        Assert.Equal("", value.Substring(6).GetValue());
        // the second argument is the end, not the length
        Assert.Equal("cd", value.Substring(2, 4).GetValue());
        Assert.Equal("cd", value.SubSequence(2, 4).GetValue());

        var target = new StringValue("target");
        value.Substring(target, 3);
        Assert.Equal("def", target.GetValue());
        value.Substring(target, 0, 1);
        Assert.Equal("a", target.GetValue());

        Assert.Throws<IndexOutOfRangeException>(() => value.Substring(-1));
        Assert.Throws<IndexOutOfRangeException>(() => value.Substring(7));
        Assert.Throws<IndexOutOfRangeException>(() => value.Substring(4, 3));
        Assert.Throws<IndexOutOfRangeException>(() => value.Substring(4, 7));
        Assert.Throws<IndexOutOfRangeException>(() => value.SubSequence(4, 7));
        Assert.Throws<IndexOutOfRangeException>(() => value.Substring(target, 4, 7));
        Assert.Equal("a", target.GetValue());
    }

    /// <summary>Java checks ranges against the internal array and therefore returns characters of
    /// an earlier, longer value ("abnge" and "xabnge" in this test).</summary>
    [Fact]
    public void TestNoCharactersOfAnEarlierValue()
    {
        var value = new StringValue("longer text");
        value.SetValue("ab");
        Assert.Throws<IndexOutOfRangeException>(() => value.Substring(0, 5));
        Assert.Throws<IndexOutOfRangeException>(() => new StringValue(value, 0, 5));
        Assert.Throws<IndexOutOfRangeException>(() => new StringValue("x").Append(value, 0, 5));
        Assert.Throws<IndexOutOfRangeException>(() => value[2]);
        Assert.Equal(-1, value.Find("n"));
        Assert.False(value.StartsWith("abn"));
    }

    [Fact]
    public void TestFind()
    {
        var value = new StringValue("abcabcabd");
        Assert.Equal(0, value.Find("abc"));
        Assert.Equal(6, value.Find("abd"));
        Assert.Equal(3, value.Find("abc", 1));
        Assert.Equal(3, value.Find("abc", 3));
        Assert.Equal(-1, value.Find("abc", 4));
        Assert.Equal(-1, value.Find("abda"));
        Assert.Equal(-1, value.Find("a", 9));
        Assert.Equal(-1, value.Find("a", 20));
        Assert.Equal(6, value.Find(new StringValue("abd")));
        Assert.Equal(3, value.Find(new StringValue("abc"), 2));
        // compares characters, without any rules of a culture
        Assert.Equal(-1, value.Find("ABC"));
        Assert.Equal(-1, value.Find("a\u00adb"));

        Assert.Throws<ArgumentException>(() => value.Find(""));
        Assert.Throws<ArgumentException>(() => value.Find(new StringValue()));
        Assert.Throws<IndexOutOfRangeException>(() => value.Find("a", -1));
    }

    [Fact]
    public void TestStartsWith()
    {
        var value = new StringValue("abcdef");
        Assert.True(value.StartsWith("abc"));
        Assert.True(value.StartsWith("abcdef"));
        Assert.False(value.StartsWith("abcdefg"));
        Assert.False(value.StartsWith("abd"));
        Assert.False(value.StartsWith("ABC"));
        Assert.True(value.StartsWith("cd", 2));
        Assert.False(value.StartsWith("cd", 1));
        Assert.False(value.StartsWith("ef", 5));
        Assert.True(value.StartsWith("", 6));
        Assert.False(value.StartsWith("", 7));
        Assert.False(value.StartsWith("a", -1));
        Assert.True(value.StartsWith(new StringValue("abc")));
        Assert.True(value.StartsWith(new StringValue("cd"), 2));
    }

    [Fact]
    public void TestAppend()
    {
        var value = new StringValue();
        Assert.Same(value, value.Append('a'));
        Assert.Same(value, value.Append("bc"));
        Assert.Same(value, value.Append(new StringValue("de")));
        Assert.Equal("abcde", value.GetValue());
        value.Append("012345", 0, 2).Append(new StringValue("012345"), 3, 5);
        Assert.Equal("abcde0134", value.GetValue());
        value.Append(value).Append(value, 0, 1);
        Assert.Equal("abcde0134abcde0134a", value.GetValue());
        Assert.Equal(19, value.Length);
    }

    /// <summary>Java writes the characters behind a gap, or fails, if the start is not 0.</summary>
    [Fact]
    public void TestAppendMiddleOfString()
    {
        Assert.Equal("xycd", new StringValue("xy").Append("abcdef", 2, 4).GetValue());
        Assert.Equal("ab123cdef", new StringValue("ab").Append("0123", 1, 4).Append("cdef").GetValue());
    }

    /// <summary>Java shortens the string if the end is before the start.</summary>
    [Fact]
    public void TestAppendChecksTheRange()
    {
        var value = new StringValue("xyz");
        Assert.Throws<IndexOutOfRangeException>(() => value.Append("abc", 2, 0));
        Assert.Throws<IndexOutOfRangeException>(() => value.Append("abc", -1, 2));
        Assert.Throws<IndexOutOfRangeException>(() => value.Append("abc", 1, 4));
        Assert.Throws<IndexOutOfRangeException>(() => value.Append(new StringValue("abc"), 2, 0));
        Assert.Throws<IndexOutOfRangeException>(() => value.Append(new StringValue("abc"), -1, 2));
        Assert.Throws<IndexOutOfRangeException>(() => value.Append(new StringValue("abc"), 1, 4));
        Assert.Equal("xyz", value.GetValue());
    }

    /// <summary>The hash decides the partition of a key, so it has to be that of Java's
    /// <c>String</c> (values from a JDK).</summary>
    [Fact]
    public void TestHashIsJavaHashCode()
    {
        Assert.Equal(0, new StringValue("").GetHashCode());
        Assert.Equal(96354, new StringValue("abc").GetHashCode());
        Assert.Equal(27236, new StringValue("\u00e9\u4e2d").GetHashCode());
        Assert.Equal(-1603267905, new StringValue("Lorem Ipsum Dolor Omit Longer").GetHashCode());
    }

    [Fact]
    public void TestDifferentStringsWithTheSameHash()
    {
        var first = new StringValue("Aa");
        var second = new StringValue("BB");
        Assert.Equal(first.GetHashCode(), second.GetHashCode());
        // not Assert.NotEqual, which would call CompareTo
        Assert.False(first.Equals(second));
    }

    /// <summary>A read that fails after some of the characters has changed the string, so it has
    /// to reset the hash as well. The new length is the one that was read, as in Java.</summary>
    [Fact]
    public void TestHashAfterAFailedRead()
    {
        var value = new StringValue("abc");
        _ = value.GetHashCode();

        // announces five characters, but contains only two
        var input = new DataInputDeserializer([5, (byte)'x', (byte)'y']);
        Assert.Throws<EndOfStreamException>(() => value.Read(input));

        Assert.Equal(5, value.Length);
        Assert.NotEqual("abc", value.GetValue()[..3]);
        Assert.Equal(new StringValue(value).GetHashCode(), value.GetHashCode());
    }

    /// <summary>The hash is cached, so every change has to reset it. Java forgets this when it
    /// appends to the string or shortens it.</summary>
    [Fact]
    public void TestHashFollowsEveryChange()
    {
        var serialized = new DataOutputSerializer(16);
        new StringValue("ab").Write(serialized);
        var changes = new (string Name, Action<StringValue> Change)[]
        {
            ("SetValue(string)", v => v.SetValue("ab")),
            ("SetValue(string, offset, len)", v => v.SetValue("xaby", 1, 2)),
            ("SetValue(StringValue)", v => v.SetValue(new StringValue("ab"))),
            ("SetValue(StringValue, offset, len)", v => v.SetValue(new StringValue("xaby"), 1, 2)),
            ("SetValue(span)", v => v.SetValue("ab".AsSpan())),
            ("SetValue(char[], offset, len)", v => v.SetValue(['a', 'b'], 0, 2)),
            ("SetValueAscii", v => v.SetValueAscii("ab"u8.ToArray(), 0, 2)),
            ("CopyTo", v => new StringValue("ab").CopyTo(v)),
            ("Substring into it", v => new StringValue("xaby").Substring(v, 1, 3)),
            ("Read", v => v.Read(new DataInputDeserializer(serialized.GetCopyOfBuffer()))),
            ("SetLength", v => { v.SetValue("abc"); _ = v.GetHashCode(); v.SetLength(2); }),
            ("Append(char)", v => { v.SetValue("a"); _ = v.GetHashCode(); v.Append('b'); }),
            ("Append(string)", v => { v.SetValue("a"); _ = v.GetHashCode(); v.Append("b"); }),
            ("Append(StringValue)", v => { v.SetValue("a"); _ = v.GetHashCode(); v.Append(new StringValue("b")); }),
        };
        foreach ((string name, Action<StringValue> change) in changes)
        {
            var value = new StringValue("the original value");
            _ = value.GetHashCode();
            change(value);
            Assert.True(new StringValue("ab").Equals(value), name);
            Assert.True(new StringValue("ab").GetHashCode() == value.GetHashCode(), name);
        }
    }

    [Fact]
    public void TestCopyToKeepsTheHash()
    {
        var value = new StringValue("abc");
        Assert.Equal(96354, value.GetHashCode());
        var target = new StringValue("something longer");
        value.CopyTo(target);
        Assert.Equal(96354, target.GetHashCode());
        // the copy does not follow later changes of the original
        value.SetValue("xyz");
        Assert.Equal("abc", target.GetValue());
        Assert.Equal(96354, target.GetHashCode());
    }

    /// <summary>The order is that of Java's <c>String.compareTo</c>, by UTF-16 code unit and
    /// independent of the culture.</summary>
    [Fact]
    public void TestCompareIsOrdinal()
    {
        string[] sorted = ["", "B", "a", "ab", "abc", "b", "z", "\u00e9", "\u4e2d", "\ud83d\ude00", "\uffff"];
        for (int i = 0; i < sorted.Length; i++)
        {
            for (int j = 0; j < sorted.Length; j++)
            {
                var first = new StringValue(sorted[i]);
                var second = new StringValue(sorted[j]);
                Assert.Equal(Math.Sign(i.CompareTo(j)), Math.Sign(first.CompareTo(second)));
                Assert.Equal(i == j, first.Equals(second));
            }
        }
        Assert.False(new StringValue("a").Equals("a"));
        Assert.False(new StringValue("a").Equals(null));
    }

    [Fact]
    public void TestIndexer()
    {
        var value = new StringValue("abc");
        Assert.Equal('a', value[0]);
        Assert.Equal('c', value[2]);
        Assert.Throws<IndexOutOfRangeException>(() => value[3]);
        Assert.Throws<IndexOutOfRangeException>(() => value[-1]);
    }

    [Fact]
    public void TestLengthsOfKeyAndBinaryFormat()
    {
        var value = new StringValue("abc");
        Assert.Equal(int.MaxValue, value.MaxNormalizedKeyLen);
        Assert.Equal(-1, value.BinaryLength);
    }

    [Fact]
    public void TestNullArguments()
    {
        var value = new StringValue("abc");
        Assert.Throws<ArgumentNullException>(() => new StringValue((string)null!));
        Assert.Throws<ArgumentNullException>(() => new StringValue((StringValue)null!));
        Assert.Throws<ArgumentNullException>(() => value.SetValue((string)null!));
        Assert.Throws<ArgumentNullException>(() => value.SetValue((StringValue)null!));
        Assert.Throws<ArgumentNullException>(() => value.SetValue((string)null!, 0, 0));
        Assert.Throws<ArgumentNullException>(() => value.SetValue((StringValue)null!, 0, 0));
        Assert.Throws<ArgumentNullException>(() => value.SetValue((char[])null!, 0, 0));
        Assert.Throws<ArgumentNullException>(() => value.SetValueAscii(null!, 0, 0));
        Assert.Throws<ArgumentNullException>(() => value.Append((string)null!));
        Assert.Throws<ArgumentNullException>(() => value.Append((StringValue)null!));
        Assert.Throws<ArgumentNullException>(() => value.Append((string)null!, 0, 0));
        Assert.Throws<ArgumentNullException>(() => value.Append((StringValue)null!, 0, 0));
        Assert.Throws<ArgumentNullException>(() => value.Find((string)null!));
        Assert.Throws<ArgumentNullException>(() => value.Find((StringValue)null!));
        Assert.Throws<ArgumentNullException>(() => value.StartsWith((string)null!));
        Assert.Throws<ArgumentNullException>(() => value.StartsWith((StringValue)null!));
        Assert.Equal("abc", value.GetValue());
    }
}
