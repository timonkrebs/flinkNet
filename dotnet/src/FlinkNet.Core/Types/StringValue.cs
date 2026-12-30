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

using System.Text;
using FlinkNet.Annotations;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Core.Memory;
using FlinkNet.Util;

namespace FlinkNet.Types;

/// <summary>
/// Mutable string data type that can be used as a key. It wraps the basic functionality of a
/// <see cref="string"/> in a serializable and mutable way.
///
/// <para>The mutability allows to reuse the object inside the user code, also across invocations.
/// Reusing a StringValue helps to increase the performance, as string objects are rather
/// heavy-weight objects and incur a lot of garbage collection overhead, if created and destroyed
/// en masse.</para>
///
/// <para>PORT NOTE: .NET has no counterpart of Java's <c>CharSequence</c> and <c>Appendable</c>.
/// The methods that take a <c>CharSequence</c> have an overload for <see cref="string"/> and one
/// for StringValue, a span replaces <c>CharBuffer</c>, and <c>length()</c> and <c>charAt()</c>
/// are the property <see cref="Length"/> and the indexer.</para>
/// </summary>
[Public]
public class StringValue
    : INormalizableKey<StringValue>, IResettableValue<StringValue>, ICopyableValue<StringValue>
{
    private const int HighBit = 0x1 << 7;

    /// <summary>The size of the buffer for the bytes of strings, long enough for most of them.</summary>
    private const int BufferSize = 2048;

    /// <summary>The number of bytes that a length can take.</summary>
    private const int MaxBytesOfLength = 5;

    /// <summary>The number of bytes that a character can take.</summary>
    private const int MaxBytesOfChar = 3;

    /// <summary>The buffer for the bytes of a string that is read or written, null while it is in
    /// use.</summary>
    [ThreadStatic]
    private static byte[]? s_buffer;

    private char[] _value; // character value of the string value, not necessarily completely filled

    private int _len; // length of the string value

    private int _hashCode; // cache for the hash code, 0 if not computed

    // --------------------------------------------------------------------------------------------
    //                                      Constructors
    // --------------------------------------------------------------------------------------------

    /// <summary>Initializes the encapsulated string with an empty string.</summary>
    public StringValue()
    {
        _value = [];
    }

    /// <summary>Initializes this StringValue to the value of the given string.</summary>
    /// <param name="value">The string containing the value for this StringValue.</param>
    public StringValue(string value)
        : this()
    {
        SetValue(value);
    }

    /// <summary>Initializes this StringValue to a copy of the given StringValue.</summary>
    /// <param name="value">The initial value.</param>
    public StringValue(StringValue value)
        : this()
    {
        SetValue(value);
    }

    /// <summary>Initializes the StringValue to a sub-string of the given StringValue.</summary>
    /// <param name="value">The string containing the substring.</param>
    /// <param name="offset">The offset of the substring.</param>
    /// <param name="len">The length of the substring.</param>
    public StringValue(StringValue value, int offset, int len)
        : this()
    {
        SetValue(value, offset, len);
    }

    // --------------------------------------------------------------------------------------------
    //                                Getters and Setters
    // --------------------------------------------------------------------------------------------

    /// <summary>Shortens the string to a new length.</summary>
    /// <param name="len">The new length, at most the current one.</param>
    public void SetLength(int len)
    {
        if (len < 0 || len > _len)
        {
            throw new ArgumentException("Length must be between 0 and the current length.");
        }
        _len = len;
        // PORT NOTE: Java keeps the cached hash of the longer string here
        _hashCode = 0;
    }

    /// <summary>
    /// Returns this StringValue's internal character data. The array might be larger than the
    /// string which is currently stored in the StringValue.
    /// </summary>
    public char[] GetCharArray() => _value;

    /// <summary>Gets this StringValue as a string.</summary>
    public string GetValue() => ToString();

    /// <summary>Sets the value of the StringValue to the given string.</summary>
    /// <param name="value">The new string value.</param>
    public void SetValue(string value)
    {
        ArgumentNullException.ThrowIfNull(value);
        SetChars(value);
    }

    /// <summary>Sets the value of the StringValue to the given string.</summary>
    /// <param name="value">The new string value.</param>
    public void SetValue(StringValue value)
    {
        ArgumentNullException.ThrowIfNull(value);
        SetChars(value.AsSpan());
    }

    /// <summary>Sets the value of the StringValue to a substring of the given string.</summary>
    /// <param name="value">The new string value.</param>
    /// <param name="offset">The position to start the substring.</param>
    /// <param name="len">The length of the substring.</param>
    public void SetValue(StringValue value, int offset, int len)
    {
        ArgumentNullException.ThrowIfNull(value);
        // PORT NOTE: Java checks the range against the internal array only, which also contains
        // the rest of an earlier, longer value
        CheckRange(offset, len, value._len);
        SetChars(value._value.AsSpan(offset, len));
    }

    /// <summary>Sets the value of the StringValue to a substring of the given string.</summary>
    /// <param name="value">The new string value.</param>
    /// <param name="offset">The position to start the substring.</param>
    /// <param name="len">The length of the substring.</param>
    public void SetValue(string value, int offset, int len)
    {
        ArgumentNullException.ThrowIfNull(value);
        CheckRange(offset, len, value.Length);
        SetChars(value.AsSpan(offset, len));
    }

    /// <summary>Sets the contents of this string to the given characters.</summary>
    /// <param name="buffer">The characters to read.</param>
    public void SetValue(ReadOnlySpan<char> buffer) => SetChars(buffer);

    /// <summary>Sets the value of the StringValue to a substring of the given value.</summary>
    /// <param name="chars">The new string value (as a character array).</param>
    /// <param name="offset">The position to start the substring.</param>
    /// <param name="len">The length of the substring.</param>
    public void SetValue(char[] chars, int offset, int len)
    {
        ArgumentNullException.ThrowIfNull(chars);
        CheckRange(offset, len, chars.Length);
        SetChars(chars.AsSpan(offset, len));
    }

    /// <summary>
    /// Sets the value of this StringValue, assuming that the binary data is ASCII coded. The n-th
    /// character of the StringValue corresponds directly to the n-th byte in the given array after
    /// the offset.
    /// </summary>
    /// <param name="bytes">The binary character data.</param>
    /// <param name="offset">The offset in the array.</param>
    /// <param name="len">The number of bytes to read from the array.</param>
    public void SetValueAscii(byte[] bytes, int offset, int len)
    {
        ArgumentNullException.ThrowIfNull(bytes);
        CheckRange(offset, len, bytes.Length);
        EnsureSize(len);
        // Latin-1 maps every byte to the character with the same code
        Encoding.Latin1.GetChars(bytes.AsSpan(offset, len), _value);
        _len = len;
        _hashCode = 0;
    }

    // --------------------------------------------------------------------------------------------
    //                                    String Methods
    // --------------------------------------------------------------------------------------------

    /// <summary>Returns a new StringValue that is the substring from the given start index to the
    /// end of the string.</summary>
    /// <param name="start">The beginning index, inclusive.</param>
    /// <returns>The substring.</returns>
    /// <exception cref="IndexOutOfRangeException">Thrown, if the start is negative or larger than
    /// the length.</exception>
    public StringValue Substring(int start) => Substring(start, _len);

    /// <summary>
    /// Returns a new StringValue that is a substring of this string. The substring begins at the
    /// given start index and ends at <c>end - 1</c>.
    ///
    /// <para>As in Java, the second argument is the end of the substring and not its length,
    /// unlike in <see cref="string.Substring(int, int)"/>.</para>
    /// </summary>
    /// <param name="start">The beginning index, inclusive.</param>
    /// <param name="end">The ending index, exclusive.</param>
    /// <returns>The substring.</returns>
    /// <exception cref="IndexOutOfRangeException">Thrown, if the start is negative, or the end is
    /// larger than the length.</exception>
    public StringValue Substring(int start, int end) => new(this, start, end - start);

    /// <summary>Copies the substring from the given start index to the end of this string into the
    /// given target StringValue.</summary>
    /// <param name="target">The StringValue object to copy the substring to.</param>
    /// <param name="start">The beginning index, inclusive.</param>
    /// <exception cref="IndexOutOfRangeException">Thrown, if the start is negative or larger than
    /// the length.</exception>
    public void Substring(StringValue target, int start) => Substring(target, start, _len);

    /// <summary>
    /// Copies a substring of this string into the given target StringValue. The substring begins
    /// at the given start index and ends at <c>end - 1</c>.
    /// </summary>
    /// <param name="target">The StringValue object to copy the substring to.</param>
    /// <param name="start">The beginning index, inclusive.</param>
    /// <param name="end">The ending index, exclusive.</param>
    /// <exception cref="IndexOutOfRangeException">Thrown, if the start is negative, or the end is
    /// larger than the length.</exception>
    public void Substring(StringValue target, int start, int end) =>
        target.SetValue(this, start, end - start);

    /// <summary>Finds the first occurrence of the given string in this StringValue.</summary>
    /// <returns>The position of the first occurrence of the search string in the string value, or
    /// <c>-1</c>, if the string was not found.</returns>
    public int Find(string str) => Find(str, 0);

    /// <inheritdoc cref="Find(string)"/>
    public int Find(StringValue str) => Find(str, 0);

    /// <summary>Finds the first occurrence of the given string in this StringValue. The search
    /// starts at the given position.</summary>
    /// <returns>The position of the first occurrence of the search string in the string value, or
    /// <c>-1</c>, if the string was not found.</returns>
    public int Find(string str, int start)
    {
        ArgumentNullException.ThrowIfNull(str);
        return FindChars(str, start);
    }

    /// <inheritdoc cref="Find(string, int)"/>
    public int Find(StringValue str, int start)
    {
        ArgumentNullException.ThrowIfNull(str);
        return FindChars(str.AsSpan(), start);
    }

    private int FindChars(ReadOnlySpan<char> str, int start)
    {
        if (str.IsEmpty)
        {
            throw new ArgumentException("Cannot find empty string.");
        }
        if (start >= _len)
        {
            return -1;
        }
        CheckRange(start, _len - start, _len);
        int position = _value.AsSpan(start, _len - start).IndexOf(str);
        return position < 0 ? -1 : start + position;
    }

    /// <summary>Checks whether the substring, starting at the specified index, starts with the
    /// given prefix string.</summary>
    /// <param name="prefix">The prefix.</param>
    /// <param name="startIndex">The position to start checking for the prefix.</param>
    /// <returns>True, if this StringValue's substring, starting at position
    /// <paramref name="startIndex"/>, has <paramref name="prefix"/> as its prefix.</returns>
    public bool StartsWith(string prefix, int startIndex)
    {
        ArgumentNullException.ThrowIfNull(prefix);
        return StartsWithChars(prefix, startIndex);
    }

    /// <inheritdoc cref="StartsWith(string, int)"/>
    public bool StartsWith(StringValue prefix, int startIndex)
    {
        ArgumentNullException.ThrowIfNull(prefix);
        return StartsWithChars(prefix.AsSpan(), startIndex);
    }

    /// <summary>Checks whether this StringValue starts with the given prefix string.</summary>
    /// <param name="prefix">The prefix.</param>
    /// <returns>True, if this StringValue has <paramref name="prefix"/> as its prefix.</returns>
    public bool StartsWith(string prefix) => StartsWith(prefix, 0);

    /// <inheritdoc cref="StartsWith(string)"/>
    public bool StartsWith(StringValue prefix) => StartsWith(prefix, 0);

    private bool StartsWithChars(ReadOnlySpan<char> prefix, int startIndex) =>
        startIndex >= 0
        && startIndex <= _len - prefix.Length
        && AsSpan()[startIndex..].StartsWith(prefix);

    // --------------------------------------------------------------------------------------------
    //                                    Append Methods
    // --------------------------------------------------------------------------------------------

    /// <summary>Appends a character to this string.</summary>
    /// <returns>This StringValue.</returns>
    public StringValue Append(char c) => AppendChars(new ReadOnlySpan<char>(in c));

    /// <summary>Appends the given string to this one.</summary>
    /// <returns>This StringValue.</returns>
    public StringValue Append(string csq)
    {
        ArgumentNullException.ThrowIfNull(csq);
        return AppendChars(csq);
    }

    /// <summary>Appends the characters of the given string from <paramref name="start"/>
    /// (inclusive) to <paramref name="end"/> (exclusive).</summary>
    /// <returns>This StringValue.</returns>
    public StringValue Append(string csq, int start, int end)
    {
        ArgumentNullException.ThrowIfNull(csq);
        // PORT NOTE: Java writes the characters to a wrong position if start is not 0
        CheckRange(start, end - start, csq.Length);
        return AppendChars(csq.AsSpan(start, end - start));
    }

    /// <inheritdoc cref="Append(string)"/>
    public StringValue Append(StringValue csq)
    {
        ArgumentNullException.ThrowIfNull(csq);
        return AppendChars(csq.AsSpan());
    }

    /// <inheritdoc cref="Append(string, int, int)"/>
    public StringValue Append(StringValue csq, int start, int end)
    {
        ArgumentNullException.ThrowIfNull(csq);
        // PORT NOTE: Java also takes characters behind the end of csq, see SetValue
        CheckRange(start, end - start, csq._len);
        return AppendChars(csq._value.AsSpan(start, end - start));
    }

    private StringValue AppendChars(ReadOnlySpan<char> chars)
    {
        Grow(_len + chars.Length);
        chars.CopyTo(_value.AsSpan(_len));
        _len += chars.Length;
        // PORT NOTE: Java keeps the cached hash of the shorter string here
        _hashCode = 0;
        return this;
    }

    // --------------------------------------------------------------------------------------------
    //                            Serialization / De-Serialization
    // --------------------------------------------------------------------------------------------

    // Unlike in the static methods below, the length is written without an offset, as a
    // StringValue is never null.

    public void Read(IDataInputView input)
    {
        int len = ReadVarInt(input);
        EnsureSize(len);
        // before reading the characters, which can fail after some of them
        _len = len;
        _hashCode = 0;
        ReadChars(input, _value.AsSpan(0, len));
    }

    public void Write(IDataOutputView output) => Write(_len, AsSpan(), output);

    // --------------------------------------------------------------------------------------------

    public override string ToString() => new(_value, 0, _len);

    /// <summary>Compares the strings by their UTF-16 code units, independent of the
    /// culture.</summary>
    public int CompareTo(StringValue? other) => AsSpan().SequenceCompareTo(other!.AsSpan());

    /// <summary>The hash of Java's <c>String</c>, which is the same in every process.</summary>
    public override int GetHashCode()
    {
        if (_hashCode == 0)
        {
            _hashCode = JavaPrimitives.HashCode(AsSpan());
        }
        return _hashCode;
    }

    public override bool Equals(object? obj) =>
        obj is StringValue other && AsSpan().SequenceEqual(other.AsSpan());

    // --------------------------------------------------------------------------------------------
    //                              Char Sequence Implementation
    // --------------------------------------------------------------------------------------------

    /// <summary>The number of characters in this string.</summary>
    public int Length => _len;

    /// <summary>The character at the given index.</summary>
    public char this[int index] =>
        index >= 0 && index < _len
            ? _value[index]
            : throw new IndexOutOfRangeException($"index: {index} length: {_len}");

    /// <summary>Returns a new StringValue with the characters from <paramref name="start"/>
    /// (inclusive) to <paramref name="end"/> (exclusive).</summary>
    public StringValue SubSequence(int start, int end) => new(this, start, end - start);

    // --------------------------------------------------------------------------------------------
    //                                   Normalized Key
    // --------------------------------------------------------------------------------------------

    public int MaxNormalizedKeyLen => int.MaxValue;

    public void CopyNormalizedKey(MemorySegment memory, int offset, int len) =>
        NormalizedKeyUtil.PutStringNormalizedKey(AsSpan(), memory, offset, len);

    // --------------------------------------------------------------------------------------------

    public int BinaryLength => -1;

    public void CopyTo(StringValue target)
    {
        target.SetChars(AsSpan());
        target._hashCode = _hashCode;
    }

    public StringValue Copy() => new(this);

    public void Copy(IDataInputView source, IDataOutputView target) =>
        CopyChars(CopyVarInt(source, target), source, target);

    // --------------------------------------------------------------------------------------------
    //                                      Utilities
    // --------------------------------------------------------------------------------------------

    private ReadOnlySpan<char> AsSpan() => new(_value, 0, _len);

    private static void CheckRange(int offset, int len, int valueLen)
    {
        if (offset < 0 || len < 0 || offset > valueLen - len)
        {
            throw new IndexOutOfRangeException(
                $"offset: {offset} len: {len} value.len: {valueLen}");
        }
    }

    /// <summary>Replaces the content. The characters may be a part of the current ones.</summary>
    private void SetChars(ReadOnlySpan<char> chars)
    {
        EnsureSize(chars.Length);
        chars.CopyTo(_value);
        _len = chars.Length;
        _hashCode = 0;
    }

    private void EnsureSize(int size)
    {
        if (_value.Length < size)
        {
            _value = new char[size];
        }
    }

    /// <summary>Grows the array and retains the content.</summary>
    private void Grow(int size)
    {
        if (_value.Length < size)
        {
            Array.Resize(ref _value, Math.Max(_value.Length * 3 / 2, size));
        }
    }

    // --------------------------------------------------------------------------------------------
    //                           Static Helpers for String Serialization
    // --------------------------------------------------------------------------------------------

    /// <summary>Reads a string that <see cref="WriteString"/> has written.</summary>
    /// <returns>The string, or null, if a null value was written.</returns>
    public static string? ReadString(IDataInputView input)
    {
        // the length we read is offset by one, because a length of zero indicates a null value
        int len = ReadVarInt(input);
        return len == 0
            ? null
            : string.Create(len - 1, input, static (chars, source) => ReadChars(source, chars));
    }

    /// <summary>Writes the length plus one, so that 0 marks a null value, followed by the
    /// characters. Lengths and characters take one byte per 7 bits.</summary>
    public static void WriteString(string? cs, IDataOutputView output)
    {
        if (cs != null)
        {
            // the length we write is offset by one, because a length of zero indicates a null value
            Write(cs.Length + 1, cs, output);
        }
        else
        {
            output.Write(0);
        }
    }

    /// <summary>Copies a string that <see cref="WriteString"/> has written, without creating
    /// it.</summary>
    public static void CopyString(IDataInputView input, IDataOutputView output) =>
        // note that the length is one larger than the actual length (length 0 is a null string,
        // not a zero length string)
        CopyChars(CopyVarInt(input, output) - 1, input, output);

    // --------------------------------------------------------------------------------------------
    // Lengths and characters are written in groups of 7 bits, the lowest first. The high bit of a
    // byte marks that another one follows.

    private static int ReadVarInt(IDataInputView input)
    {
        int value = input.ReadUnsignedByte();
        if (value >= HighBit)
        {
            int shift = 7;
            int curr;
            value &= 0x7f;
            while ((curr = input.ReadUnsignedByte()) >= HighBit)
            {
                value |= (curr & 0x7f) << shift;
                shift += 7;
            }
            value |= curr << shift;
        }
        return value;
    }

    /// <summary>Reads the characters in blocks. PORT NOTE: Java reads each byte on its own, which its
    /// compiler can optimize better than that of .NET.</summary>
    private static void ReadChars(IDataInputView input, Span<char> target)
    {
        byte[] buffer = TakeBuffer();
        int value = 0;
        int shift = 0;
        while (!target.IsEmpty)
        {
            // each missing character has at least one more byte, also if some of its bytes are already read
            int count = Math.Min(target.Length, buffer.Length);
            input.ReadFully(buffer, 0, count);
            ReadOnlySpan<byte> bytes = buffer.AsSpan(0, count);
            if (shift == 0)
            {
                Ascii.ToUtf16(bytes, target, out int asciiCount);
                bytes = bytes[asciiCount..];
                target = target[asciiCount..];
            }

            foreach (byte b in bytes)
            {
                value |= (b & 0x7f) << shift;
                if (b >= HighBit)
                {
                    shift += 7;
                }
                else
                {
                    target[0] = (char)value;
                    target = target[1..];
                    value = 0;
                    shift = 0;
                }
            }
        }

        s_buffer = buffer;
    }

    /// <summary>Writes the length and the characters in blocks.</summary>
    private static void Write(int length, ReadOnlySpan<char> chars, IDataOutputView output)
    {
        byte[] buffer = TakeBuffer();
        int position = PutVarInt(length, buffer, 0);
        do
        {
            int count = Math.Min(chars.Length, (buffer.Length - MaxBytesOfLength) / MaxBytesOfChar);
            ReadOnlySpan<char> block = chars[..count];
            chars = chars[count..];
            Ascii.FromUtf16(block, buffer.AsSpan(position), out int asciiCount);
            position += asciiCount;
            foreach (char c in block[asciiCount..])
            {
                position = PutVarInt(c, buffer, position);
            }

            output.Write(buffer, 0, position);
            position = 0;
        }
        while (!chars.IsEmpty);

        s_buffer = buffer;
    }

    private static byte[] TakeBuffer()
    {
        byte[] buffer = s_buffer ?? new byte[BufferSize];
        s_buffer = null;
        return buffer;
    }

    /// <summary>Encodes a number.</summary>
    /// <returns>The position after it.</returns>
    private static int PutVarInt(int value, byte[] target, int position)
    {
        while (value >= HighBit)
        {
            target[position++] = (byte)(value | HighBit);
            value >>>= 7;
        }
        target[position++] = (byte)value;
        return position;
    }

    private static int CopyVarInt(IDataInputView input, IDataOutputView output)
    {
        int value = input.ReadUnsignedByte();
        output.WriteByte(value);
        if (value >= HighBit)
        {
            int shift = 7;
            int curr;
            value &= 0x7f;
            while ((curr = input.ReadUnsignedByte()) >= HighBit)
            {
                output.WriteByte(curr);
                value |= (curr & 0x7f) << shift;
                shift += 7;
            }
            output.WriteByte(curr);
            value |= curr << shift;
        }
        return value;
    }

    private static void CopyChars(int count, IDataInputView input, IDataOutputView output)
    {
        for (int i = 0; i < count; i++)
        {
            CopyVarInt(input, output);
        }
    }
}
