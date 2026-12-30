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

using System.Buffers;
using System.Text;
using FlinkNet.Annotations;

namespace FlinkNet.Core.Memory;

/// <summary>Decodes strings that were written by <see cref="IDataOutputView.WriteUTF"/>, in the format of
/// Java's <c>DataOutput.writeUTF</c>.</summary>
[Internal]
public static class ModifiedUtf8
{
    /// <exception cref="IOException">if the bytes are not those of a string</exception>
    public static string Decode(ReadOnlySpan<byte> bytes)
    {
        if (Ascii.IsValid(bytes))
        {
            return Encoding.ASCII.GetString(bytes);
        }

        char[] chars = ArrayPool<char>.Shared.Rent(bytes.Length);
        try
        {
            // The number of chars produced may be less than the number of bytes
            return new string(chars, 0, Decode(bytes, chars));
        }
        finally
        {
            ArrayPool<char>.Shared.Return(chars);
        }
    }

    private static int Decode(ReadOnlySpan<byte> bytes, Span<char> chars)
    {
        int count = 0;
        int charCount = 0;
        while (count < bytes.Length)
        {
            int c = bytes[count];
            int char2;
            int char3;
            switch (c >> 4)
            {
                case <= 7:
                    /* 0xxxxxxx */
                    count++;
                    chars[charCount++] = (char)c;
                    break;
                case 12:
                case 13:
                    /* 110x xxxx 10xx xxxx */
                    count += 2;
                    if (count > bytes.Length)
                    {
                        throw new IOException("malformed input: partial character at end");
                    }
                    char2 = bytes[count - 1];
                    if ((char2 & 0xC0) != 0x80)
                    {
                        throw new IOException("malformed input around byte " + count);
                    }
                    chars[charCount++] = (char)(((c & 0x1F) << 6) | (char2 & 0x3F));
                    break;
                case 14:
                    /* 1110 xxxx 10xx xxxx 10xx xxxx */
                    count += 3;
                    if (count > bytes.Length)
                    {
                        throw new IOException("malformed input: partial character at end");
                    }
                    char2 = bytes[count - 2];
                    char3 = bytes[count - 1];
                    if ((char2 & 0xC0) != 0x80 || (char3 & 0xC0) != 0x80)
                    {
                        throw new IOException("malformed input around byte " + (count - 1));
                    }
                    chars[charCount++] =
                        (char)(((c & 0x0F) << 12) | ((char2 & 0x3F) << 6) | (char3 & 0x3F));
                    break;
                default:
                    /* 10xx xxxx, 1111 xxxx */
                    throw new IOException("malformed input around byte " + count);
            }
        }

        return charCount;
    }
}
