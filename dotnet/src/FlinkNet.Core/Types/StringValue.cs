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
using FlinkNet.Core.Memory;

namespace FlinkNet.Types;

/// <summary>
/// Static helpers for Flink's variable-length string wire format: the length plus one is written
/// as a 7-bit varint (so length 0 marks a null string), followed by each char as a 1-3 byte
/// varint.
///
/// <para>PORT NOTE: in Java these are static members of the mutable <c>StringValue</c> record
/// type; the Value class itself is deferred to the types increment.</para>
/// </summary>
[Public]
public static class StringValue
{
    private const int HighBit = 0x1 << 7;

    public static string? ReadString(IDataInputView input)
    {
        // the length we read is offset by one, because a length of zero indicates a null value
        int len = ReadVarInt(input);
        return len == 0
            ? null
            : string.Create(len - 1, input, static (chars, source) => ReadChars(source, chars));
    }

    public static void WriteString(string? cs, IDataOutputView output)
    {
        if (cs != null)
        {
            // the length we write is offset by one, because a length of zero indicates a null value
            WriteVarInt(cs.Length + 1, output);
            WriteChars(cs, output);
        }
        else
        {
            output.Write(0);
        }
    }

    public static void CopyString(IDataInputView input, IDataOutputView output) =>
        // note that the length is one larger than the actual length (length 0 is a null string,
        // not a zero length string)
        CopyChars(CopyVarInt(input, output) - 1, input, output);

    // --------------------------------------------------------------------------------------------
    //  Lengths and chars are written in groups of 7 bits, the lowest first. The high bit of a byte
    //  marks that another one follows.
    // --------------------------------------------------------------------------------------------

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

    private static void ReadChars(IDataInputView input, Span<char> target)
    {
        for (int i = 0; i < target.Length; i++)
        {
            target[i] = (char)ReadVarInt(input);
        }
    }

    private static void WriteVarInt(int value, IDataOutputView output)
    {
        while (value >= HighBit)
        {
            output.Write(value | HighBit);
            value >>>= 7;
        }
        output.Write(value);
    }

    private static void WriteChars(ReadOnlySpan<char> chars, IDataOutputView output)
    {
        foreach (char c in chars)
        {
            WriteVarInt(c, output);
        }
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
