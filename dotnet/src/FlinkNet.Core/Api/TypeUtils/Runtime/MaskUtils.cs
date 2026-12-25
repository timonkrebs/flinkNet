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

namespace FlinkNet.Api.TypeUtils.Runtime;

/// <summary>
/// Utilities for reading and writing binary masks: eight booleans per byte, the first one in the highest
/// bit.
///
/// <para>PORT NOTE: the masks are spans instead of arrays, so Java's overloads with a length are not
/// needed.</para>
/// </summary>
[Internal]
public static class MaskUtils
{
    /// <summary>The length up to which a mask should be put on the stack.</summary>
    internal const int MaxLengthOnStack = 256;

    public static void WriteMask(ReadOnlySpan<bool> mask, IDataOutputView target)
    {
        for (int start = 0; start < mask.Length; start += 8)
        {
            ReadOnlySpan<bool> bits = mask[start..];
            int b = 0;
            for (int i = 0; i < Math.Min(8, bits.Length); i++)
            {
                if (bits[i])
                {
                    b |= 0x80 >> i;
                }
            }
            target.WriteByte(b);
        }
    }

    public static void ReadIntoMask(IDataInputView source, Span<bool> mask)
    {
        for (int start = 0; start < mask.Length; start += 8)
        {
            SplitByte(source.ReadUnsignedByte(), mask[start..]);
        }
    }

    public static void ReadIntoAndCopyMask(IDataInputView source, IDataOutputView target, Span<bool> mask)
    {
        for (int start = 0; start < mask.Length; start += 8)
        {
            int b = source.ReadUnsignedByte();
            target.WriteByte(b);
            SplitByte(b, mask[start..]);
        }
    }

    private static void SplitByte(int b, Span<bool> bits)
    {
        for (int i = 0; i < Math.Min(8, bits.Length); i++)
        {
            bits[i] = (b & (0x80 >> i)) != 0;
        }
    }
}
