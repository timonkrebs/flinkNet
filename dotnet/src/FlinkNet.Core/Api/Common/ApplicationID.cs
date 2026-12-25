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
using FlinkNet.Util;

namespace FlinkNet.Api.Common;

/// <summary>
/// Unique (at least statistically unique) identifier for a Flink Application.
///
/// <para>PORT NOTE: Java's <c>fromByteBuffer</c> is left out. Flink does not use it, and .NET has no
/// <c>ByteBuffer</c>.</para>
/// </summary>
[PublicEvolving]
public sealed class ApplicationID : AbstractID
{
    /// <summary>Creates a new (statistically) random ApplicationID.</summary>
    public ApplicationID()
    {
    }

    /// <summary>Creates a new ApplicationID, using the given lower and upper parts.</summary>
    /// <param name="lowerPart">The lower 8 bytes of the ID.</param>
    /// <param name="upperPart">The upper 8 bytes of the ID.</param>
    public ApplicationID(long lowerPart, long upperPart)
        : base(lowerPart, upperPart)
    {
    }

    /// <summary>
    /// Creates a new ApplicationID from the given byte sequence. The byte sequence must be exactly 16 bytes
    /// long. The first eight bytes make up the lower part of the ID, while the next 8 bytes make up the upper
    /// part of the ID.
    /// </summary>
    /// <param name="bytes">The byte sequence.</param>
    public ApplicationID(byte[] bytes)
        : base(bytes)
    {
    }

    // ------------------------------------------------------------------------
    //  Static factory methods
    // ------------------------------------------------------------------------

    /// <summary>Creates a new (statistically) random ApplicationID.</summary>
    /// <returns>A new random ApplicationID.</returns>
    public static ApplicationID Generate() => new();

    /// <summary>
    /// Creates a new ApplicationID from the given byte sequence. The byte sequence must be exactly 16 bytes
    /// long. The first eight bytes make up the lower part of the ID, while the next 8 bytes make up the upper
    /// part of the ID.
    /// </summary>
    /// <param name="bytes">The byte sequence.</param>
    /// <returns>A new ApplicationID corresponding to the ID encoded in the bytes.</returns>
    public static ApplicationID FromByteArray(byte[] bytes) => new(bytes);

    /// <summary>Parses an ApplicationID from the given string.</summary>
    /// <param name="hexString">string representation of an ApplicationID</param>
    /// <returns>Parsed ApplicationID</returns>
    /// <exception cref="ArgumentException">if the ApplicationID could not be parsed from the given
    /// string</exception>
    public static ApplicationID FromHexString(string hexString)
    {
        try
        {
            return new ApplicationID(StringUtils.HexStringToByte(hexString));
        }
        catch (Exception e)
        {
            throw new ArgumentException(
                "Cannot parse ApplicationID from \"" + hexString + "\". The expected format is "
                    + "[0-9a-fA-F]{32}, e.g. fd72014d4c864993a2e5a9287b4a9c5d.",
                e);
        }
    }
}
