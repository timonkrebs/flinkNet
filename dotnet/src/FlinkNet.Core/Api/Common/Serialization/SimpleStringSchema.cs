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
using FlinkNet.Api.Common.TypeInfo;

namespace FlinkNet.Api.Common.Serialization;

/// <summary>
/// Very simple serialization schema for strings.
///
/// <para>By default, the serializer uses "UTF-8" for string/byte conversion.</para>
/// </summary>
[PublicEvolving]
public class SimpleStringSchema : AbstractDeserializationSchema<string>, ISerializationSchema<string>
{
    /// <summary>Creates a new SimpleStringSchema that uses "UTF-8" as the encoding.</summary>
    public SimpleStringSchema()
        : this(CreateUtf8())
    {
    }

    /// <summary>
    /// Creates a new SimpleStringSchema that uses the given encoding to convert between strings and bytes.
    ///
    /// <para>PORT NOTE: Java replaces a character that the charset does not have with a question mark, and
    /// invalid bytes with U+FFFD. In .NET, the encoding determines this
    /// (<see cref="System.Text.Encoding.EncoderFallback"/>,
    /// <see cref="System.Text.Encoding.DecoderFallback"/>).</para>
    /// </summary>
    /// <param name="encoding">The encoding to use to convert between strings and bytes.</param>
    public SimpleStringSchema(Encoding encoding)
        : base(BasicTypeInfo.StringTypeInfo)
    {
        ArgumentNullException.ThrowIfNull(encoding);
        Encoding = encoding;
    }

    /// <summary>The encoding used by this schema for serialization.</summary>
    public Encoding Encoding { get; }

    /// <inheritdoc/>
    public override string Deserialize(byte[] message) => Encoding.GetString(message);

    /// <inheritdoc/>
    [PublicEvolving]
    public virtual void Open(SerializationSchema.IInitializationContext context)
    {
    }

    /// <inheritdoc/>
    public virtual byte[] Serialize(string element) => Encoding.GetBytes(element);

    // As in Java, one half of a surrogate pair without the other half is written as '?'. Encoding.UTF8
    // writes U+FFFD instead.
    // PORT NOTE: if a message contains such a half as three bytes (which is not valid UTF-8), Java reads it
    // as one U+FFFD, and .NET as three.
    internal static Encoding CreateUtf8() => Encoding.GetEncoding(
        "utf-8", new EncoderReplacementFallback("?"), new DecoderReplacementFallback("\uFFFD"));
}
