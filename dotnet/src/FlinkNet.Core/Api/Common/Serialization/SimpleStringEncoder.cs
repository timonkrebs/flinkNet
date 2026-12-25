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
using FlinkNet.Util;

namespace FlinkNet.Api.Common.Serialization;

/// <summary>
/// A simple <see cref="IEncoder{TIn}"/> that uses the text of the input elements and writes them to the
/// output bucket file separated by newline. The text is the one of Java's <c>toString()</c>, so it does not
/// depend on the culture.
/// </summary>
/// <typeparam name="TIn">The type of the elements that are being written by the sink.</typeparam>
[PublicEvolving]
public class SimpleStringEncoder<TIn> : IEncoder<TIn>
{
    private readonly Encoding _encoding;

    /// <summary>Creates a new encoder that uses "UTF-8" to convert strings to bytes.</summary>
    public SimpleStringEncoder()
        : this(SimpleStringSchema.CreateUtf8())
    {
    }

    /// <summary>
    /// Creates a new encoder that uses the given encoding to convert strings to bytes.
    ///
    /// <para>PORT NOTE: Java takes the name of the charset, since a <c>Charset</c> is not
    /// <c>Serializable</c>. Some names mean something else in .NET, such as UTF-16.</para>
    /// </summary>
    /// <param name="encoding">The encoding to be used.</param>
    public SimpleStringEncoder(Encoding encoding)
    {
        ArgumentNullException.ThrowIfNull(encoding);
        _encoding = encoding;
    }

    /// <inheritdoc/>
    public virtual void Encode(TIn element, Stream stream)
    {
        ArgumentNullException.ThrowIfNull(element);
        // PORT NOTE: Java writes the newline as a single byte in every charset, so that nobody can read a
        // file in UTF-16.
        stream.Write(_encoding.GetBytes(JavaPrimitives.DeepToString(element) + '\n'));
    }
}
