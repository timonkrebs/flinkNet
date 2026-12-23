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

namespace FlinkNet.Types;

/// <summary>
/// An exception specifying that a required key field was not set in a record, i.e. was <c>null</c>.
/// </summary>
[Public]
public class NullKeyFieldException : Exception
{
    /// <summary>
    /// Constructs a <see cref="NullKeyFieldException"/> with <c>null</c> as its error detail
    /// message.
    /// </summary>
    public NullKeyFieldException()
    {
        FieldNumber = -1;
    }

    /// <summary>
    /// Constructs a <see cref="NullKeyFieldException"/> with a default message, referring to the
    /// field number given in the <see cref="NullFieldException"/>.
    /// </summary>
    /// <remarks>PORT NOTE: Java's documentation promises the default message as well, but its
    /// exception has none.</remarks>
    /// <param name="nullFieldException">The base exception.</param>
    public NullKeyFieldException(NullFieldException nullFieldException)
        : this(nullFieldException.FieldPos)
    {
    }

    /// <summary>
    /// Constructs a <see cref="NullKeyFieldException"/> with the specified detail message.
    /// </summary>
    /// <param name="message">The detail message.</param>
    public NullKeyFieldException(string message)
        : base(message)
    {
        FieldNumber = -1;
    }

    /// <summary>
    /// Constructs a <see cref="NullKeyFieldException"/> with a default message, referring to the
    /// given field number as the null key field.
    /// </summary>
    /// <param name="fieldNumber">The index of the field that was null, but expected to hold a
    /// key.</param>
    public NullKeyFieldException(int fieldNumber)
        : base($"Field {fieldNumber} is null, but expected to hold a key.")
    {
        FieldNumber = fieldNumber;
    }

    /// <summary>
    /// Gets the index of the field that was null, but expected to hold a key, or -1 if unknown.
    /// </summary>
    public int FieldNumber { get; }
}
