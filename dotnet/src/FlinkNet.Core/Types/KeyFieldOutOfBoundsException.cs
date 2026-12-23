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
/// An exception specifying that a key field was accessed that the record does not have.
/// </summary>
[Public]
public class KeyFieldOutOfBoundsException : Exception
{
    /// <summary>
    /// Constructs a <see cref="KeyFieldOutOfBoundsException"/> with <c>null</c> as its error
    /// detail message.
    /// </summary>
    public KeyFieldOutOfBoundsException()
    {
        FieldNumber = -1;
    }

    /// <summary>
    /// Constructs a <see cref="KeyFieldOutOfBoundsException"/> with the specified detail message.
    /// </summary>
    /// <param name="message">The detail message.</param>
    public KeyFieldOutOfBoundsException(string message)
        : base(message)
    {
        FieldNumber = -1;
    }

    /// <summary>
    /// Constructs a <see cref="KeyFieldOutOfBoundsException"/> with a default message, referring
    /// to the given field number as the missing key field.
    /// </summary>
    /// <param name="fieldNumber">The index of the field that was expected to hold a key.</param>
    public KeyFieldOutOfBoundsException(int fieldNumber)
        : base(DefaultMessage(fieldNumber))
    {
        FieldNumber = fieldNumber;
    }

    /// <summary>
    /// Constructs a <see cref="KeyFieldOutOfBoundsException"/> with a default message, referring
    /// to the given field number as the missing key field and a cause.
    /// </summary>
    /// <param name="fieldNumber">The index of the field that was expected to hold a key.</param>
    /// <param name="parent">The root cause of the error.</param>
    public KeyFieldOutOfBoundsException(int fieldNumber, Exception parent)
        : base(DefaultMessage(fieldNumber), parent)
    {
        FieldNumber = fieldNumber;
    }

    /// <summary>
    /// Gets the index of the field that was expected to hold a key, or -1 if unknown.
    /// </summary>
    public int FieldNumber { get; }

    private static string DefaultMessage(int fieldNumber) =>
        $"Field {fieldNumber} is accessed for a key, but out of bounds in the record.";
}
