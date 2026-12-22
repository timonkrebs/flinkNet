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

namespace FlinkNet.Api.Common;

/// <summary>
/// An exception thrown to indicate that the composed program is invalid. Examples of invalid
/// programs are operations where crucial parameters are omitted, or functions where the input
/// type and the type signature do not match.
///
/// <para>PORT NOTE: shares its name with <see cref="System.InvalidProgramException"/>, which
/// reports invalid IL and is unrelated.</para>
/// </summary>
[Public]
public class InvalidProgramException : Exception
{
    /// <summary>Creates a new exception with no message.</summary>
    public InvalidProgramException()
    {
    }

    /// <summary>Creates a new exception with the given message.</summary>
    /// <param name="message">The exception message.</param>
    public InvalidProgramException(string message)
        : base(message)
    {
    }

    /// <summary>Creates a new exception with the given message and cause.</summary>
    /// <param name="message">The exception message.</param>
    /// <param name="cause">The exception cause.</param>
    public InvalidProgramException(string message, Exception cause)
        : base(message, cause)
    {
    }
}
