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

namespace FlinkNet.Streaming.Runtime.Tasks;

/// <summary>An exception that is thrown by the stream vertices when encountering an illegal
/// condition.</summary>
[Internal]
public class StreamTaskException : FlinkRuntimeException
{
    /// <summary>Creates an exception with the given message and no cause.</summary>
    /// <param name="message">The message for the exception.</param>
    public StreamTaskException(string message)
        : base(message)
    {
    }

    /// <summary>Creates an exception with the given message and cause.</summary>
    /// <param name="message">The message for the exception.</param>
    /// <param name="cause">The exception that caused this exception.</param>
    public StreamTaskException(string message, Exception cause)
        : base(message, cause)
    {
    }
}
