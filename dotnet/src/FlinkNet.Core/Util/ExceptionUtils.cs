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

namespace FlinkNet.Util;

/// <summary>
/// A collection of utility functions for dealing with exceptions and exception workflows.
///
/// <para>PORT NOTE: only has what the port needs, since many of Java's functions deal with checked
/// exceptions, or with the stack traces of serialized ones.</para>
/// </summary>
internal static class ExceptionUtils
{
    /// <summary>Checks whether an exception or one of its causes has a specific type.</summary>
    /// <returns>the first exception of this type, or null if there is none</returns>
    public static T? FindException<T>(Exception? exception)
        where T : Exception
    {
        for (; exception is not null; exception = exception.InnerException)
        {
            if (exception is T found)
            {
                return found;
            }
        }
        return null;
    }
}
