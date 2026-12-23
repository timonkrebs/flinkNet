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

namespace FlinkNet.Tests.TestUtils.Migration;

/// <summary>Replaces names in serialized data, as if it was written by another version of the
/// classes.</summary>
internal static class BinaryReplacement
{
    /// <summary>Replaces all occurrences of a text with another one of the same length.</summary>
    /// <returns>The number of occurrences.</returns>
    public static int Replace(byte[] data, string oldText, string newText)
    {
        byte[] oldBytes = Encoding.UTF8.GetBytes(oldText);
        byte[] newBytes = Encoding.UTF8.GetBytes(newText);
        if (oldBytes.Length != newBytes.Length)
        {
            throw new ArgumentException("The names must have the same length, which is part of the data.");
        }

        int count = 0;
        for (int offset = 0; ; offset += oldBytes.Length)
        {
            int position = data.AsSpan(offset).IndexOf(oldBytes);
            if (position < 0)
            {
                return count;
            }
            offset += position;
            newBytes.CopyTo(data, offset);
            count++;
        }
    }
}
