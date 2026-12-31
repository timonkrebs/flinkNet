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

/// <summary>Base class for typed IDs that are internally represented by a string. This class is not intended
/// for direct use, but should be subclassed for type-safety.</summary>
public class StringBasedID
{
    /// <summary>Protected constructor to enforce that subclassing.</summary>
    protected StringBasedID(string keyString)
    {
        ArgumentNullException.ThrowIfNull(keyString);
        KeyString = keyString;
    }

    /// <summary>Uses a String as internal representation.</summary>
    public string KeyString { get; }

    public override bool Equals(object? obj) =>
        obj is StringBasedID that && GetType() == that.GetType() && KeyString == that.KeyString;

    public override int GetHashCode() => KeyString.GetHashCode();

    public override string ToString() => KeyString;
}
