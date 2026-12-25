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

namespace FlinkNet.Runtime.Rpc;

/// <summary>These RPC utilities contain helper methods around RPC use.</summary>
public static class RpcServiceUtils
{
    private static long s_nextNameOffset = -1;

    /// <summary>
    /// Creates a random name of the form prefix_X, where X is an increasing number.
    /// </summary>
    /// <param name="prefix">Prefix string to prepend to the monotonically increasing name offset
    /// number</param>
    /// <returns>A random name of the form prefix_X where X is an increasing number</returns>
    public static string CreateRandomName(string prefix)
    {
        ArgumentNullException.ThrowIfNull(prefix);
        return FormattableString.Invariant($"{prefix}_{Interlocked.Increment(ref s_nextNameOffset)}");
    }

    /// <summary>
    /// Creates a wildcard name symmetric to <see cref="CreateRandomName"/>. An address with this name leads
    /// to a running endpoint whose name starts with the prefix.
    /// </summary>
    /// <param name="prefix">prefix of the wildcard name</param>
    /// <returns>wildcard name starting with the prefix</returns>
    public static string CreateWildcardName(string prefix) => prefix + "_*";
}
