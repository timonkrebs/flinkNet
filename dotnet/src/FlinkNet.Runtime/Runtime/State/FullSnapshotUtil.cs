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

namespace FlinkNet.Runtime.State;

/// <summary>Utility methods and constants around creating and restoring full snapshots using
/// <see cref="FullSnapshotAsyncWriter{TKey}"/>.</summary>
public static class FullSnapshotUtil
{
    public const int FirstBitInByteMask = 0x80;

    public const int EndOfKeyGroupMark = 0xFFFF;

    public static void SetMetaDataFollowsFlagInKey(byte[] key) => key[0] |= FirstBitInByteMask;

    public static void ClearMetaDataFollowsFlag(byte[] key) => key[0] &= FirstBitInByteMask ^ 0xFF;

    public static bool HasMetaDataFollowsFlag(byte[] key) => (key[0] & FirstBitInByteMask) != 0;
}
