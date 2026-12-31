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

namespace FlinkNet.Runtime.State;

/// <summary>This class provides access to an input stream that contains state data for one key group and the
/// key group id.</summary>
[PublicEvolving]
public class KeyGroupStatePartitionStreamProvider : StatePartitionStreamProvider
{
    public KeyGroupStatePartitionStreamProvider(IOException creationException, int keyGroupId)
        : base(creationException)
    {
        KeyGroupId = keyGroupId;
    }

    public KeyGroupStatePartitionStreamProvider(Stream stream, int keyGroupId)
        : base(stream)
    {
        KeyGroupId = keyGroupId;
    }

    /// <summary>Key group that corresponds to the data in the provided stream</summary>
    public int KeyGroupId { get; }
}
