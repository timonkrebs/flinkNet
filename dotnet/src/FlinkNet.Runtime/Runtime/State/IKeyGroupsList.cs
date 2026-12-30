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

/// <summary>This interface offers ordered random read access to multiple key group ids.</summary>
public interface IKeyGroupsList : IEnumerable<int>
{
    /// <summary>Returns the number of key group ids in the list.</summary>
    int NumberOfKeyGroups { get; }

    /// <summary>
    /// Returns the id of the keygroup at the given index, where index in interval
    /// [0, <see cref="NumberOfKeyGroups"/>[.
    /// </summary>
    /// <param name="idx">the index into the list</param>
    /// <returns>key group id at the given index</returns>
    int GetKeyGroupId(int idx);

    /// <summary>Returns true, if the given key group id is contained in the list, otherwise false.</summary>
    bool Contains(int keyGroupId);
}
