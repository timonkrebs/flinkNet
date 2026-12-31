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

namespace FlinkNet.Runtime.State.Heap;

/// <summary>Interface for objects that can be managed by a <see cref="HeapPriorityQueue{T}"/>. Such an object
/// can only be contained in at most one <see cref="HeapPriorityQueue{T}"/> at a time.</summary>
[Internal]
public interface IHeapPriorityQueueElement
{
    /// <summary>The index that indicates that a <see cref="IHeapPriorityQueueElement"/> object is not
    /// contained in and managed by any <see cref="HeapPriorityQueue{T}"/>. We do not strictly enforce that
    /// internal indexes must be reset to this value when elements are removed from a
    /// <see cref="HeapPriorityQueue{T}"/>.</summary>
    const int NotContained = int.MinValue;

    /// <summary>The current index of this object in the internal array of <see cref="HeapPriorityQueue{T}"/>,
    /// which should only be set by the owning <see cref="HeapPriorityQueue{T}"/>.</summary>
    int InternalIndex { get; set; }
}
