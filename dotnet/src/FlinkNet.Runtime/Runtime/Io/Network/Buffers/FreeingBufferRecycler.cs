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

using FlinkNet.Core.Memory;

namespace FlinkNet.Runtime.Io.Network.Buffers;

/// <summary>A simple buffer recycler that frees the memory segments.</summary>
public sealed class FreeingBufferRecycler : IBufferRecycler
{
    public static readonly IBufferRecycler Instance = new FreeingBufferRecycler();

    private FreeingBufferRecycler()
    {
    }

    /// <summary>Frees the given memory segment.</summary>
    /// <param name="memorySegment">The memory segment to be recycled.</param>
    public void Recycle(MemorySegment memorySegment) => memorySegment.Free();
}
