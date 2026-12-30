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

using FlinkNet.Core.Io;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;

namespace FlinkNet.Runtime.Io.Network.Api.Reader;

/// <summary>Implementation of the record-oriented reader for mutable record types.</summary>
/// <typeparam name="T">The type of the record that is read.</typeparam>
public class MutableRecordReader<T> : AbstractRecordReader<T>, IMutableReader<T>
    where T : IIOReadableWritable
{
    /// <summary>Creates a new MutableRecordReader that de-serializes records from the given input gate and
    /// can spill partial records to disk, if they grow large.</summary>
    /// <param name="inputGate">The input gate to read from.</param>
    /// <param name="tmpDirectories">The temp directories. Used for spilling if the reader concurrently
    /// reconstructs multiple large records.</param>
    public MutableRecordReader(InputGate inputGate, string[] tmpDirectories)
        : base(inputGate, tmpDirectories)
    {
    }

    public bool Next(T target) => GetNextRecord(target);
}
