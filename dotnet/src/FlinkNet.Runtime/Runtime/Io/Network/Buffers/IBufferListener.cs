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

namespace FlinkNet.Runtime.Io.Network.Buffers;

/// <summary>Interface of the availability of buffers. Listeners can opt for a one-time only notification or
/// to be notified repeatedly.</summary>
public interface IBufferListener
{
    /// <summary>
    /// Notification callback if a buffer is recycled and becomes available in buffer pool.
    ///
    /// <para>Note: 1) Responsibility on recycling the given buffer is transferred to this implementation,
    /// including any errors that lead to exceptions being thrown! 2) The listener must register itself again
    /// if it needs still need more buffers.</para>
    ///
    /// <para><b>BEWARE:</b> since this may be called from outside the thread that relies on the listener's
    /// logic, any exception that occurs with this handler should be forwarded to the responsible thread for
    /// handling and otherwise ignored in the processing of this method. The buffer pool forwards any
    /// exception from here upwards to a potentially unrelated call stack!</para>
    /// </summary>
    /// <param name="buffer">buffer that becomes available in buffer pool.</param>
    /// <returns>true if the buffer is accepted by the listener.</returns>
    bool NotifyBufferAvailable(IBuffer buffer);

    /// <summary>Notification callback if the buffer provider is destroyed.</summary>
    void NotifyBufferDestroyed();
}
