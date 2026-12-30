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
using FlinkNet.Runtime.Execution;

namespace FlinkNet.Runtime.Io.Network.Buffers;

/// <summary>
/// A buffer provider to request buffers from in a synchronous or asynchronous fashion.
///
/// <para>The data producing side (result partition writers) request buffers in a synchronous fashion, whereas
/// the input side requests asynchronously.</para>
///
/// <para>All requests fail with a <see cref="CancelTaskException"/> if the buffer provider has been
/// destroyed.</para>
/// </summary>
public interface IBufferProvider : IAvailabilityProvider
{
    /// <summary>Returns a <see cref="IBuffer"/> instance from the buffer provider, if one is
    /// available.</summary>
    /// <returns>null if no buffer is available</returns>
    IBuffer? RequestBuffer();

    /// <summary>Returns a <see cref="BufferBuilder"/> instance from the buffer provider. This equals to
    /// <see cref="RequestBufferBuilder(int)"/> with unknown target channel.</summary>
    /// <returns>null if no buffer is available</returns>
    BufferBuilder? RequestBufferBuilder();

    /// <summary>Returns a <see cref="BufferBuilder"/> instance from the buffer provider.</summary>
    /// <param name="targetChannel">to which the request will be accounted to.</param>
    /// <returns>null if no buffer is available</returns>
    BufferBuilder? RequestBufferBuilder(int targetChannel);

    /// <summary>
    /// Returns a <see cref="BufferBuilder"/> instance from the buffer provider. This equals to
    /// <see cref="RequestBufferBuilderBlocking(int)"/> with unknown target channel.
    ///
    /// <para>If there is no buffer available, the call will block until one becomes available again or the
    /// buffer provider has been destroyed.</para>
    /// </summary>
    /// <exception cref="ThreadInterruptedException">if the thread is interrupted while it waits</exception>
    BufferBuilder RequestBufferBuilderBlocking();

    /// <summary>
    /// Returns a <see cref="BufferBuilder"/> instance from the buffer provider.
    ///
    /// <para>If there is no buffer available, the call will block until one becomes available again or the
    /// buffer provider has been destroyed.</para>
    /// </summary>
    /// <param name="targetChannel">to which the request will be accounted to.</param>
    /// <exception cref="ThreadInterruptedException">if the thread is interrupted while it waits</exception>
    BufferBuilder RequestBufferBuilderBlocking(int targetChannel);

    /// <summary>
    /// Adds a buffer availability listener to the buffer provider.
    ///
    /// <para>The operation fails with return value <c>false</c>, when there is a buffer available or the
    /// buffer provider has been destroyed.</para>
    /// </summary>
    bool AddBufferListener(IBufferListener listener);

    /// <summary>Returns whether the buffer provider has been destroyed.</summary>
    bool IsDestroyed { get; }

    /// <summary>Returns a <see cref="MemorySegment"/> instance from the buffer provider.</summary>
    /// <returns>null if no memory segment is available</returns>
    MemorySegment? RequestMemorySegment();

    /// <summary>
    /// Returns a <see cref="MemorySegment"/> instance from the buffer provider.
    ///
    /// <para>If there is no memory segment available, the call will block until one becomes available again
    /// or the buffer provider has been destroyed.</para>
    /// </summary>
    /// <exception cref="ThreadInterruptedException">if the thread is interrupted while it waits</exception>
    MemorySegment RequestMemorySegmentBlocking();
}
