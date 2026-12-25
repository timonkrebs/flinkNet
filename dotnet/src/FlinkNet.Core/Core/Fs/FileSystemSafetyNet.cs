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

namespace FlinkNet.Core.Fs;

/// <summary>
/// The FileSystemSafetyNet can be used to guard a thread against <see cref="FileSystem"/> stream resource
/// leaks. When activated for a thread, it tracks all streams that are opened by FileSystems that the
/// thread obtains. The safety net has a global cleanup hook that will close all streams that were not
/// properly closed.
///
/// <para>The main thread of each Flink task, as well as the checkpointing thread are automatically guarded
/// by this safety net.</para>
///
/// <para><b>Important:</b> This safety net works only for streams created by Flink's FileSystem
/// abstraction, i.e., for <c>FileSystem</c> instances obtained via <see cref="FileSystem.Get(Path)"/> or
/// through <see cref="Path.GetFileSystem()"/>. It does not close the streams of an
/// <see cref="IRecoverableWriter"/>.</para>
///
/// <para><b>Important:</b> When a guarded thread obtains a <c>FileSystem</c> or a stream and passes them to
/// another thread, the safety net will close those resources once the former thread finishes.</para>
///
/// <para>The safety net can be used as follows:</para>
///
/// <code>
/// void RunGuardedThread()
/// {
///     FileSystemSafetyNet.InitializeSafetyNetForThread();
///     try
///     {
///         // do some heavy stuff where you are unsure whether it closes all streams
///         // like some untrusted user code or library code
///     }
///     finally
///     {
///         FileSystemSafetyNet.CloseSafetyNetAndGuardedResourcesForThread();
///     }
/// }
/// </code>
///
/// <para>PORT NOTE: in .NET, the code after an <c>await</c> often runs on another thread. The safety net
/// therefore follows the execution context, see <see cref="AsyncLocal{T}"/>. This way, it also guards the
/// threads and tasks that the guarded code starts, until it is closed. In an async method, the safety net
/// has to be activated by the method itself, and not by another async method that it calls.</para>
/// </summary>
[Internal]
public static class FileSystemSafetyNet
{
    private static readonly AsyncLocal<SafetyNet?> Current = new();

    // ------------------------------------------------------------------------
    //  Activating / Deactivating
    // ------------------------------------------------------------------------

    /// <summary>
    /// Activates the safety net for a thread. <see cref="FileSystem"/> instances obtained by the thread that
    /// called this method will be guarded, meaning that their created streams are tracked and can be closed
    /// via the safety net closing hook.
    ///
    /// <para>This method should be called at the beginning of a thread that should be guarded.</para>
    ///
    /// <para>PORT NOTE: Java throws an exception if the thread already has a safety net. Here, a thread can
    /// have that of the thread that has started it. It is active again when the new one is closed.</para>
    /// </summary>
    [Internal]
    public static void InitializeSafetyNetForThread() =>
        Current.Value = new SafetyNet(new SafetyNetCloseableRegistry(), GetActive());

    /// <summary>
    /// Closes the safety net for a thread. This closes all remaining unclosed streams that were opened by
    /// safety-net-guarded file systems. After this method was called, no streams can be opened any more from
    /// any FileSystem instance that was obtained while the thread was guarded by the safety net.
    ///
    /// <para>This method should be called at the very end of a guarded thread.</para>
    /// </summary>
    [Internal]
    public static void CloseSafetyNetAndGuardedResourcesForThread()
    {
        if (Current.Value is { } safetyNet)
        {
            Current.Value = safetyNet.Outer;
            safetyNet.Registry.Dispose();
        }
    }

    // ------------------------------------------------------------------------
    //  Utilities
    // ------------------------------------------------------------------------

    internal static FileSystem WrapWithSafetyNetWhenActivated(FileSystem fs) =>
        GetActive() is { } safetyNet ? new SafetyNetWrapperFileSystem(fs, safetyNet.Registry) : fs;

    /// <summary>Returns the innermost safety net that is still open. If a guarded thread has started another
    /// one, that can still run when the safety net of the first one is closed.</summary>
    private static SafetyNet? GetActive()
    {
        SafetyNet? safetyNet = Current.Value;
        while (safetyNet is { Registry.IsClosed: true })
        {
            safetyNet = safetyNet.Outer;
        }
        return safetyNet;
    }

    private sealed record SafetyNet(SafetyNetCloseableRegistry Registry, SafetyNet? Outer);
}
