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
/// An output stream to a file system that can be recovered at well defined points. The stream initially
/// writes to hidden files or temp files and only creates the target file once it is closed and "committed".
/// </summary>
[PublicEvolving]
public abstract class RecoverableFsDataOutputStream : FSDataOutputStream
{
    /// <summary>
    /// Ensures all data so far is persistent (similar to <see cref="FSDataOutputStream.Sync"/>) and returns a
    /// handle to recover the stream at the current position.
    /// </summary>
    public abstract IRecoverableWriter.IResumeRecoverable Persist();

    /// <summary>
    /// Closes the stream, ensuring persistence of all data (similar to
    /// <see cref="FSDataOutputStream.Sync"/>). This returns a committer that can be used to publish (make
    /// visible) the file that the stream was writing to.
    /// </summary>
    public abstract ICommitter CloseForCommit();

    /// <summary>
    /// Closes this stream. Closing the stream releases the local resources that the stream uses, but does NOT
    /// result in durability of previously written data. This method should be interpreted as a "close in
    /// order to dispose" or "close on failure".
    ///
    /// <para>In order to persist all previously written data, one needs to call the
    /// <see cref="CloseForCommit"/> method and call <see cref="ICommitter.Commit"/> on the returned committer
    /// object.</para>
    ///
    /// <para><b>Thread safety:</b> Unlike other methods on this stream, it may be closed from a different
    /// thread than the one performing writes (for example, during task cancellation or abort).
    /// Implementations must ensure that closing safely releases local resources (temp files, streams) without
    /// corrupting any already-persisted state, even when called concurrently with
    /// <see cref="CloseForCommit"/> or <see cref="Persist"/>.</para>
    /// </summary>
    /// <param name="disposing">true if the stream is closed, false if a finalizer calls this method</param>
    protected abstract override void Dispose(bool disposing);

    // ------------------------------------------------------------------------

    /// <summary>
    /// A committer can publish the file of a stream that was closed. The committer can be recovered via a
    /// <see cref="IRecoverableWriter.ICommitRecoverable"/>.
    /// </summary>
    public interface ICommitter
    {
        /// <summary>
        /// Commits the file, making it visible. The file will contain the exact data as when the committer
        /// was created.
        /// </summary>
        /// <exception cref="IOException">Thrown if committing fails.</exception>
        void Commit();

        /// <summary>
        /// Commits the file, making it visible. The file will contain the exact data as when the committer
        /// was created.
        ///
        /// <para>This method tolerates situations where the file was already committed and will not raise an
        /// exception in that case. This is important for idempotent commit retries as they need to happen
        /// after recovery.</para>
        /// </summary>
        /// <exception cref="IOException">Thrown if committing fails.</exception>
        void CommitAfterRecovery();

        /// <summary>
        /// Gets a recoverable object to recover the committer. The recovered committer will commit the file
        /// with the exact same data as this committer would commit it.
        /// </summary>
        IRecoverableWriter.ICommitRecoverable Recoverable { get; }
    }
}
