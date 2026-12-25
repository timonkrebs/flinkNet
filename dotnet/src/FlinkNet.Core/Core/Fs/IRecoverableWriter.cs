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
using FlinkNet.Core.Io;

namespace FlinkNet.Core.Fs;

/// <summary>
/// The recoverable writer creates and recovers <see cref="RecoverableFsDataOutputStream"/>. It can be used
/// to write data to a file system in a way that the writing can be resumed consistently after a failure and
/// recovery without loss of data or possible duplication of bytes.
///
/// <para>The streams do not make the files they write to immediately visible, but instead write to temp
/// files or other temporary storage. To publish the data atomically in the end, the stream offers the
/// <see cref="RecoverableFsDataOutputStream.CloseForCommit"/> method to create a committer that publishes the
/// result.</para>
///
/// <para>These writers are useful in the context of checkpointing. The example below illustrates how to use
/// them:</para>
///
/// <code>
/// // --------- initial run --------
/// IRecoverableWriter writer = fileSystem.CreateRecoverableWriter();
/// using RecoverableFsDataOutputStream stream = writer.Open(path);
/// stream.Write(...);
///
/// // persist intermediate state
/// IRecoverableWriter.IResumeRecoverable intermediateState = stream.Persist();
/// StoreInCheckpoint(intermediateState);
///
/// // --------- recovery --------
/// IRecoverableWriter.IResumeRecoverable lastCheckpointState = ...; // get state from checkpoint
/// IRecoverableWriter writer = fileSystem.CreateRecoverableWriter();
/// using RecoverableFsDataOutputStream stream = writer.Recover(lastCheckpointState);
///
/// stream.Write(...); // append more data
///
/// stream.CloseForCommit().Commit(); // close stream and publish all the data
///
/// // --------- recovery without appending --------
/// IRecoverableWriter.IResumeRecoverable lastCheckpointState = ...; // get state from checkpoint
/// IRecoverableWriter writer = fileSystem.CreateRecoverableWriter();
/// RecoverableFsDataOutputStream.ICommitter committer = writer.RecoverForCommit(lastCheckpointState);
/// committer.CommitAfterRecovery(); // publish the state as of the last checkpoint
/// </code>
///
/// <para><b>Recovery:</b> Recovery relies on data persistence in the target file system or object store.
/// While the code itself works with the specific primitives that the target storage offers, recovery will
/// fail if the data written so far was deleted by an external factor. For example, some implementations stage
/// data in temp files or object parts. If these were deleted by someone or by an automated cleanup policy,
/// then resuming may fail. This is not surprising and should be expected, but we want to explicitly point
/// this out here.</para>
///
/// <para>Specific care is needed for systems like S3, where the implementation uses Multipart Uploads to
/// incrementally upload and persist parts of the result. Timeouts for Multipart Uploads and life time of
/// Parts in unfinished Multipart Uploads need to be set in the bucket policy high enough to accommodate the
/// recovery. These values are typically in the days, so regular recovery is typically not a problem. What can
/// become an issue is situations where a Flink application is hard killed (all processes or containers
/// removed) and then one tries to manually recover the application from an externalized checkpoint some days
/// later. In that case, systems like S3 may have removed uncommitted parts and recovery will not
/// succeed.</para>
///
/// <para><b>Implementer's Note:</b> From the perspective of the implementer, it would be desirable to make
/// this class generic with respect to the concrete types of <see cref="ICommitRecoverable"/> and
/// <see cref="IResumeRecoverable"/>. However, we found that this makes the code more clumsy to use and we
/// hence dropped the generics at the cost of doing some explicit casts in the implementation.</para>
/// </summary>
[PublicEvolving]
public interface IRecoverableWriter
{
    /// <summary>
    /// Opens a new recoverable stream to write to the given path. Whether existing files will be overwritten
    /// is implementation specific and should not be relied upon.
    /// </summary>
    /// <param name="path">The path of the file/object to write to.</param>
    /// <returns>A new RecoverableFsDataOutputStream writing a new file/object.</returns>
    /// <exception cref="IOException">Thrown if the stream could not be opened/initialized.</exception>
    RecoverableFsDataOutputStream Open(Path path);

    /// <summary>
    /// Resumes a recoverable stream consistently at the point indicated by the given
    /// <see cref="IResumeRecoverable"/>. Future writes to the stream will continue / append the file as of
    /// that point.
    ///
    /// <para>This method is optional and whether it is supported is indicated through
    /// <see cref="SupportsResume"/>.</para>
    /// </summary>
    /// <param name="resumable">The opaque handle with the recovery information.</param>
    /// <returns>A recoverable stream writing to the file/object as it was at the point when the
    /// <see cref="IResumeRecoverable"/> was created.</returns>
    /// <exception cref="IOException">Thrown, if resuming fails.</exception>
    /// <exception cref="NotSupportedException">Thrown if this optional method is not supported.</exception>
    RecoverableFsDataOutputStream Recover(IResumeRecoverable resumable);

    /// <summary>
    /// Marks if the writer requires to do any additional cleanup/freeing of resources occupied as part of a
    /// <see cref="IResumeRecoverable"/>, e.g. temporarily files created or objects uploaded to external
    /// systems.
    ///
    /// <para>In case cleanup is required, then <see cref="CleanupRecoverableState"/> should be called.</para>
    /// </summary>
    bool RequiresCleanupOfRecoverableState { get; }

    /// <summary>
    /// Frees up any resources that were previously occupied in order to be able to recover from a (potential)
    /// failure. These can be temporary files that were written to the filesystem or objects that were
    /// uploaded to S3.
    ///
    /// <para><b>NOTE:</b> This operation should not throw an exception, but return false if the cleanup did
    /// not happen for any reason.</para>
    /// </summary>
    /// <param name="resumable">The <see cref="IResumeRecoverable"/> whose state we want to clean-up.</param>
    /// <returns>true if the resources were successfully freed, false otherwise (e.g. the file to be deleted
    /// was not there for any reason - already deleted or never created).</returns>
    bool CleanupRecoverableState(IResumeRecoverable resumable);

    /// <summary>
    /// Recovers a recoverable stream consistently at the point indicated by the given
    /// <see cref="ICommitRecoverable"/> for finalizing and committing. This will publish the target file with
    /// exactly the data that was written up to the point then the <see cref="ICommitRecoverable"/> was
    /// created.
    /// </summary>
    /// <param name="resumable">The opaque handle with the recovery information.</param>
    /// <returns>A committer that publishes the target file.</returns>
    /// <exception cref="IOException">Thrown, if recovery fails.</exception>
    RecoverableFsDataOutputStream.ICommitter RecoverForCommit(ICommitRecoverable resumable);

    /// <summary>
    /// The serializer for the <see cref="ICommitRecoverable"/> types created in this writer. This serializer
    /// should be used to store the <see cref="ICommitRecoverable"/> in checkpoint state or other forms of
    /// persistent state.
    /// </summary>
    ISimpleVersionedSerializer<ICommitRecoverable> CommitRecoverableSerializer { get; }

    /// <summary>
    /// The serializer for the <see cref="IResumeRecoverable"/> types created in this writer. This serializer
    /// should be used to store the <see cref="IResumeRecoverable"/> in checkpoint state or other forms of
    /// persistent state.
    /// </summary>
    ISimpleVersionedSerializer<IResumeRecoverable> ResumeRecoverableSerializer { get; }

    /// <summary>
    /// Whether the writer and its streams support resuming (appending to) files after recovery (via the
    /// <see cref="Recover"/> method).
    ///
    /// <para>If true, then this writer supports the <see cref="Recover"/> method. If false, then that method
    /// may not be supported and streams can only be recovered via <see cref="RecoverForCommit"/>.</para>
    /// </summary>
    bool SupportsResume { get; }

    // ------------------------------------------------------------------------

    /// <summary>
    /// A handle to an in-progress stream with a defined and persistent amount of data. The handle can be used
    /// to recover the stream as of exactly that point and publish the result file.
    /// </summary>
    public interface ICommitRecoverable;

    /// <summary>
    /// A handle to an in-progress stream with a defined and persistent amount of data. The handle can be used
    /// to recover the stream exactly as of that point and either publish the result file or keep appending
    /// data to the stream.
    /// </summary>
    public interface IResumeRecoverable : ICommitRecoverable;
}
