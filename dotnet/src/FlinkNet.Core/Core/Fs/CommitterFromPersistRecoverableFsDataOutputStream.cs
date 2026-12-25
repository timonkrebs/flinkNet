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

namespace FlinkNet.Core.Fs;

/// <summary>
/// <see cref="RecoverableFsDataOutputStream"/> with fixed implementation of <see cref="CloseForCommit"/> that
/// is based on using <see cref="Persist"/> to ensure durability and creates the
/// <see cref="RecoverableFsDataOutputStream.ICommitter"/> from the corresponding
/// <see cref="IRecoverableWriter.IResumeRecoverable"/>.
/// </summary>
/// <typeparam name="TResumeRecoverable">return type of <see cref="Persist"/></typeparam>
public abstract class CommitterFromPersistRecoverableFsDataOutputStream<TResumeRecoverable>
    : RecoverableFsDataOutputStream
    where TResumeRecoverable : class, IRecoverableWriter.IResumeRecoverable
{
    /// <inheritdoc/>
    public abstract override TResumeRecoverable Persist();

    /// <param name="recoverable">a resume recoverable to create the committer from. Typically the parameter
    /// is the return value of <see cref="Persist"/>.</param>
    /// <returns>the committer created from recoverable.</returns>
    protected abstract ICommitter CreateCommitterFromResumeRecoverable(TResumeRecoverable recoverable);

    /// <inheritdoc/>
    /// <remarks>Calls <see cref="Persist"/> to ensure durability of the written data and creates a committer
    /// object from its return value.</remarks>
    public sealed override ICommitter CloseForCommit()
    {
        ICommitter committer = CreateCommitterFromResumeRecoverable(Persist());
        Dispose();
        return committer;
    }
}
