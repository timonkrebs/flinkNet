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

namespace FlinkNet.Streaming.Runtime.Tasks.Mailbox;

/// <summary>
/// The default action is repeatedly invoked in the mailbox-loop, and for example processes one event from the
/// input. It gets an <see cref="IController"/> for the collaborative interaction with the mailbox loop, and
/// should (in general) be non-blocking.
///
/// <para>PORT NOTE: Java has an interface for the action. In the port, it is an <see cref="Action{T}"/>, so
/// that it can be a method or a lambda expression.</para>
/// </summary>
[Internal]
public static class MailboxDefaultAction
{
    /// <summary>Represents the suspended state of the default action, ready to resume.</summary>
    [Internal]
    public interface ISuspension
    {
        /// <summary>Resume execution of the default action.</summary>
        void Resume();
    }

    /// <summary>This controller is a feedback interface for the default action to interact with the mailbox
    /// execution. In particular, it offers ways to signal that the execution of the default action should be
    /// finished or temporarily suspended.</summary>
    [Internal]
    public interface IController
    {
        /// <summary>This method must be called to end the stream task when all actions for the tasks have
        /// been performed. This method can be invoked from any thread.</summary>
        void AllActionsCompleted();

        /// <summary>Calling this method signals that the mailbox-thread should (temporarily) stop invoking
        /// the default action, e.g. because there is currently no input available. This method must be
        /// invoked from the mailbox-thread only!</summary>
        /// <param name="suspensionPeriodTimer">started (ticking) <see cref="IPeriodTimer"/> that measures how
        /// long the default action was suspended/idling. If mailbox loop is busy processing mails, this timer
        /// should be paused for the time required to process the mails.</param>
        ISuspension SuspendDefaultAction(IPeriodTimer suspensionPeriodTimer);

        /// <summary>Same as <see cref="SuspendDefaultAction(IPeriodTimer)"/> but without any associated timer
        /// measuring the idle time.</summary>
        ISuspension SuspendDefaultAction();
    }
}
