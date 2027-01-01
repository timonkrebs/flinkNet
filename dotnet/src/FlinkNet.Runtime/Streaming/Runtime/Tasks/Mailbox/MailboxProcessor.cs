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

using System.Diagnostics;
using System.Runtime.ExceptionServices;
using FlinkNet.Annotations;
using FlinkNet.Api.Common.Operators;
using FlinkNet.Metrics;
using FlinkNet.Runtime.Metrics;
using FlinkNet.Util;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Streaming.Runtime.Tasks.Mailbox;

/// <summary>
/// This class encapsulates the logic of the mailbox-based execution model. At the core of this model
/// <see cref="RunMailboxLoop"/> that continuously executes the provided <see cref="MailboxDefaultAction"/> in
/// a loop. On each iteration, the method also checks if there are pending actions in the mailbox and executes
/// such actions. This model ensures single-threaded execution between the default action (e.g. record
/// processing) and mailbox actions (e.g. checkpoint trigger, timer firing, ...).
///
/// <para>The <see cref="MailboxDefaultAction"/> interacts with this class through the
/// <see cref="MailboxDefaultAction.IController"/> to communicate control flow changes to the mailbox loop,
/// e.g. that invocations of the default action are temporarily or permanently exhausted.</para>
///
/// <para>The design of <see cref="RunMailboxLoop"/> is centered around the idea of keeping the expected hot
/// path (default action, no mail) as fast as possible. This means that all checking of mail and other control
/// flags are always connected to <see cref="HasMail"/> indicating true. This means that control flag changes
/// in the mailbox thread can be done directly, but we must ensure that there is at least one action in the
/// mailbox so that the change is picked up. For control flag changes by all other threads, that must happen
/// through mailbox actions, this is automatically the case.</para>
///
/// <para>This class has an open-prepareClose-close lifecycle that is connected with and maps to the lifecycle
/// of the encapsulated <see cref="ITaskMailbox"/> (which is open-quiesce-close).</para>
/// </summary>
[Internal]
public class MailboxProcessor : IDisposable
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(MailboxProcessor));

    /// <summary>Action that is repeatedly executed if no action request is in the mailbox. Typically record
    /// processing.</summary>
    private readonly Action<MailboxDefaultAction.IController> _mailboxDefaultAction;

    private readonly MailboxController _mailboxController;

    /// <summary>Control flag to temporary suspend the mailbox loop/processor. After suspending the mailbox
    /// processor can be still later resumed. Must only be accessed from mailbox thread.</summary>
    private bool _suspended;

    /// <summary>Remembers a currently active suspension of the default action. Serves as flag to indicate a
    /// suspended default action (suspended if not-null). Must only be accessed from mailbox thread.</summary>
    private DefaultActionSuspension? _suspendedDefaultAction;

    [VisibleForTesting]
    public MailboxProcessor()
        : this(controller => controller.SuspendDefaultAction())
    {
    }

    public MailboxProcessor(Action<MailboxDefaultAction.IController> mailboxDefaultAction)
        : this(mailboxDefaultAction, new TaskMailboxImpl(Thread.CurrentThread))
    {
    }

    public MailboxProcessor(
        Action<MailboxDefaultAction.IController> mailboxDefaultAction, ITaskMailbox mailbox)
        : this(
            mailboxDefaultAction,
            mailbox,
            new MailboxMetricsController(new DescriptiveStatisticsHistogram(10), new SimpleCounter()))
    {
    }

    public MailboxProcessor(
        Action<MailboxDefaultAction.IController> mailboxDefaultAction,
        ITaskMailbox mailbox,
        MailboxMetricsController mailboxMetricsControl)
    {
        ArgumentNullException.ThrowIfNull(mailboxDefaultAction);
        ArgumentNullException.ThrowIfNull(mailbox);
        ArgumentNullException.ThrowIfNull(mailboxMetricsControl);
        _mailboxDefaultAction = mailboxDefaultAction;
        Mailbox = mailbox;
        MailboxMetricsControl = mailboxMetricsControl;
        _mailboxController = new MailboxController(this);
    }

    /// <summary>The mailbox data-structure that manages request for special actions, like timers,
    /// checkpoints, ...</summary>
    protected internal ITaskMailbox Mailbox { get; }

    /// <summary>Returns an executor for mails that belong to no operator.</summary>
    public IMailboxExecutor GetMainMailboxExecutor() =>
        new MailboxExecutorImpl(Mailbox, ITaskMailbox.MinPriority);

    /// <summary>Returns an executor service facade to submit actions to the mailbox.</summary>
    /// <param name="priority">the priority of the <see cref="IMailboxExecutor"/>.</param>
    public IMailboxExecutor GetMailboxExecutor(int priority) =>
        new MailboxExecutorImpl(Mailbox, priority, this);

    /// <summary>The <see cref="MailboxMetricsController"/> for control and access to mailbox
    /// metrics.</summary>
    [VisibleForTesting]
    public MailboxMetricsController MailboxMetricsControl { get; }

    /// <summary>Lifecycle method to close the mailbox for action submission.</summary>
    public void PrepareClose() => Mailbox.Quiesce();

    /// <summary>Lifecycle method to close the mailbox for action submission/retrieval. This will cancel all
    /// futures whose mails are still contained in the mailbox (<see cref="IMailboxExecutor.Submit{T}"/>).
    /// </summary>
    public void Dispose()
    {
        IReadOnlyList<Mail> droppedMails = Mailbox.Close();
        if (droppedMails.Count > 0)
        {
            if (Log.IsEnabled(LogLevel.Debug))
            {
                Log.LogDebug("Closing the mailbox dropped mails [{Mails}].", string.Join(", ", droppedMails));
            }
            IOUtils.RunAll(droppedMails.Select(mail => (Action)mail.TryCancel));
        }
        GC.SuppressFinalize(this);
    }

    /// <summary>Finishes running all mails in the mailbox. If no concurrent write operations occurred, the
    /// mailbox must be empty after this method.</summary>
    public void Drain()
    {
        foreach (Mail mail in Mailbox.Drain())
        {
            RunMail(mail);
        }
    }

    /// <summary>Runs the mailbox processing loop. This is where the main work is done. This loop can be
    /// suspended at any time by calling <see cref="Suspend"/>. For resuming the loop this method should be
    /// called again.</summary>
    public void RunMailboxLoop()
    {
        _suspended = !IsMailboxLoopRunning;

        if (!Mailbox.IsMailboxThread())
        {
            throw new InvalidOperationException("Method must be executed by declared mailbox thread!");
        }
        Debug.Assert(Mailbox.GetState() == ITaskMailbox.State.Open, "Mailbox must be opened!");

        while (IsNextLoopPossible())
        {
            // The blocking call will not return until default action is available.
            ProcessMail(singleStep: false);
            if (IsNextLoopPossible())
            {
                _mailboxDefaultAction(_mailboxController);
            }
        }
    }

    /// <summary>Suspend the running of the loop which was started by <see cref="RunMailboxLoop"/>.</summary>
    public void Suspend() => SendPoisonMail(() => _suspended = true);

    /// <summary>Execute a single (as small as possible) step of the mailbox.</summary>
    /// <returns>true if something was processed.</returns>
    [VisibleForTesting]
    public bool RunSingleMailboxLoop()
    {
        _suspended = !IsMailboxLoopRunning;
        bool processed = ProcessMail(singleStep: true);
        return RunDefaultActionIfPossible() || processed;
    }

    /// <summary>Execute a single (as small as possible) step of the mailbox.</summary>
    /// <returns>true if something was processed.</returns>
    [VisibleForTesting]
    public bool RunMailboxStep()
    {
        _suspended = !IsMailboxLoopRunning;
        return ProcessMail(singleStep: true) || RunDefaultActionIfPossible();
    }

    private bool RunDefaultActionIfPossible()
    {
        if (!IsDefaultActionAvailable || !IsNextLoopPossible())
        {
            return false;
        }
        _mailboxDefaultAction(_mailboxController);
        return true;
    }

    /// <summary>Check if the current thread is the mailbox thread.</summary>
    /// <returns>only true if called from the mailbox thread.</returns>
    public bool IsMailboxThread() => Mailbox.IsMailboxThread();

    /// <summary>Reports an exception for rethrowing from the mailbox thread. This will clear and cancel all
    /// other pending mails.</summary>
    /// <param name="throwable">to report by rethrowing from the mailbox loop.</param>
    public void ReportThrowable(Exception throwable) =>
        SendControlMail(
            () => ExceptionDispatchInfo.Throw(throwable), "Report throwable {0}", throwable);

    /// <summary>This method must be called to end the stream task when all actions for the tasks have been
    /// performed.</summary>
    public void AllActionsCompleted() =>
        SendPoisonMail(() =>
        {
            IsMailboxLoopRunning = false;
            _suspended = true;
        });

    /// <summary>Send mail in first priority for internal needs.</summary>
    private void SendPoisonMail(Action mail) =>
        Mailbox.RunExclusively(() =>
        {
            // keep state check and poison mail enqueuing atomic, such that no intermediate close may cause a
            // MailboxClosedException in SendControlMail.
            if (Mailbox.GetState() == ITaskMailbox.State.Open)
            {
                SendControlMail(mail, "poison mail");
            }
        });

    /// <summary>Sends the given <paramref name="mail"/> with urgent. Intended use is to control this
    /// <see cref="MailboxProcessor"/>; no interaction with tasks should be performed;</summary>
    private void SendControlMail(Action mail, string descriptionFormat, params object?[] descriptionArgs) =>
        Mailbox.Put(new Mail(
            IMailboxExecutor.IMailOptions.Urgent(),
            mail,
            ITaskMailbox.MaxPriority, // not used for urgent mails
            descriptionFormat,
            descriptionArgs));

    /// <summary>This helper method handles all special actions from the mailbox. In the current design, this
    /// method also evaluates all control flag changes. This keeps the hot path in
    /// <see cref="RunMailboxLoop"/> free from any other flag checking, at the cost that all flag changes must
    /// make sure that the mailbox signals <see cref="ITaskMailbox.HasMail"/>.</summary>
    /// <returns>true if a mail has been processed.</returns>
    private bool ProcessMail(bool singleStep)
    {
        // Doing this check is an optimization to only have a volatile read in the expected hot path, locks
        // are only acquired after this point.
        bool isBatchAvailable = Mailbox.CreateBatch();

        // Take mails in a non-blockingly and execute them.
        bool processed = isBatchAvailable && ProcessMailsNonBlocking(singleStep);
        if (singleStep || IsDefaultActionAvailable)
        {
            return processed;
        }

        // If the default action is currently not available, we can run a blocking mailbox execution until the
        // default action becomes available again.
        return ProcessMailsWhenDefaultActionUnavailable() || processed;
    }

    private bool ProcessMailsWhenDefaultActionUnavailable()
    {
        bool processedSomething = false;
        while (!IsDefaultActionAvailable && IsNextLoopPossible())
        {
            Mail mail = Mailbox.TryTake(ITaskMailbox.MinPriority) ?? Mailbox.Take(ITaskMailbox.MinPriority);
            MaybePauseIdleTimer();
            RunMail(mail);
            MaybeRestartIdleTimer();
            processedSomething = true;
        }
        return processedSomething;
    }

    private bool ProcessMailsNonBlocking(bool singleStep)
    {
        long processedMails = 0;
        while (IsNextLoopPossible() && Mailbox.TryTakeFromBatch() is { } mail)
        {
            if (processedMails++ == 0)
            {
                MaybePauseIdleTimer();
            }
            RunMail(mail);
            if (singleStep)
            {
                break;
            }
        }
        if (processedMails > 0)
        {
            MaybeRestartIdleTimer();
            return true;
        }
        return false;
    }

    private void RunMail(Mail mail)
    {
        MailboxMetricsControl.MailCounter.Inc();
        mail.Run();
        if (!_suspended)
        {
            // start latency measurement on first mail that is not suspending mailbox execution, i.e., on
            // first non-poison mail, otherwise latency measurement is not started to avoid overhead
            if (!MailboxMetricsControl.IsLatencyMeasurementStarted
                && MailboxMetricsControl.IsLatencyMeasurementSetup)
            {
                MailboxMetricsControl.StartLatencyMeasurement();
            }
        }
    }

    private void MaybePauseIdleTimer() => _suspendedDefaultAction?.SuspensionTimer?.MarkEnd();

    private void MaybeRestartIdleTimer() => _suspendedDefaultAction?.SuspensionTimer?.MarkStart();

    /// <summary>Calling this method signals that the mailbox-thread should (temporarily) stop invoking the
    /// default action, e.g. because there is currently no input available.</summary>
    private DefaultActionSuspension SuspendDefaultAction(IPeriodTimer? suspensionTimer)
    {
        if (!Mailbox.IsMailboxThread())
        {
            throw new InvalidOperationException("Suspending must only be called from the mailbox thread!");
        }
        if (_suspendedDefaultAction is not null)
        {
            throw new InvalidOperationException("Default action has already been suspended");
        }
        return _suspendedDefaultAction = new DefaultActionSuspension(this, suspensionTimer);
    }

    [VisibleForTesting]
    public bool IsDefaultActionAvailable => _suspendedDefaultAction is null;

    // 'suspended' can be false only when the mailbox loop is running.
    private bool IsNextLoopPossible() => !_suspended;

    /// <summary>Control flag to terminate the mailbox processor. Once it was terminated could not be
    /// restarted again. Must only be accessed from mailbox thread.</summary>
    [VisibleForTesting]
    public bool IsMailboxLoopRunning { get; private set; } = true;

    public bool HasMail() => Mailbox.HasMail();

    /// <summary>Implementation of <see cref="MailboxDefaultAction.IController"/> that is connected to a
    /// <see cref="MailboxProcessor"/> instance.</summary>
    private sealed class MailboxController(MailboxProcessor mailboxProcessor)
        : MailboxDefaultAction.IController
    {
        public void AllActionsCompleted() => mailboxProcessor.AllActionsCompleted();

        public MailboxDefaultAction.ISuspension SuspendDefaultAction(IPeriodTimer suspensionPeriodTimer) =>
            mailboxProcessor.SuspendDefaultAction(suspensionPeriodTimer);

        public MailboxDefaultAction.ISuspension SuspendDefaultAction() =>
            mailboxProcessor.SuspendDefaultAction(null);
    }

    /// <summary>Represents the suspended state of the default action and offers an idempotent method to
    /// resume execution.</summary>
    private sealed class DefaultActionSuspension(MailboxProcessor processor, IPeriodTimer? suspensionTimer)
        : MailboxDefaultAction.ISuspension
    {
        public IPeriodTimer? SuspensionTimer => suspensionTimer;

        public void Resume()
        {
            if (processor.Mailbox.IsMailboxThread())
            {
                ResumeInternal();
                return;
            }
            try
            {
                processor.SendControlMail(ResumeInternal, "resume default action");
            }
            catch (ITaskMailbox.MailboxClosedException)
            {
                // Ignored
            }
        }

        private void ResumeInternal()
        {
            if (processor._suspendedDefaultAction == this)
            {
                processor._suspendedDefaultAction = null;
            }
        }
    }
}
