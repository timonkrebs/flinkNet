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
using FlinkNet.Api.Common.Operators;
using FlinkNet.Streaming.Api.Watermarks;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>
/// A helper class to let operators emit watermarks incrementally from mailbox. Instead of emitting all the
/// watermarks at once in a single <c>ProcessWatermark</c> call, if a mail in mailbox is present, the process
/// of firing timers is interrupted and a continuation to finish it off later is scheduled via a mailbox mail.
///
/// <para>Note that interrupting firing timers can change order of some invocations. It is possible that
/// between firing timers, some records might be processed.</para>
/// </summary>
[Internal]
public class MailboxWatermarkProcessor
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(MailboxWatermarkProcessor));

    private readonly IOutput _output;

    private readonly IMailboxExecutor _mailboxExecutor;

    private readonly IInternalTimeServiceManager _internalTimeServiceManager;

    private readonly Func<bool> _shouldInterrupt;

    /// <summary>Flag to indicate whether a progress watermark is scheduled in the mailbox. This is used to
    /// avoid duplicate scheduling in case we have multiple watermarks to process.</summary>
    private bool _progressWatermarkScheduled;

    private Watermark _maxInputWatermark = Watermark.Uninitialized;

    public MailboxWatermarkProcessor(
        IOutput output,
        IMailboxExecutor mailboxExecutor,
        IInternalTimeServiceManager internalTimeServiceManager)
    {
        ArgumentNullException.ThrowIfNull(output);
        ArgumentNullException.ThrowIfNull(mailboxExecutor);
        ArgumentNullException.ThrowIfNull(internalTimeServiceManager);
        _output = output;
        _mailboxExecutor = mailboxExecutor;
        _internalTimeServiceManager = internalTimeServiceManager;
        _shouldInterrupt = mailboxExecutor.ShouldInterrupt;
    }

    public void EmitWatermarkInsideMailbox(Watermark mark)
    {
        _maxInputWatermark = new Watermark(Math.Max(_maxInputWatermark.Timestamp, mark.Timestamp));
        EmitWatermarkInsideMailbox();
    }

    private void EmitWatermarkInsideMailbox()
    {
        // Try to progress min watermark as far as we can.
        if (_internalTimeServiceManager.TryAdvanceWatermark(_maxInputWatermark, _shouldInterrupt))
        {
            // In case output watermark has fully progressed emit it downstream.
            _output.EmitWatermark(_maxInputWatermark);
        }
        else if (!_progressWatermarkScheduled)
        {
            _progressWatermarkScheduled = true;
            // We still have work to do, but we need to let other mails to be processed first.
            _mailboxExecutor.Execute(
                IMailboxExecutor.IMailOptions.Deferrable(),
                () =>
                {
                    _progressWatermarkScheduled = false;
                    EmitWatermarkInsideMailbox();
                },
                nameof(EmitWatermarkInsideMailbox));
        }
        else
        {
            // We're not guaranteed that MailboxProcessor is going to process all mails before
            // processing additional input, so the AdvanceWatermark could be called before the
            // previous watermark is fully processed.
            Log.LogDebug("EmitWatermarkInsideMailbox is already scheduled, skipping.");
        }
    }
}
