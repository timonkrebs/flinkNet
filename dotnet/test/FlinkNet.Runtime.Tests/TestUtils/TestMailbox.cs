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

using System.Globalization;
using FlinkNet.Api.Common.Operators;

namespace FlinkNet.Tests.TestUtils;

/// <summary>
/// The mailbox of a test. The test decides when its mails are executed.
///
/// <para>Stands in for Java's <c>TaskMailboxImpl</c> and <c>MailboxExecutorImpl</c>, which come with the
/// tasks.</para>
/// </summary>
public sealed class TestMailbox : IMailboxExecutor
{
    private readonly LinkedList<Mail> _mails = [];

    /// <summary>The descriptions of the mails that have not been executed yet.</summary>
    public IEnumerable<string> Descriptions => _mails.Select(mail => mail.Description);

    public bool HasMail => _mails.Count > 0;

    public void Execute(
        IMailboxExecutor.IMailOptions mailOptions,
        Action command,
        string descriptionFormat,
        params object?[] descriptionArgs)
    {
        string description = string.Format(CultureInfo.InvariantCulture, descriptionFormat, descriptionArgs);
        _mails.AddLast(new Mail(command, description, mailOptions.IsDeferrable));
    }

    /// <summary>Executes all mails, including those that are added in the meantime.</summary>
    public void RunAll()
    {
        while (HasMail)
        {
            RunNext();
        }
    }

    /// <summary>Executes the next mail, also if it can be deferred.</summary>
    public void RunNext()
    {
        Mail mail = _mails.First!.Value;
        _mails.RemoveFirst();
        mail.Command();
    }

    public void Yield()
    {
        if (!TryYield())
        {
            throw new InvalidOperationException("There is no mail, so the test would wait forever.");
        }
    }

    /// <summary>Executes the next mail, but none that can be deferred.</summary>
    public bool TryYield()
    {
        for (LinkedListNode<Mail>? node = _mails.First; node is not null; node = node.Next)
        {
            if (!node.Value.IsDeferrable)
            {
                _mails.Remove(node);
                node.Value.Command();
                return true;
            }
        }
        return false;
    }

    public bool ShouldInterrupt() => HasMail;

    private sealed record Mail(Action Command, string Description, bool IsDeferrable);
}
