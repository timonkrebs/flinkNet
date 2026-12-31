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

using System.Runtime.ExceptionServices;

namespace FlinkNet.Util;

/// <summary>
/// An utility class for I/O related functionality.
///
/// <para>PORT NOTE: only the methods that close resources are ported. .NET has the others:
/// <see cref="Stream.CopyTo(Stream)"/> is <c>copyBytes</c>, <see cref="Stream.ReadExactly(Span{byte})"/>
/// is <c>readFully</c>, and <see cref="Stream.ReadAtLeast(Span{byte}, int, bool)"/> is
/// <c>tryReadFully</c>.</para>
/// </summary>
public static class IOUtils
{
    /// <summary>
    /// Closes all objects, also if closing one of them fails. The exceptions are thrown after that.
    ///
    /// <para>PORT NOTE: Java throws the first exception, which contains the others as suppressed
    /// exceptions. There are no suppressed exceptions in .NET.</para>
    /// </summary>
    /// <param name="closeables">the objects to close. They can be null.</param>
    /// <exception cref="AggregateException">if closing several objects fails. If it is only one, its
    /// exception is thrown as it is.</exception>
    public static void CloseAll(IEnumerable<IDisposable?> closeables) =>
        RunAll(closeables.Select(closeable => (Action)(() => closeable?.Dispose())));

    /// <summary>Runs all actions, also if one of them fails. The exceptions are thrown after that.</summary>
    /// <exception cref="AggregateException">if several actions fail. If it is only one, its exception is
    /// thrown as it is.</exception>
    public static void RunAll(IEnumerable<Action> actions)
    {
        var exceptions = new List<Exception>();
        foreach (Action action in actions)
        {
            try
            {
                action();
            }
            catch (Exception e)
            {
                exceptions.Add(e);
            }
        }

        if (exceptions.Count == 1)
        {
            ExceptionDispatchInfo.Throw(exceptions[0]);
        }
        if (exceptions.Count > 1)
        {
            throw new AggregateException(exceptions);
        }
    }

    /// <summary>
    /// Runs all actions that clean up after something has failed.
    ///
    /// <para>PORT NOTE: Java adds the failures of the clean-up as suppressed exceptions, which .NET does not
    /// have.</para>
    /// </summary>
    /// <param name="failure">What has failed before.</param>
    /// <param name="actions">The clean-up. All actions run, also if one of them fails.</param>
    /// <returns>The given failure. If the clean-up fails, too, it is the first one of an
    /// <see cref="AggregateException"/>.</returns>
    internal static Exception RunAfterFailure(Exception failure, params Action[] actions)
    {
        try
        {
            RunAll(actions);
            return failure;
        }
        catch (AggregateException e)
        {
            return new AggregateException([failure, .. e.InnerExceptions]);
        }
        catch (Exception e)
        {
            return new AggregateException(failure, e);
        }
    }

    /// <summary>Closes all objects with <see cref="CloseQuietly"/>.</summary>
    public static void CloseAllQuietly(IEnumerable<IDisposable?> closeables)
    {
        foreach (IDisposable? closeable in closeables)
        {
            CloseQuietly(closeable);
        }
    }

    /// <summary>
    /// Closes the given object, unless it is null.
    ///
    /// <para><b>Important:</b> This method is expected to never throw an exception.</para>
    /// </summary>
    public static void CloseQuietly(IDisposable? closeable)
    {
        try
        {
            closeable?.Dispose();
        }
        catch (Exception)
        {
            // ignored
        }
    }
}
