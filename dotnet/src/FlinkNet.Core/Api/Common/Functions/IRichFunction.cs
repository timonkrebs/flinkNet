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
using FlinkNet.Api.Common.Accumulators;
using FlinkNet.Api.Common.Cache;
using FlinkNet.Configuration;

namespace FlinkNet.Api.Common.Functions;

/// <summary>
/// An base interface for all rich user-defined functions. This class defines methods for the life cycle of
/// the functions, as well as methods to access the context in which the functions are executed.
///
/// <para>PORT NOTE: Java's methods for iterations are left out. Only the old batch API had them.</para>
/// </summary>
[Public]
public interface IRichFunction : IFunction
{
    /// <summary>
    /// Initialization method for the function. It is called before the actual working methods (like
    /// <i>map</i> or <i>join</i>) and thus suitable for one time setup work.
    ///
    /// <para>The openContext object passed to the function can be used for configuration and
    /// initialization. The openContext contains some necessary information that were configured on the
    /// function in the program composition.</para>
    ///
    /// <code><![CDATA[
    /// public class MyFilter : RichFilterFunction<string>
    /// {
    ///     private string? _searchString;
    ///
    ///     public override void Open(IOpenContext openContext)
    ///     {
    ///         // initialize the value of _searchString
    ///     }
    ///
    ///     public override bool Filter(string value) => value == _searchString;
    /// }
    /// ]]></code>
    /// </summary>
    /// <param name="openContext">The context containing information about the context in which the function
    /// is opened.</param>
    /// <exception cref="Exception">Implementations may forward exceptions, which are caught by the runtime.
    /// When the runtime catches an exception, it aborts the task and lets the fail-over logic decide whether
    /// to retry the task execution.</exception>
    [PublicEvolving]
    void Open(IOpenContext openContext);

    /// <summary>
    /// Tear-down method for the user code. It is called after the last call to the main working methods
    /// (e.g. <i>map</i> or <i>join</i>).
    ///
    /// <para>This method can be used for clean up work.</para>
    /// </summary>
    /// <exception cref="Exception">Implementations may forward exceptions, which are caught by the runtime.
    /// When the runtime catches an exception, it aborts the task and lets the fail-over logic decide whether
    /// to retry the task execution.</exception>
    void Close();

    // ------------------------------------------------------------------------
    //  Runtime context
    // ------------------------------------------------------------------------

    /// <summary>
    /// The context that contains information about the UDF's runtime, such as the parallelism of the
    /// function, the subtask index of the function, or the name of the task that executes the function. It
    /// is set by the framework when creating a parallel instance of the function.
    ///
    /// <para>The RuntimeContext also gives access to the <see cref="IAccumulator{TValue, TResult}"/>s and
    /// the <see cref="DistributedCache"/>.</para>
    /// </summary>
    IRuntimeContext RuntimeContext { get; set; }

    /// <summary>
    /// Can be overridden to enable interruptible timers for this particular function even if config option
    /// is enabled. By default, interruptible timers are disabled. NOTE: operator that executes the function
    /// is expected to:
    ///
    /// <list type="number">
    ///   <item><description>Inherit AbstractStreamOperator or AbstractStreamOperatorV2 (or handle watermarks
    ///   similarly)</description></item>
    ///   <item><description>Pass a MailboxExecutor to it</description></item>
    ///   <item><description>Not override watermark handling methods or call base</description></item>
    /// </list>
    /// </summary>
    [Internal]
    bool UseInterruptibleTimers(IReadableConfig config) => false;
}
