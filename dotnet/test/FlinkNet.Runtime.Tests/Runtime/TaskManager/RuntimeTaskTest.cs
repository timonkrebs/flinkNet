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

using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using FlinkNet.Api.Common;
using FlinkNet.Api.Common.Cache;
using FlinkNet.Configuration;
using FlinkNet.Core.Fs;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.ClusterFramework.Types;
using FlinkNet.Runtime.Deployment;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.ExternalResource;
using FlinkNet.Runtime.Io.Network;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.JobGraphs.Tasks;
using FlinkNet.Metrics;
using FlinkNet.Runtime.Metrics;
using FlinkNet.Runtime.Operators.Coordination;
using FlinkNet.Runtime.Scheduler.Strategy;
using FlinkNet.Runtime.Shuffle;
using FlinkNet.Runtime.TaskManager;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Streaming.Runtime.Tasks.Mailbox;
using FlinkNet.Tests.Runtime.Deployment;
using FlinkNet.Tests.Runtime.Io.Network;
using FlinkNet.Tests.Runtime.Io.Network.Partition;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Tests.TestUtils.Logging;
using FlinkNet.Util;
using FlinkNet.Util.Concurrent;
using Microsoft.Extensions.Logging;
using Xunit;

namespace FlinkNet.Tests.Runtime.TaskManager;

using Configuration = FlinkNet.Configuration.Configuration;
using Path = FlinkNet.Core.Fs.Path;
using TaskExtensions = FlinkNet.Tests.TestUtils.TaskExtensions;

/// <summary>Tests for the <see cref="RuntimeTask"/>. Port of Java's <c>TaskTest</c>.</summary>
public sealed class RuntimeTaskTest : IDisposable
{
    private readonly ResourceID _location = ResourceID.Generate();

    private readonly NettyShuffleEnvironment _shuffleEnvironment;

    private readonly RecordingTaskManagerActions _taskManagerActions = new();

    public RuntimeTaskTest() =>
        _shuffleEnvironment = new NettyShuffleEnvironmentBuilder
        {
            TaskManagerLocation = _location,
            PartitionRequestInitialBackoff = 1,
            PartitionRequestMaxBackoff = 10_000,
        }.Build();

    public void Dispose() => _shuffleEnvironment.Dispose();

    // ------------------------------------------------------------------------
    //  Clean-up
    // ------------------------------------------------------------------------

    /// <summary>Java's <c>testTaskFailedWithCleanupCancelledExternally</c> and
    /// <c>testTaskFailedWithCleanupFailingExternally</c>.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestTaskFailedWithCleanupFailingExternally(bool cancelled)
    {
        var expected = new FlinkException("THIS!");
        RuntimeTask task = CreateTask(new InvokableBehavior
        {
            OnInvoke = _ => throw expected,
            OnCleanUp = invokable => invokable.Environment.FailExternally(
                cancelled ? new CancelTaskException("NOT THIS!") : new FlinkException("NOT THIS!")),
        });

        task.Run();

        Assert.Equal(ExecutionState.Failed, task.ExecutionState);
        Assert.Same(expected, task.FailureCause);
    }

    [Fact]
    public void TestCleanupWhenRestoreFails()
    {
        var expected = new FlinkException("restore");
        var behavior = new InvokableBehavior { OnRestore = _ => throw expected };

        CreateTask(behavior).Run();

        Assert.Same(expected, Assert.Single(behavior.CleanUps));
        Assert.Single(behavior.Cancellations);
    }

    [Fact]
    public void TestCleanupWhenInvokeFails()
    {
        var expected = new FlinkException("invoke");
        var behavior = new InvokableBehavior { OnInvoke = _ => throw expected };

        CreateTask(behavior).Run();

        Assert.Same(expected, Assert.Single(behavior.CleanUps));
        Assert.Single(behavior.Cancellations);
    }

    [Fact]
    public void TestCleanupWhenCancelledAfterRestore()
    {
        InvokableBehavior behavior = null!;
        behavior = new InvokableBehavior { OnRestore = _ => behavior.Block() };
        RuntimeTask task = Start(behavior);

        task.CancelExecution();
        task.WaitForEnd();

        Assert.IsType<ThreadInterruptedException>(Assert.Single(behavior.CleanUps));
    }

    [Fact]
    public void TestCleanupWhenAfterInvokeSucceeded()
    {
        var behavior = new InvokableBehavior();
        RuntimeTask task = CreateTask(behavior);

        task.Run();

        Assert.Null(Assert.Single(behavior.CleanUps));
        Assert.Empty(behavior.Cancellations);
        Assert.False(task.IsCanceledOrFailed);
    }

    [Fact]
    public void TestCleanupWhenSwitchToInitializationFails()
    {
        var behavior = new InvokableBehavior();
        RuntimeTask task = new TestTaskBuilder(_shuffleEnvironment)
        {
            Behavior = behavior,
            TaskManagerActions = new FailingTaskManagerActions(ExecutionState.Initializing),
        }.Build();

        task.Run();

        Assert.Single(behavior.CleanUps);
        Assert.True(task.IsCanceledOrFailed);
    }

    /// <summary>Not in Java, in which this ends the whole process.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestFailingCleanupAfterFailureIsNotFatal(bool cancelled)
    {
        var expected = new FlinkException("invoke");
        InvokableBehavior behavior = null!;
        behavior = new InvokableBehavior
        {
            OnInvoke = _ =>
            {
                behavior.WaitForContinue();
                throw expected;
            },
            OnCleanUp = _ => throw new FlinkException("clean-up"),
            OnCancel = _ => throw new FlinkException("cancel"),
        };
        RuntimeTask task = Start(behavior);

        if (cancelled)
        {
            task.CancelExecution();
        }
        behavior.Continue.Set();
        task.WaitForEnd();

        Assert.Single(behavior.CleanUps);
        Assert.Single(behavior.Cancellations);
        Assert.Empty(_taskManagerActions.FatalErrors);
        Assert.Equal(cancelled ? ExecutionState.Canceled : ExecutionState.Failed, task.ExecutionState);
        Assert.Same(cancelled ? null : expected, task.FailureCause);
        AssertStates(
            ExecutionState.Initializing,
            ExecutionState.Running,
            cancelled ? ExecutionState.Canceled : ExecutionState.Failed);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestFailingCleanupAfterSuccess()
    {
        var expected = new FlinkException("clean-up");
        var behavior = new InvokableBehavior { OnCleanUp = _ => throw expected };
        RuntimeTask task = CreateTask(behavior);

        task.Run();

        Assert.Null(Assert.Single(behavior.CleanUps));
        Assert.Single(behavior.Cancellations);
        Assert.Equal(ExecutionState.Failed, task.ExecutionState);
        Assert.Same(expected, task.FailureCause);
    }

    /// <summary>Not in Java. A function may interrupt its own thread again after it has caught an
    /// interruption, as is usual in Java.</summary>
    [Fact]
    public void TestInterruptionByFunctionDoesNotDisturbCleanup()
    {
        var taskManagerActions = new WaitingTaskManagerActions();
        RuntimeTask task = new TestTaskBuilder(_shuffleEnvironment)
        {
            Behavior = new InvokableBehavior { OnCleanUp = _ => Thread.CurrentThread.Interrupt() },
            TaskManagerActions = taskManagerActions,
        }.Build();

        task.StartTaskThread();
        task.WaitForEnd();

        Assert.Empty(taskManagerActions.FatalErrors);
        Assert.Equal(ExecutionState.Finished, taskManagerActions.States.Last().ExecutionState);
        Assert.True(task.TerminationFuture.IsCompletedSuccessfully);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestFilesThatWereLeftOpenAreClosed()
    {
        using var folder = new TemporaryFolder();
        FSDataOutputStream? stream = null;
        RuntimeTask task = CreateTask(new InvokableBehavior
        {
            OnInvoke = _ => stream = FileSystem.GetLocalFileSystem().Create(
                new Path(folder.NewPath(), "file"), FileSystem.WriteMode.NoOverwrite),
        });

        task.StartTaskThread();
        task.WaitForEnd();

        Assert.Null(task.FailureCause);
        Assert.Equal(ExecutionState.Finished, task.ExecutionState);
        Assert.ThrowsAny<Exception>(() => stream!.WriteByte(1));
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestFailureWhileFreeingResourcesIsFatal()
    {
        var taskManagerActions = new FailingTaskManagerActions(ExecutionState.Finished);
        var metrics = new TestTaskMetrics();
        RuntimeTask task = new TestTaskBuilder(_shuffleEnvironment)
        {
            TaskManagerActions = taskManagerActions,
            MetricGroup = metrics.Group,
        }.Build();

        task.Run();

        (string message, Exception? cause) = Assert.Single(taskManagerActions.FatalErrors);
        Assert.Equal(
            $"FATAL - exception in resource cleanup of task Test Task (1/1)#0 ({task.ExecutionId}).",
            message);
        Assert.Same(taskManagerActions.Failure, cause);
        Assert.True(metrics.Group.IsClosed);
    }

    // ------------------------------------------------------------------------
    //  States
    // ------------------------------------------------------------------------

    [Fact]
    public void TestRegularExecution()
    {
        RuntimeTask task = CreateTask(new InvokableBehavior());

        // task should be new and perfect
        Assert.Equal(ExecutionState.Created, task.ExecutionState);
        Assert.False(task.IsCanceledOrFailed);
        Assert.Null(task.FailureCause);

        // go into the run method. we should switch to DEPLOYING, RUNNING, then
        // FINISHED, and all should be good
        task.Run();

        // verify final state
        Assert.Equal(ExecutionState.Finished, task.ExecutionState);
        Assert.False(task.IsCanceledOrFailed);
        Assert.Null(task.FailureCause);
        Assert.Null(task.Invokable);

        AssertStates(ExecutionState.Initializing, ExecutionState.Running, ExecutionState.Finished);
        Assert.All(_taskManagerActions.States, state => Assert.Equal(task.ExecutionId, state.ID));
        Assert.All(_taskManagerActions.States, state => Assert.Null(state.Error));
    }

    [Fact]
    public void TestCancelRightAway()
    {
        var metrics = new TestTaskMetrics();
        RuntimeTask task = new TestTaskBuilder(_shuffleEnvironment)
        {
            TaskManagerActions = _taskManagerActions,
            MetricGroup = metrics.Group,
        }.Build();
        task.CancelExecution();
        Assert.Equal(ExecutionState.Canceling, task.ExecutionState);

        task.Run();

        // verify final state
        Assert.Equal(ExecutionState.Canceled, task.ExecutionState);
        Assert.Null(task.Invokable);
        AssertStates(ExecutionState.Canceled);
        Assert.True(metrics.Group.IsClosed);
    }

    [Fact]
    public void TestFailExternallyRightAway()
    {
        var expected = new FlinkException("fail externally");
        var metrics = new TestTaskMetrics();
        RuntimeTask task = new TestTaskBuilder(_shuffleEnvironment)
        {
            TaskManagerActions = _taskManagerActions,
            MetricGroup = metrics.Group,
        }.Build();
        task.FailExternally(expected);
        Assert.Equal(ExecutionState.Failed, task.ExecutionState);

        task.Run();

        // verify final state
        Assert.Equal(ExecutionState.Failed, task.ExecutionState);
        AssertStates(ExecutionState.Failed);
        Assert.Same(expected, Assert.Single(_taskManagerActions.States).Error);
        Assert.True(metrics.Group.IsClosed);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestTaskRunsOnlyOnce()
    {
        RuntimeTask task = CreateTask(new InvokableBehavior());
        task.Run();

        var e = Assert.Throws<InvalidOperationException>(task.Run);

        Assert.Equal(
            $"Invalid state for beginning of operation of task Test Task (1/1)#0 ({task.ExecutionId}) "
                + "[Finished].",
            e.Message);
    }

    [Fact]
    public void TestExecutionFailsInNetworkRegistrationForPartitions() =>
        TestExecutionFailsInNetworkRegistration(
            [DeploymentTestUtils.CreatePartitionDescriptor(_location)], []);

    [Fact]
    public void TestExecutionFailsInNetworkRegistrationForGates() =>
        TestExecutionFailsInNetworkRegistration(
            [],
            [
                DeploymentTestUtils.CreateGateDescriptor(
                    _location, new IndexRange(0, 0), [new ResultPartitionID()]),
            ]);

    private void TestExecutionFailsInNetworkRegistration(
        IReadOnlyList<ResultPartitionDeploymentDescriptor> resultPartitions,
        IReadOnlyList<InputGateDeploymentDescriptor> inputGates)
    {
        RuntimeTask task = new TestTaskBuilder(_shuffleEnvironment)
        {
            TaskManagerActions = _taskManagerActions,
            ResultPartitions = resultPartitions,
            InputGates = inputGates,
        }.Build();

        // shut down the network to make the following task registration failure
        _shuffleEnvironment.Dispose();
        // should fail
        task.Run();

        // verify final state
        Assert.Equal(ExecutionState.Failed, task.ExecutionState);
        Assert.True(task.IsCanceledOrFailed);
        Assert.Contains("Network buffer pool has already been destroyed.", task.FailureCause!.Message);
        AssertStates(ExecutionState.Failed);
        Assert.Same(task.FailureCause, Assert.Single(_taskManagerActions.States).Error);
    }

    [Fact]
    public void TestInvokableInstantiationFailed()
    {
        RuntimeTask task = new TestTaskBuilder(_shuffleEnvironment)
        {
            TaskManagerActions = _taskManagerActions,
            Invokable = typeof(InvokableNonInstantiable),
        }.Build();

        // should fail
        task.Run();

        // verify final state
        Assert.Equal(ExecutionState.Failed, task.ExecutionState);
        Assert.True(task.IsCanceledOrFailed);
        Assert.Equal("Could not instantiate the task's invokable class.", task.FailureCause!.Message);
        AssertStates(ExecutionState.Failed);
        Assert.Same(task.FailureCause, Assert.Single(_taskManagerActions.States).Error);
    }

    /// <summary>Not in Java.</summary>
    [Theory]
    [InlineData("Does.Not.Exist", "Could not load the task's invokable class.")]
    [InlineData("System.String", "Could not load the task's invokable class.")]
    [InlineData(null, "Task misses proper constructor: *InvokableWithoutConstructor")]
    public void TestInvalidInvokableClass(string? className, string message)
    {
        RuntimeTask task = new TestTaskBuilder(_shuffleEnvironment)
        {
            Invokable = typeof(InvokableWithoutConstructor),
            InvokableClassName = className,
        }.Build();

        task.Run();

        Assert.Equal(ExecutionState.Failed, task.ExecutionState);
        Assert.IsType<FlinkException>(task.FailureCause);
        Assert.Matches("^" + message.Replace("*", ".*") + "$", task.FailureCause.Message);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestExceptionOfConstructorIsForwarded()
    {
        var expected = new FlinkException("constructor");
        RuntimeTask task = CreateTask(new InvokableBehavior { OnCreate = _ => throw expected });

        task.Run();

        Assert.Same(expected, task.FailureCause);
        Assert.Contains(nameof(TestExceptionOfConstructorIsForwarded), expected.StackTrace);
        AssertStates(ExecutionState.Failed);
    }

    [Fact]
    public void TestExecutionFailsInRestore()
    {
        var expected = new FlinkException("restore");
        RuntimeTask task = CreateTask(new InvokableBehavior { OnRestore = _ => throw expected });

        task.Run();

        Assert.Equal(ExecutionState.Failed, task.ExecutionState);
        Assert.True(task.IsCanceledOrFailed);
        Assert.Same(expected, task.FailureCause);
        AssertStates(ExecutionState.Initializing, ExecutionState.Failed);
        Assert.Same(expected, _taskManagerActions.States.Last().Error);
    }

    [Fact]
    public void TestExecutionFailsInInvoke()
    {
        var expected = new FlinkException("test");
        RuntimeTask task = CreateTask(new InvokableBehavior { OnInvoke = _ => throw expected });

        task.Run();

        Assert.Equal(ExecutionState.Failed, task.ExecutionState);
        Assert.True(task.IsCanceledOrFailed);
        Assert.Same(expected, task.FailureCause);
        AssertStates(ExecutionState.Initializing, ExecutionState.Running, ExecutionState.Failed);
        Assert.Same(expected, _taskManagerActions.States.Last().Error);
    }

    [Fact]
    public void TestFailWithWrappedException()
    {
        var expected = new IOException("test");
        RuntimeTask task = CreateTask(new InvokableBehavior
        {
            OnInvoke = _ => throw new ExceptionInChainedOperatorException(
                new ExceptionInChainedOperatorException(expected)),
        });

        task.Run();

        Assert.Equal(ExecutionState.Failed, task.ExecutionState);
        Assert.True(task.IsCanceledOrFailed);
        Assert.Same(expected, task.FailureCause);
        AssertStates(ExecutionState.Initializing, ExecutionState.Running, ExecutionState.Failed);
        Assert.Same(expected, _taskManagerActions.States.Last().Error);
    }

    [Fact]
    public void TestCancelDuringRestore()
    {
        InvokableBehavior behavior = null!;
        behavior = new InvokableBehavior { OnRestore = _ => behavior.Block() };
        // run the task asynchronous, and wait till the task is in restore
        RuntimeTask task = Start(behavior);
        task.CancelExecution();
        Assert.True(task.ExecutionState is ExecutionState.Canceling or ExecutionState.Canceled);
        task.WaitForEnd();

        Assert.Equal(ExecutionState.Canceled, task.ExecutionState);
        Assert.True(task.IsCanceledOrFailed);
        Assert.Null(task.FailureCause);
        AssertStates(ExecutionState.Initializing, ExecutionState.Canceled);
    }

    [Fact]
    public void TestCancelDuringInvoke()
    {
        InvokableBehavior behavior = null!;
        behavior = new InvokableBehavior { OnInvoke = _ => behavior.Block() };
        // run the task asynchronous, and wait till the task is in invoke
        RuntimeTask task = Start(behavior);
        task.CancelExecution();
        Assert.True(task.ExecutionState is ExecutionState.Canceling or ExecutionState.Canceled);
        task.WaitForEnd();

        Assert.Equal(ExecutionState.Canceled, task.ExecutionState);
        Assert.True(task.IsCanceledOrFailed);
        Assert.Null(task.FailureCause);
        AssertStates(ExecutionState.Initializing, ExecutionState.Running, ExecutionState.Canceled);
    }

    [Fact]
    public void TestFailExternallyDuringRestore()
    {
        var expected = new FlinkException("external");
        InvokableBehavior behavior = null!;
        behavior = new InvokableBehavior { OnRestore = _ => behavior.Block() };
        RuntimeTask task = Start(behavior);
        task.FailExternally(expected);
        task.WaitForEnd();

        Assert.Equal(ExecutionState.Failed, task.ExecutionState);
        Assert.True(task.IsCanceledOrFailed);
        Assert.Same(expected, task.FailureCause);
        AssertStates(ExecutionState.Initializing, ExecutionState.Failed);
        Assert.Same(expected, _taskManagerActions.States.Last().Error);
    }

    [Fact]
    public void TestFailExternallyDuringInvoke()
    {
        var expected = new FlinkException("external");
        InvokableBehavior behavior = null!;
        behavior = new InvokableBehavior { OnInvoke = _ => behavior.Block() };
        RuntimeTask task = Start(behavior);
        task.FailExternally(expected);
        task.WaitForEnd();

        Assert.Equal(ExecutionState.Failed, task.ExecutionState);
        Assert.True(task.IsCanceledOrFailed);
        Assert.Same(expected, task.FailureCause);
        AssertStates(ExecutionState.Initializing, ExecutionState.Running, ExecutionState.Failed);
        Assert.Same(expected, _taskManagerActions.States.Last().Error);
    }

    /// <summary>Not in Java. The thread of the task is interrupted while it is still in the call.</summary>
    [Fact]
    public void TestFailExternallyInThreadOfTask()
    {
        var expected = new FlinkException("external");
        InvokableBehavior behavior = null!;
        behavior = new InvokableBehavior
        {
            OnInvoke = invokable =>
            {
                invokable.Environment.FailExternally(expected);
                behavior.Block();
            },
        };
        RuntimeTask task = Start(behavior);
        task.WaitForEnd();

        Assert.Equal(ExecutionState.Failed, task.ExecutionState);
        Assert.Same(expected, task.FailureCause);
        Assert.True(behavior.Reached.IsSet);
        Assert.Single(behavior.Cancellations);
        Assert.NotSame(task.ExecutingThread, behavior.Cancellations.Single());
    }

    [Fact]
    public void TestCanceledAfterExecutionFailedInInvoke()
    {
        var expected = new FlinkException("test");
        RuntimeTask task = CreateTask(new InvokableBehavior { OnInvoke = _ => throw expected });

        task.Run();

        // this should not overwrite the failure state
        task.CancelExecution();

        Assert.Equal(ExecutionState.Failed, task.ExecutionState);
        Assert.True(task.IsCanceledOrFailed);
        Assert.Same(expected, task.FailureCause);
        AssertStates(ExecutionState.Initializing, ExecutionState.Running, ExecutionState.Failed);
    }

    [Fact]
    public void TestExecutionFailsAfterCanceling()
    {
        InvokableBehavior behavior = null!;
        behavior = new InvokableBehavior
        {
            OnInvoke = _ =>
            {
                behavior.WaitForContinueUninterruptibly();
                throw new FlinkRuntimeException("test");
            },
        };
        // run the task asynchronous, and wait till the task is in invoke
        RuntimeTask task = Start(behavior);
        task.CancelExecution();
        Assert.Equal(ExecutionState.Canceling, task.ExecutionState);

        // this causes an exception
        behavior.Continue.Set();
        task.WaitForEnd();

        // we should still be in state canceled
        Assert.Equal(ExecutionState.Canceled, task.ExecutionState);
        Assert.True(task.IsCanceledOrFailed);
        Assert.Null(task.FailureCause);
        AssertStates(ExecutionState.Initializing, ExecutionState.Running, ExecutionState.Canceled);
        Assert.Null(_taskManagerActions.States.Last().Error);
    }

    [Fact]
    public void TestExecutionFailsAfterTaskMarkedFailed()
    {
        var expected = new FlinkException("external");
        InvokableBehavior behavior = null!;
        behavior = new InvokableBehavior
        {
            OnInvoke = _ =>
            {
                behavior.WaitForContinueUninterruptibly();
                throw new FlinkRuntimeException("test");
            },
        };
        // run the task asynchronous, and wait till the task is in invoke
        RuntimeTask task = Start(behavior);
        task.FailExternally(expected);
        Assert.Equal(ExecutionState.Failed, task.ExecutionState);

        // this causes an exception
        behavior.Continue.Set();
        task.WaitForEnd();

        Assert.Equal(ExecutionState.Failed, task.ExecutionState);
        Assert.True(task.IsCanceledOrFailed);
        Assert.Same(expected, task.FailureCause);
        AssertStates(ExecutionState.Initializing, ExecutionState.Running, ExecutionState.Failed);
        Assert.Same(expected, _taskManagerActions.States.Last().Error);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestCancelTaskException(bool isCause)
    {
        RuntimeTask task = CreateTask(new InvokableBehavior
        {
            OnInvoke = _ => throw (isCause
                ? new FlinkException("because the task is cancelled", new CancelTaskException())
                : new CancelTaskException()),
        });

        task.StartTaskThread();
        task.WaitForEnd();

        Assert.Equal(ExecutionState.Canceled, task.ExecutionState);
        Assert.Null(task.FailureCause);
        AssertStates(ExecutionState.Initializing, ExecutionState.Running, ExecutionState.Canceled);
    }

    [Fact]
    public void TestCancelTaskExceptionAfterTaskMarkedFailed()
    {
        var expected = new FlinkException("external");
        InvokableBehavior behavior = null!;
        behavior = new InvokableBehavior
        {
            OnInvoke = _ =>
            {
                behavior.WaitForContinueUninterruptibly();
                throw new CancelTaskException();
            },
        };
        // Wait till the task is in invoke.
        RuntimeTask task = Start(behavior);
        task.FailExternally(expected);
        Assert.Equal(ExecutionState.Failed, task.ExecutionState);

        // Either we cause the CancelTaskException or the TaskCanceler
        // by interrupting the invokable.
        behavior.Continue.Set();
        task.WaitForEnd();

        Assert.Equal(ExecutionState.Failed, task.ExecutionState);
        Assert.True(task.IsCanceledOrFailed);
        Assert.Same(expected, task.FailureCause);
    }

    /// <summary>Not in Java. The invokable ends normally, although it has been cancelled. Its results are not
    /// complete.</summary>
    [Fact]
    public void TestInvokableEndsNormallyAfterCanceling()
    {
        IResultPartitionWriter? writer = null;
        InvokableBehavior behavior = null!;
        behavior = new InvokableBehavior
        {
            OnInvoke = invokable =>
            {
                writer = invokable.Environment.AllWriters[0];
                behavior.WaitForContinueUninterruptibly();
            },
        };
        RuntimeTask task = new TestTaskBuilder(_shuffleEnvironment)
        {
            Behavior = behavior,
            TaskManagerActions = _taskManagerActions,
            ResultPartitions = [DeploymentTestUtils.CreatePartitionDescriptor(_location)],
        }.Build();
        task.StartTaskThread();
        behavior.WaitUntilReached();
        task.CancelExecution();
        behavior.Continue.Set();
        task.WaitForEnd();

        Assert.Equal(ExecutionState.Canceled, task.ExecutionState);
        Assert.Null(Assert.Single(behavior.CleanUps));
        AssertStates(ExecutionState.Initializing, ExecutionState.Running, ExecutionState.Canceled);
        Assert.False(writer!.IsFinished);
    }

    /// <summary>Not in Java. A task that is cancelled while it is being connected to others doesn't create
    /// its invokable any more.</summary>
    [Fact]
    public void TestCancelWhileConnecting()
    {
        bool isCreated = false;
        RuntimeTask task = null!;
        var partition = new PartitionWithSetup(() => task.CancelExecution());
        using var shuffleEnvironment = new PartitionShuffleEnvironment(partition);
        task = new TestTaskBuilder(shuffleEnvironment)
        {
            Behavior = new InvokableBehavior { OnCreate = _ => isCreated = true },
            TaskManagerActions = _taskManagerActions,
        }.Build();

        task.Run();

        AssertStates(ExecutionState.Canceled);
        Assert.False(isCreated);
    }

    /// <summary>Not in Java. A thread that hangs doesn't keep the process alive.</summary>
    [Fact]
    public void TestThreads()
    {
        var threads = new ConcurrentQueue<(string? Name, bool IsBackground)>();
        InvokableBehavior behavior = null!;
        behavior = new InvokableBehavior
        {
            OnInvoke = _ =>
            {
                RecordThread();
                behavior.Block();
            },
            OnCancel = _ => RecordThread(),
        };
        RuntimeTask task = Start(behavior);

        task.CancelExecution();
        task.WaitForEnd();

        Assert.Equal(
            [("Test Task (1/1)#0", true), ($"Canceler for Test Task (1/1)#0 ({task.ExecutionId}).", true)],
            threads);

        void RecordThread() =>
            threads.Enqueue((Thread.CurrentThread.Name, Thread.CurrentThread.IsBackground));
    }

    // ------------------------------------------------------------------------
    //  Tasks that don't end
    // ------------------------------------------------------------------------

    /// <summary>Tests that interrupt happens via watch dog if canceller is stuck in cancel. Task cancellation
    /// blocks the task canceller. Interrupt after cancel via cancellation watch dog.</summary>
    [Fact]
    public void TestWatchDogInterruptsTask()
    {
        using var isInterrupted = new ManualResetEventSlim();
        InvokableBehavior behavior = null!;
        behavior = new InvokableBehavior
        {
            OnInvoke = _ =>
            {
                try
                {
                    behavior.WaitForContinue(); // await cancel
                    Thread.Sleep(Timeout.Infinite);
                }
                catch (ThreadInterruptedException)
                {
                    isInterrupted.Set(); // notify all that are stuck in cancel
                }
            },
            OnCancel = _ =>
            {
                behavior.Continue.Set();
                isInterrupted.Wait();
            },
        };
        RuntimeTask task = Start(behavior, cancellationInterval: 5, cancellationTimeout: 60_000);

        task.CancelExecution();
        task.WaitForEnd();

        Assert.Empty(_taskManagerActions.FatalErrors);
        Assert.Equal(("Test Task (1/1)#0", 5L), behavior.Interruptions.First());
    }

    /// <summary>Tests that interrupt happens via watch dog if canceller is stuck in cancel. Task cancellation
    /// blocks the task canceller. Interrupt after cancel via cancellation watch dog.</summary>
    [Fact]
    public void TestWatchDogThrowFatalErrorOnTaskStuckInInstantiation()
    {
        var taskManagerActions = new InterruptOnFatalErrorTaskManagerActions();
        InvokableBehavior behavior = null!;
        behavior = new InvokableBehavior { OnCreate = _ => behavior.Block() };
        RuntimeTask task = new TestTaskBuilder(_shuffleEnvironment)
        {
            Behavior = behavior,
            TaskManagerActions = taskManagerActions,
            TaskManagerConfiguration = CreateConfiguration(5, 100),
        }.Build();
        taskManagerActions.ExecutingThread = task.ExecutingThread;

        task.StartTaskThread();
        behavior.WaitUntilReached();
        task.CancelExecution();
        task.WaitForEnd();

        // Expect fatal error to recover
        (string message, Exception? cause) = Assert.Single(taskManagerActions.FatalErrors);
        Assert.Equal("Task did not exit gracefully within 0 + seconds.", message);
        Assert.Equal(message, Assert.IsType<FlinkRuntimeException>(cause).Message);
        Assert.Empty(behavior.Interruptions);
        Assert.Equal(ExecutionState.Canceled, task.ExecutionState);
    }

    /// <summary>The 'invoke' method holds a lock (trigger awaitLatch after acquisition) and cancel cannot
    /// complete because it also tries to acquire the same lock. This is resolved by the watch dog, no fatal
    /// error.</summary>
    [Fact]
    public void TestInterruptibleSharedLockInInvokeAndCancel()
    {
        object sharedLock = new();
        InvokableBehavior behavior = null!;
        behavior = new InvokableBehavior
        {
            OnInvoke = _ =>
            {
                lock (sharedLock)
                {
                    behavior.Block();
                }
            },
            OnCancel = _ =>
            {
                lock (sharedLock)
                {
                    // do nothing but a placeholder
                }
            },
        };
        RuntimeTask task = Start(behavior, cancellationInterval: 5, cancellationTimeout: 60_000);

        task.CancelExecution();
        task.WaitForEnd();

        Assert.Empty(_taskManagerActions.FatalErrors);
        Assert.Equal(ExecutionState.Canceled, task.ExecutionState);
    }

    /// <summary>The 'invoke' method blocks infinitely, but cancel() does not block. Only resolved by a fatal
    /// error.</summary>
    [Fact]
    public void TestFatalErrorAfterUnInterruptibleInvoke()
    {
        using var log = new LoggerAuditing(typeof(RuntimeTask), LogLevel.Warning);
        using var hasFatalError = new ManualResetEventSlim();
        var taskManagerActions =
            new InterruptOnFatalErrorTaskManagerActions { OnFatalError = hasFatalError.Set };
        InvokableBehavior behavior = null!;
        behavior = new InvokableBehavior { OnInvoke = _ => behavior.WaitForContinueUninterruptibly() };
        RuntimeTask task = new TestTaskBuilder(_shuffleEnvironment)
        {
            TaskName = "Stuck Task",
            Behavior = behavior,
            TaskManagerActions = taskManagerActions,
            TaskManagerConfiguration = CreateConfiguration(1, 1_000),
        }.Build();
        task.StartTaskThread();
        try
        {
            behavior.WaitUntilReached();
            task.CancelExecution();

            // wait for the notification of notifyFatalError
            hasFatalError.WaitOrTimeout();
            (string message, Exception? cause) = Assert.Single(taskManagerActions.FatalErrors);
            Assert.Equal("Task did not exit gracefully within 1 + seconds.", message);
            Assert.NotNull(cause);
            Assert.True(behavior.Interruptions.Count > 10);
            Assert.Single(
                log.Messages,
                "Task 'Stuck Task (1/1)#0' did not react to cancelling signal - notifying TM; it is stuck "
                    + "for 1 seconds");
        }
        finally
        {
            behavior.Continue.Set();
            task.WaitForEnd();
        }
    }

    /// <summary>Not in Java. Without an interval, the thread is only interrupted once.</summary>
    [Fact]
    public void TestCancellationWithoutIntervalAndTimeout()
    {
        InvokableBehavior behavior = null!;
        behavior = new InvokableBehavior { OnInvoke = _ => behavior.WaitForContinueUninterruptibly() };
        RuntimeTask task = Start(behavior, cancellationInterval: 0, cancellationTimeout: 0);

        task.CancelExecution();
        Assert.False(task.ExecutingThread.Join(100));
        behavior.Continue.Set();
        task.WaitForEnd();

        Assert.Equal((null, null), Assert.Single(behavior.Interruptions));
        Assert.Empty(_taskManagerActions.FatalErrors);
    }

    /// <summary>Tests that a fatal error gotten from canceling task is notified.</summary>
    [Fact]
    public void TestFatalErrorOnCanceling()
    {
        var expected = new OutOfMemoryException("test");
        RuntimeTask task = new TestTaskBuilder(_shuffleEnvironment)
        {
            TaskManagerActions = _taskManagerActions,
            TaskManagerInfo = new TestTaskManagerRuntimeInfo
            {
                OnShouldExitProcessOnOutOfMemoryError = () => throw expected,
            },
        }.Build();

        task.FailExternally(new OutOfMemoryException());

        (string message, Exception? cause) = Assert.Single(_taskManagerActions.FatalErrors);
        Assert.Equal(
            $"FATAL - exception in cancelling task Test Task (1/1)#0 ({task.ExecutionId}).", message);
        Assert.Same(expected, cause);
    }

    // ------------------------------------------------------------------------
    //  Cancellation token
    // ------------------------------------------------------------------------

    /// <summary>Not in Java. An interruption does not end the waiting for data from a network
    /// connection.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestTokenEndsReadingFromNetworkConnection(bool fail)
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        InvokableBehavior behavior = null!;
        behavior = new InvokableBehavior
        {
            OnInvoke = invokable =>
            {
                using var client = new TcpClient();
                client.Connect((IPEndPoint)listener.LocalEndpoint);
                using (invokable.Environment.CancellationToken.Register(client.Close))
                {
                    behavior.Reach();
                    _ = client.GetStream().ReadByte();
                }
            },
        };
        RuntimeTask task = Start(behavior, cancellationInterval: 1, cancellationTimeout: 30_000);

        var expected = new FlinkException("external");
        if (fail)
        {
            task.FailExternally(expected);
        }
        else
        {
            task.CancelExecution();
        }
        task.WaitForEnd();

        Assert.Equal(fail ? ExecutionState.Failed : ExecutionState.Canceled, task.ExecutionState);
        Assert.Same(fail ? expected : null, task.FailureCause);
        Assert.Empty(_taskManagerActions.FatalErrors);
    }

    /// <summary>Not in Java.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestTokenIsCancelledBeforeCleanup(bool fail)
    {
        bool isCancelledInInvoke = false;
        bool isCancelledInCleanUp = false;
        CancellationToken token = default;
        RuntimeTask task = CreateTask(new InvokableBehavior
        {
            OnInvoke = invokable =>
            {
                token = invokable.Environment.CancellationToken;
                isCancelledInInvoke = token.IsCancellationRequested;
                if (fail)
                {
                    throw new FlinkException("invoke");
                }
            },
            OnCleanUp = _ => isCancelledInCleanUp = token.IsCancellationRequested,
        });

        task.Run();

        Assert.True(token.CanBeCanceled);
        Assert.False(isCancelledInInvoke);
        Assert.Equal(fail, isCancelledInCleanUp);
        Assert.Equal(fail, token.IsCancellationRequested);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestTokenIsCancelledDuringInstantiation()
    {
        InvokableBehavior behavior = null!;
        behavior = new InvokableBehavior
        {
            OnCreate = invokable =>
            {
                behavior.Reach();
                invokable.Environment.CancellationToken.WaitHandle.WaitOne();
            },
        };
        RuntimeTask task = Start(behavior);

        task.CancelExecution();
        task.WaitForEnd();

        Assert.Equal(ExecutionState.Canceled, task.ExecutionState);
        Assert.IsType<CancelTaskException>(Assert.Single(behavior.CleanUps));
        AssertStates(ExecutionState.Canceled);
    }

    /// <summary>Not in Java. Callbacks can neither block the cancellation, nor make it fail.</summary>
    [Fact]
    public void TestCallbacksOfTokenDoNotDisturbCancellation()
    {
        using var end = new ManualResetEventSlim();
        InvokableBehavior behavior = null!;
        behavior = new InvokableBehavior
        {
            OnInvoke = invokable =>
            {
                CancellationToken token = invokable.Environment.CancellationToken;
                token.Register(() => throw new FlinkException("callback"));
                token.Register(end.Wait);
                behavior.Block();
            },
        };
        RuntimeTask task = Start(behavior);

        task.CancelExecution();
        task.WaitForEnd();
        end.Set();

        Assert.Equal(ExecutionState.Canceled, task.ExecutionState);
        Assert.Single(behavior.Cancellations);
        Assert.Empty(_taskManagerActions.FatalErrors);
    }

    /// <summary>Not in Java. If a function ends because of the token before the task is cancelled, it has
    /// failed.</summary>
    [Fact]
    public void TestOperationCanceledExceptionIsFailure()
    {
        var expected = new OperationCanceledException("timeout of a database, for example");
        RuntimeTask task = CreateTask(new InvokableBehavior { OnInvoke = _ => throw expected });

        task.Run();

        Assert.Equal(ExecutionState.Failed, task.ExecutionState);
        Assert.Same(expected, task.FailureCause);
    }

    // ------------------------------------------------------------------------
    //  Configuration and environment
    // ------------------------------------------------------------------------

    /// <summary>Tests that the task configuration is respected and overwritten by the execution
    /// config.</summary>
    [Fact]
    public void TestTaskConfig()
    {
        const long Interval = 28218123;
        const long Timeout = Interval + 19292;
        ExecutionConfig executionConfig = new ExecutionConfig()
            .SetTaskCancellationInterval(Interval + 1337)
            .SetTaskCancellationTimeout(Timeout - 1337);
        InvokableBehavior behavior = null!;
        behavior = new InvokableBehavior { OnInvoke = _ => behavior.WaitForContinue() };
        RuntimeTask task = new TestTaskBuilder(_shuffleEnvironment)
        {
            Behavior = behavior,
            TaskManagerConfiguration = CreateConfiguration(Interval, Timeout),
            ExecutionConfig = executionConfig,
        }.Build();

        Assert.Equal(Interval, task.TaskCancellationInterval);
        Assert.Equal(Timeout, task.TaskCancellationTimeout);

        task.StartTaskThread();
        behavior.WaitUntilReached();

        Assert.Equal(Interval + 1337, task.TaskCancellationInterval);
        Assert.Equal(Timeout - 1337, task.TaskCancellationTimeout);

        behavior.Continue.Set();
        task.WaitForEnd();
    }

    /// <summary>Not in Java. Tasks can't see what other tasks change.</summary>
    [Fact]
    public void TestEachTaskHasItsOwnConfiguration()
    {
        ConfigOption<string> option = ConfigOptions.Key("key").StringType().NoDefaultValue();
        var taskConfiguration = new Configuration();
        taskConfiguration.Set(option, "value");
        var jobConfiguration = new Configuration();
        jobConfiguration.Set(option, "job");
        ExecutionConfig executionConfig = new ExecutionConfig().SetParallelism(5);
        var values = new List<(string?, string?, int)>();

        for (int i = 0; i < 2; i++)
        {
            RuntimeTask task = new TestTaskBuilder(_shuffleEnvironment)
            {
                TaskConfiguration = taskConfiguration,
                JobConfiguration = jobConfiguration,
                ExecutionConfig = executionConfig,
                Behavior = new InvokableBehavior
                {
                    OnInvoke = invokable =>
                    {
                        IEnvironment environment = invokable.Environment;
                        values.Add((
                            environment.TaskConfiguration.Get(option),
                            environment.JobConfiguration.Get(option),
                            environment.ExecutionConfig.Parallelism));
                        environment.TaskConfiguration.RemoveConfig(option);
                        environment.ExecutionConfig.SetParallelism(6);
                        environment.JobConfiguration.Set(option, "cannot be changed");
                    },
                },
            }.Build();
            task.Run();
            Assert.IsType<NotSupportedException>(task.FailureCause);
        }

        Assert.Equal([("value", "job", 5), ("value", "job", 5)], values);
        Assert.Equal("value", taskConfiguration.Get(option));
        Assert.Equal(5, executionConfig.Parallelism);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestEnvironment()
    {
        IEnvironment? environment = null;
        var checkpointResponder = new TestCheckpointResponder();
        var jobVertexId = new JobVertexID();
        using var stateManager = new TestTaskStateManager();
        var builder = new TestTaskBuilder(_shuffleEnvironment)
        {
            TaskName = "map",
            ExecutionAttemptId = new ExecutionAttemptID(
                new ExecutionGraphID(), new ExecutionVertexID(jobVertexId, 2), 3),
            NumberOfSubtasks = 4,
            MaxNumberOfSubtasks = 128,
            Behavior = new InvokableBehavior { OnInvoke = invokable => environment = invokable.Environment },
            CheckpointResponder = checkpointResponder,
            TaskStateManager = stateManager,
            ResultPartitions =
            [
                DeploymentTestUtils.CreatePartitionDescriptor(_location),
                DeploymentTestUtils.CreatePartitionDescriptor(_location),
            ],
        };
        RuntimeTask task = builder.Build();
        Assert.Equal("map (3/4)#3", task.ExecutingThread.Name);
        Assert.True(task.ExecutingThread.IsBackground);

        task.Run();

        Assert.NotNull(environment);
        Assert.Equal(builder.JobId, environment.JobID);
        Assert.Equal(builder.JobId, task.JobID);
        Assert.Equal((builder.JobId, "Test Job"), (environment.JobInfo.JobId, environment.JobInfo.JobName));
        Assert.Equal(JobType.Streaming, environment.JobType);
        Assert.Equal(jobVertexId, environment.JobVertexId);
        Assert.Equal(jobVertexId, task.JobVertexId);
        Assert.Equal(builder.ExecutionAttemptId, environment.ExecutionId);
        Assert.Same(task.TaskInfo, environment.TaskInfo);
        Assert.Equal(
            ("map", "map (3/4)#3", 4, 128, 2, 3, builder.AllocationId.ToString()),
            (task.TaskInfo.TaskName,
                task.TaskInfo.TaskNameWithSubtasks,
                task.TaskInfo.NumberOfParallelSubtasks,
                task.TaskInfo.MaxNumberOfParallelSubtasks,
                task.TaskInfo.IndexOfThisSubtask,
                task.TaskInfo.AttemptNumber,
                task.TaskInfo.AllocationIDAsString));
        Assert.Equal(builder.AllocationId, task.AllocationId);
        Assert.Same(builder.TaskManagerInfo, environment.TaskManagerInfo);
        Assert.Same(builder.TaskManagerActions, environment.TaskManagerActions);
        Assert.Same(builder.MetricGroup, environment.MetricGroup);
        Assert.Same(builder.OperatorEventGateway, environment.OperatorCoordinatorEventGateway);
        Assert.Same(
            ExternalResourceInfoProvider.NoExternalResources, environment.ExternalResourceInfoProvider);
        Assert.Same(stateManager, environment.TaskStateManager);
        Assert.True(stateManager.IsDisposed);
        Assert.Same(task.AccumulatorRegistry, environment.AccumulatorRegistry);
        Assert.Same(task.TaskConfiguration, environment.TaskConfiguration);
        Assert.Same(task.JobConfiguration, environment.JobConfiguration);
        Assert.Empty(environment.DistributedCacheEntries);
        Assert.Equal(2, environment.AllWriters.Count);
        Assert.Empty(environment.AllInputGates);
        Assert.Equal($"map (3/4)#3 ({builder.ExecutionAttemptId}) [Finished]", task.ToString());

        var cause = new CheckpointException(CheckpointFailureReason.CheckpointDeclined);
        environment.DeclineCheckpoint(17, cause);
        Assert.Equal(
            new TestCheckpointResponder.Decline(builder.JobId, builder.ExecutionAttemptId, 17, cause),
            Assert.Single(checkpointResponder.Declined));
    }

    /// <summary>Not in Java. The thread of a task has nothing to do with the thread that creates or starts
    /// it.</summary>
    [Fact]
    public void TestThreadHasItsOwnContext()
    {
        var local = new AsyncLocal<string> { Value = "test" };
        string? value = "";
        RuntimeTask task = CreateTask(new InvokableBehavior { OnInvoke = _ => value = local.Value });

        task.StartTaskThread();
        task.WaitForEnd();

        Assert.Null(value);
    }

    /// <summary>Not in Java. The port can't copy such files to the TaskManager yet.</summary>
    [Fact]
    public void TestDistributedCacheIsNotSupportedYet()
    {
        var jobConfiguration = new Configuration();
        DistributedCache.WriteFileInfoToConfig(
            "words", new DistributedCache.DistributedCacheEntry("/tmp/words.txt", false), jobConfiguration);
        var behavior = new InvokableBehavior();
        RuntimeTask task = new TestTaskBuilder(_shuffleEnvironment)
        {
            Behavior = behavior,
            JobConfiguration = jobConfiguration,
        }.Build();

        task.Run();

        Assert.Equal(
            "The job has files in the distributed cache (words). The TaskManager can't get them yet.",
            Assert.IsType<NotSupportedException>(task.FailureCause).Message);
        Assert.Empty(behavior.CleanUps);
    }

    // ------------------------------------------------------------------------
    //  Partitions, gates and metrics
    // ------------------------------------------------------------------------

    /// <summary>Not in Java. A task writes to a partition from which another one reads. The reader starts
    /// first, and has to ask for the partition again and again until it exists.</summary>
    [Fact]
    public void TestTwoTasks()
    {
        var partitionId = new ResultPartitionID();
        var metrics = new TestTaskMetrics();
        using var hasRequested = new ManualResetEventSlim();
        long numberOfBytes = 0;
        RuntimeTask producer = new TestTaskBuilder(_shuffleEnvironment)
        {
            ResultPartitions =
                [DeploymentTestUtils.CreatePartitionDescriptor(_location, partitionId: partitionId)],
            Behavior = new InvokableBehavior
            {
                OnInvoke = invokable =>
                {
                    IResultPartitionWriter writer = Assert.Single(invokable.Environment.AllWriters);
                    for (int i = 0; i < 3; i++)
                    {
                        writer.EmitRecord(new byte[100], targetSubpartition: 0);
                    }
                    writer.BroadcastEvent(new EndOfData(StopMode.Drain), isPriorityEvent: false);
                },
            },
        }.Build();
        RuntimeTask consumer = new TestTaskBuilder(_shuffleEnvironment)
        {
            InputGates =
                [DeploymentTestUtils.CreateGateDescriptor(_location, new IndexRange(0, 0), [partitionId])],
            MetricGroup = metrics.Group,
            Behavior = new InvokableBehavior
            {
                OnInvoke = invokable =>
                {
                    IndexedInputGate gate = Assert.Single(invokable.Environment.AllInputGates);
                    LocalExchange.RequestPartitions(gate);
                    hasRequested.Set();
                    while (gate.GetNext() is { } next)
                    {
                        numberOfBytes += next.Size;
                        if (next.IsBuffer)
                        {
                            next.Buffer!.RecycleBuffer();
                        }
                        else if (next.Event is EndOfData)
                        {
                            gate.AcknowledgeAllRecordsProcessed(next.ChannelInfo);
                        }
                    }
                },
            },
        }.Build();

        consumer.StartTaskThread();
        Assert.True(hasRequested.Wait(TimeSpan.FromMinutes(1)));
        producer.StartTaskThread();
        producer.WaitForEnd();
        consumer.WaitForEnd();

        Assert.Equal((ExecutionState.Finished, null), (producer.ExecutionState, producer.FailureCause));
        Assert.Equal((ExecutionState.Finished, null), (consumer.ExecutionState, consumer.FailureCause));
        Assert.True(numberOfBytes > 300);
        Assert.Equal(numberOfBytes, metrics.GetCounter(MetricNames.IoNumBytesIn));
        Assert.True(metrics.Group.IsClosed);
        AssertAllBuffersGivenBack();
        Assert.Empty(_shuffleEnvironment.GetPartitionsOccupyingLocalResources());
    }

    /// <summary>Not in Java. If a task fails or is cancelled, those that read its results learn about
    /// it.</summary>
    [Theory]
    [InlineData(true, true)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public void TestPartitionsFail(bool cancelled, bool byOthers)
    {
        var failure = new FlinkException("test");
        InvokableBehavior behavior = null!;
        var dispatcher = new TaskEventDispatcher();
        IResultPartitionWriter? writer = null;
        behavior = new InvokableBehavior
        {
            OnInvoke = invokable =>
            {
                writer = invokable.Environment.AllWriters[0];
                // the partition is registered for events of its consumers
                dispatcher.SubscribeToEvent(
                    writer.PartitionId, new DelegatingEventListener(), typeof(TestTaskEvent));
                behavior.WaitForContinue();
                throw failure;
            },
        };
        RuntimeTask task = new TestTaskBuilder(_shuffleEnvironment)
        {
            Behavior = behavior,
            TaskEventDispatcher = dispatcher,
            ResultPartitions = [DeploymentTestUtils.CreatePartitionDescriptor(_location)],
        }.Build();
        task.StartTaskThread();
        behavior.WaitUntilReached();
        Assert.True(dispatcher.Publish(writer!.PartitionId, new TestTaskEvent()));

        if (cancelled)
        {
            task.CancelExecution();
        }
        else if (byOthers)
        {
            task.FailExternally(failure);
        }
        else
        {
            behavior.Continue.Set();
        }
        task.WaitForEnd();

        var partition = Assert.IsAssignableFrom<ResultPartition>(writer);
        Assert.True(partition.IsReleased);
        Assert.Same(cancelled ? null : failure, partition.FailureCause);
        Assert.False(dispatcher.Publish(partition.PartitionId, new TestTaskEvent()));
        AssertAllBuffersGivenBack();
    }

    /// <summary>Not in Java. Only an invokable that blocks while it reads needs help from outside.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestCancellationClosesGatesOfBlockingInvokable(bool isUsingNonBlockingInput)
    {
        InvokableBehavior behavior = null!;
        IndexedInputGate? gate = null;
        behavior = new InvokableBehavior
        {
            IsUsingNonBlockingInput = isUsingNonBlockingInput,
            OnInvoke = invokable =>
            {
                gate = Assert.Single(invokable.Environment.AllInputGates);
                behavior.WaitForContinueUninterruptibly();
            },
        };
        RuntimeTask task = new TestTaskBuilder(_shuffleEnvironment)
        {
            Behavior = behavior,
            InputGates =
            [
                DeploymentTestUtils.CreateGateDescriptor(
                    _location, new IndexRange(0, 0), [new ResultPartitionID()]),
            ],
        }.Build();
        task.StartTaskThread();
        behavior.WaitUntilReached();

        task.CancelExecution();
        // this happens after the gates have been closed
        SpinWait.SpinUntil(() => !behavior.Interruptions.IsEmpty, TaskExtensions.Limit);

        Assert.Equal(isUsingNonBlockingInput, IsOpen());

        behavior.Continue.Set();
        task.WaitForEnd();
        Assert.False(IsOpen());

        bool IsOpen()
        {
            try
            {
                return gate!.PollNext() is null;
            }
            catch (CancelTaskException)
            {
                return false;
            }
        }
    }

    [Fact]
    public void TestNoBackPressureIfTaskNotStarted()
    {
        RuntimeTask task = CreateTask(new InvokableBehavior());
        Assert.False(task.IsBackPressured);
    }

    /// <summary>Not in Java.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestBackPressure(bool duringRestore)
    {
        InvokableBehavior behavior = null!;
        Action<TestInvokable> fillPartition = invokable =>
        {
            IResultPartitionWriter writer = invokable.Environment.AllWriters[0];
            var record = new byte[writer.NumberOfSubpartitions * (32 << 10)];
            while (writer.IsAvailable())
            {
                writer.EmitRecord(record, targetSubpartition: 0);
            }
            behavior.WaitForContinue();
        };
        behavior = duringRestore
            ? new InvokableBehavior { OnRestore = fillPartition }
            : new InvokableBehavior { OnInvoke = fillPartition };
        RuntimeTask task = new TestTaskBuilder(_shuffleEnvironment)
        {
            Behavior = behavior,
            ResultPartitions =
            [
                DeploymentTestUtils.CreatePartitionDescriptor(
                    _location, type: ResultPartitionType.PipelinedBounded),
            ],
        }.Build();
        Assert.False(task.IsBackPressured);

        task.StartTaskThread();
        behavior.WaitUntilReached();
        Assert.True(task.IsBackPressured);

        task.CancelExecution();
        Assert.False(task.IsBackPressured);
        task.WaitForEnd();
        Assert.False(task.IsBackPressured);
    }

    // ------------------------------------------------------------------------
    //  Termination
    // ------------------------------------------------------------------------

    [Fact]
    public async Task TestTerminationFutureCompletesOnNormalExecution()
    {
        InvokableBehavior behavior = null!;
        behavior = new InvokableBehavior { OnInvoke = _ => behavior.WaitForContinue() };
        // run the task asynchronous, and wait till the task is in invoke
        RuntimeTask task = Start(behavior);

        Assert.False(task.TerminationFuture.IsCompleted);

        behavior.Continue.Set();

        Assert.Equal(ExecutionState.Finished, await task.TerminationFuture.OrTimeout());
    }

    [Fact]
    public async Task TestTerminationFutureCompletesOnImmediateCancellation()
    {
        RuntimeTask task = CreateTask(new InvokableBehavior());

        task.CancelExecution();

        Assert.False(task.TerminationFuture.IsCompleted);

        // run the task asynchronous
        task.StartTaskThread();

        Assert.Equal(ExecutionState.Canceled, await task.TerminationFuture.OrTimeout());
    }

    [Fact]
    public async Task TestTerminationFutureCompletesOnErrorInInvoke()
    {
        RuntimeTask task =
            CreateTask(new InvokableBehavior { OnInvoke = _ => throw new FlinkException("test") });

        // run the task asynchronous
        task.StartTaskThread();

        Assert.Equal(ExecutionState.Failed, await task.TerminationFuture.OrTimeout());
    }

    // ------------------------------------------------------------------------
    //  Checkpoints and events
    // ------------------------------------------------------------------------

    [Fact]
    public void TestDeclineCheckpoint()
    {
        const long RejectedExecution = 2;
        const long Throwing = 3;
        const long TriggeringFailed = 4;
        const long Successful = 5;
        var failure = new FlinkException("test");
        var checkpointResponder = new TestCheckpointResponder();
        InvokableBehavior behavior = null!;
        behavior = new InvokableBehavior
        {
            OnInvoke = _ => behavior.WaitForContinue(),
            OnTriggerCheckpoint = checkpoint => checkpoint.CheckpointId switch
            {
                RejectedExecution => throw new ITaskMailbox.MailboxClosedException("test"),
                Throwing => Task.FromException<bool>(failure),
                TriggeringFailed => Task.FromResult(false),
                _ => Task.FromResult(true),
            },
        };
        RuntimeTask task = new TestTaskBuilder(_shuffleEnvironment)
        {
            Behavior = behavior,
            CheckpointResponder = checkpointResponder,
        }.Build();
        AssertCheckpointDeclined(1, CheckpointFailureReason.CheckpointDeclinedTaskNotReady);
        task.StartTaskThread();
        behavior.WaitUntilReached();

        AssertCheckpointDeclined(RejectedExecution, CheckpointFailureReason.CheckpointDeclinedTaskClosing);
        AssertCheckpointDeclined(Throwing, CheckpointFailureReason.TaskFailure, failure);
        AssertCheckpointDeclined(TriggeringFailed, CheckpointFailureReason.TaskFailure);
        task.TriggerCheckpointBarrier(Successful, 1, CheckpointOptions.ForCheckpointWithDefaultLocation());
        Assert.Empty(checkpointResponder.Declined);
        Assert.Equal(ExecutionState.Running, task.ExecutionState);

        behavior.Continue.Set();
        task.WaitForEnd();

        Assert.Equal(ExecutionState.Finished, task.ExecutionState);

        void AssertCheckpointDeclined(
            long checkpointId, CheckpointFailureReason failureReason, Exception? cause = null)
        {
            task.TriggerCheckpointBarrier(
                checkpointId, 1, CheckpointOptions.ForCheckpointWithDefaultLocation());

            Assert.True(checkpointResponder.Declined.TryDequeue(out var decline));
            Assert.Equal(task.JobID, decline.JobId);
            Assert.Equal(task.ExecutionId, decline.Task);
            Assert.Equal(checkpointId, decline.CheckpointId);
            Assert.Equal(failureReason, decline.Cause.CheckpointFailureReason);
            Assert.StartsWith("Task name with subtask : Test Task (1/1)#0", decline.Cause.Message);
            Assert.Same(cause, decline.Cause.InnerException);
            Assert.Empty(checkpointResponder.Declined);
        }
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestFailureOfCheckpointCalls()
    {
        Test(
            task => task.TriggerCheckpointBarrier(7, 1, CheckpointOptions.ForCheckpointWithDefaultLocation()),
            "Error while triggering checkpoint 7 for Test Task (1/1)#0");
        Test(task => task.NotifyCheckpointComplete(7), "Error while notify checkpoint Complete.");
        Test(task => task.NotifyCheckpointAborted(7, 6), "Error while notify checkpoint Abort.");

        void Test(Action<RuntimeTask> call, string message)
        {
            var failure = new FlinkException("test");
            InvokableBehavior behavior = null!;
            behavior = new InvokableBehavior
            {
                OnInvoke = _ => behavior.Block(),
                OnTriggerCheckpoint = _ => throw failure,
                OnNotification = _ => throw failure,
            };
            RuntimeTask task = Start(behavior);

            call(task);
            task.WaitForEnd();

            Assert.Equal(ExecutionState.Failed, task.ExecutionState);
            Assert.Equal(message, task.FailureCause!.Message);
            Assert.Same(failure, task.FailureCause.InnerException);
        }
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestNotificationsAboutCheckpoints()
    {
        List<string> notifications = [];
        Exception? failure = null;
        InvokableBehavior behavior = null!;
        behavior = new InvokableBehavior
        {
            OnInvoke = _ => behavior.WaitForContinue(),
            OnNotification = notification =>
            {
                notifications.Add(notification);
                if (failure is not null)
                {
                    throw failure;
                }
            },
        };
        RuntimeTask task = CreateTask(behavior);
        task.NotifyCheckpointComplete(1);
        task.NotifyCheckpointAborted(1, 0);
        task.NotifyCheckpointSubsumed(1);
        Assert.Empty(notifications);
        task.StartTaskThread();
        behavior.WaitUntilReached();

        task.NotifyCheckpointComplete(2);
        task.NotifyCheckpointAborted(3, 2);
        task.NotifyCheckpointSubsumed(1);
        // the task is about to end
        failure = new ITaskMailbox.MailboxClosedException("test");
        task.NotifyCheckpointComplete(4);
        task.NotifyCheckpointSubsumed(2);
        // this can't make the task fail
        failure = new FlinkException("test");
        Assert.Same(failure, Assert.Throws<FlinkException>(() => task.NotifyCheckpointSubsumed(4)));

        Assert.Equal(ExecutionState.Running, task.ExecutionState);
        Assert.Equal(
            ["complete 2", "abort 3, latest 2", "subsume 1", "complete 4", "subsume 2", "subsume 4"],
            notifications);
        behavior.Continue.Set();
        task.WaitForEnd();
        Assert.Equal(ExecutionState.Finished, task.ExecutionState);
        task.NotifyCheckpointComplete(5);
        Assert.Equal(6, notifications.Count);
    }

    /// <summary>Not in Java. As long as a task restores its state, it takes no part in checkpoints.</summary>
    [Fact]
    public void TestCheckpointCallsDuringRestore()
    {
        List<string> notifications = [];
        var checkpointResponder = new TestCheckpointResponder();
        InvokableBehavior behavior = null!;
        behavior = new InvokableBehavior
        {
            OnRestore = _ => behavior.WaitForContinue(),
            OnNotification = notifications.Add,
        };
        RuntimeTask task = new TestTaskBuilder(_shuffleEnvironment)
        {
            Behavior = behavior,
            CheckpointResponder = checkpointResponder,
        }.Build();
        task.StartTaskThread();
        behavior.WaitUntilReached();

        task.NotifyCheckpointComplete(1);
        task.TriggerCheckpointBarrier(2, 1, CheckpointOptions.ForCheckpointWithDefaultLocation());

        Assert.Empty(notifications);
        Assert.Equal(
            CheckpointFailureReason.CheckpointDeclinedTaskNotReady,
            Assert.Single(checkpointResponder.Declined).Cause.CheckpointFailureReason);
        behavior.Continue.Set();
        task.WaitForEnd();
        Assert.Equal(ExecutionState.Finished, task.ExecutionState);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestInvokableWithoutCheckpoints()
    {
        InvokableBehavior behavior = null!;
        behavior = new InvokableBehavior { OnInvoke = _ => behavior.WaitForContinue() };
        RuntimeTask task = new TestTaskBuilder(_shuffleEnvironment)
        {
            Behavior = behavior,
            Invokable = typeof(InvokableWithoutCheckpoints),
        }.Build();
        task.StartTaskThread();
        behavior.WaitUntilReached();

        Assert.Equal(
            "invokable is not checkpointable",
            Assert.Throws<InvalidOperationException>(() => task.NotifyCheckpointComplete(1)).Message);
        Assert.Throws<InvalidOperationException>(() =>
            task.TriggerCheckpointBarrier(1, 1, CheckpointOptions.ForCheckpointWithDefaultLocation()));
        // it doesn't have operators with a coordinator either
        task.DeliverOperatorEvent(new OperatorID(), new TestOperatorEvent(1));

        behavior.Continue.Set();
        task.WaitForEnd();
        Assert.Equal(ExecutionState.Finished, task.ExecutionState);
    }

    /// <summary>Not in Java.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestOperatorEvents(bool duringRestore)
    {
        List<(OperatorID, IOperatorEvent)> events = [];
        InvokableBehavior behavior = null!;
        behavior = new InvokableBehavior
        {
            OnRestore = duringRestore ? _ => behavior.WaitForContinue() : null,
            OnInvoke = duringRestore ? null : _ => behavior.WaitForContinue(),
            OnOperatorEvent = (@operator, @event) => events.Add((@operator, @event)),
        };
        RuntimeTask task = CreateTask(behavior);
        var operatorId = new OperatorID();
        AssertNotRunning(ExecutionState.Created);
        task.StartTaskThread();
        behavior.WaitUntilReached();

        task.DeliverOperatorEvent(operatorId, new TestOperatorEvent(1));

        Assert.Equal([(operatorId, new TestOperatorEvent(1))], events);
        behavior.Continue.Set();
        task.WaitForEnd();
        AssertNotRunning(ExecutionState.Finished);
        Assert.Single(events);

        void AssertNotRunning(ExecutionState state)
        {
            var e = Assert.Throws<TaskNotRunningException>(
                () => task.DeliverOperatorEvent(operatorId, new TestOperatorEvent(2)));
            Assert.Equal($"Task is not running, but in state {state}", e.Message);
        }
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestFailureOfOperatorEvent()
    {
        var failure = new FlinkException("test");
        InvokableBehavior behavior = null!;
        behavior = new InvokableBehavior
        {
            OnInvoke = _ => behavior.Block(),
            OnOperatorEvent = (_, _) => throw failure,
        };
        RuntimeTask task = Start(behavior);

        var e = Assert.Throws<FlinkException>(
            () => task.DeliverOperatorEvent(new OperatorID(), new TestOperatorEvent(1)));
        task.WaitForEnd();

        Assert.Equal("Error while handling operator event", e.Message);
        Assert.Same(failure, e.InnerException);
        Assert.Same(e, task.FailureCause);
    }

    /// <summary>Not in Java. A task that is being cancelled gets no more events. If it has got one before, it
    /// doesn't matter that it can't process it.</summary>
    [Fact]
    public void TestOperatorEventsDuringCancellation()
    {
        RuntimeTask task = null!;
        InvokableBehavior behavior = null!;
        behavior = new InvokableBehavior
        {
            OnInvoke = _ => behavior.WaitForContinueUninterruptibly(),
            OnOperatorEvent = (_, _) =>
            {
                task.CancelExecution();
                throw new FlinkException("test");
            },
        };
        task = Start(behavior);

        task.DeliverOperatorEvent(new OperatorID(), new TestOperatorEvent(1));

        Assert.Equal(ExecutionState.Canceling, task.ExecutionState);
        Assert.Equal(
            "Task is not running, but in state Canceling",
            Assert.Throws<TaskNotRunningException>(
                () => task.DeliverOperatorEvent(new OperatorID(), new TestOperatorEvent(2))).Message);
        behavior.Continue.Set();
        task.WaitForEnd();
        Assert.Equal(ExecutionState.Canceled, task.ExecutionState);
        Assert.Null(task.FailureCause);
    }

    // ------------------------------------------------------------------------
    //  Helpers
    // ------------------------------------------------------------------------

    private RuntimeTask CreateTask(InvokableBehavior behavior) =>
        new TestTaskBuilder(_shuffleEnvironment)
        {
            Behavior = behavior,
            TaskManagerActions = _taskManagerActions,
        }.Build();

    /// <summary>Starts a task and waits until its invokable has come to the place at which it
    /// waits.</summary>
    private RuntimeTask Start(
        InvokableBehavior behavior, long cancellationInterval = 30_000, long cancellationTimeout = 180_000)
    {
        RuntimeTask task = new TestTaskBuilder(_shuffleEnvironment)
        {
            Behavior = behavior,
            TaskManagerActions = _taskManagerActions,
            TaskManagerConfiguration = CreateConfiguration(cancellationInterval, cancellationTimeout),
        }.Build();
        task.StartTaskThread();
        behavior.WaitUntilReached();
        return task;
    }

    private static Configuration CreateConfiguration(long cancellationInterval, long cancellationTimeout)
    {
        var configuration = new Configuration();
        configuration.Set(
            TaskManagerOptions.TaskCancellationInterval, TimeSpan.FromMilliseconds(cancellationInterval));
        configuration.Set(
            TaskManagerOptions.TaskCancellationTimeout, TimeSpan.FromMilliseconds(cancellationTimeout));
        return configuration;
    }

    /// <summary>Checks which states the task has reported.</summary>
    private void AssertStates(params ExecutionState[] states) =>
        Assert.Equal(states, _taskManagerActions.States.Select(state => state.ExecutionState));

    private void AssertAllBuffersGivenBack() =>
        Assert.Equal(1024, _shuffleEnvironment.NetworkBufferPool.NumberOfAvailableMemorySegments);

    /// <summary>Waits when a task reports its state, so that an interruption of its thread is
    /// noticed.</summary>
    private sealed class WaitingTaskManagerActions : RecordingTaskManagerActions
    {
        public override void UpdateTaskExecutionState(TaskExecutionState taskExecutionState)
        {
            Thread.Sleep(1);
            base.UpdateTaskExecutionState(taskExecutionState);
        }
    }

    /// <summary>Customized TaskManagerActions that interrupts task thread on fatal error.</summary>
    private sealed class InterruptOnFatalErrorTaskManagerActions : RecordingTaskManagerActions
    {
        public Thread? ExecutingThread { get; set; }

        public Action? OnFatalError { get; init; }

        public override void NotifyFatalError(string message, Exception? cause)
        {
            base.NotifyFatalError(message, cause);
            if (ExecutingThread is not null)
            {
                Interruption.Interrupt(ExecutingThread);
            }
            OnFatalError?.Invoke();
        }
    }

    private sealed class TestTaskEvent : TaskEvent
    {
        public override void Read(FlinkNet.Core.Memory.IDataInputView @in)
        {
        }

        public override void Write(FlinkNet.Core.Memory.IDataOutputView @out)
        {
        }
    }

    private sealed class DelegatingEventListener : FlinkNet.Runtime.Util.Event.IEventListener<TaskEvent>
    {
        public void OnEvent(TaskEvent @event)
        {
        }
    }

    private sealed record TestOperatorEvent(int Value) : IOperatorEvent;

    /// <summary>A partition that does something while it gets its buffers.</summary>
    private sealed class PartitionWithSetup(Action setup) : MockResultPartitionWriter
    {
        public override void Setup() => setup();
    }

    /// <summary>Gives each task the same partition.</summary>
    private sealed class PartitionShuffleEnvironment(IResultPartitionWriter partition)
        : IShuffleEnvironment<IResultPartitionWriter, IndexedInputGate>
    {
        public int Start() => 0;

        public ShuffleIOOwnerContext CreateShuffleIOOwnerContext(
            string ownerName, ExecutionAttemptID executionAttemptID, IMetricGroup parentGroup) =>
            new(ownerName, executionAttemptID, parentGroup, parentGroup, parentGroup);

        public IReadOnlyList<IResultPartitionWriter> CreateResultPartitionWriters(
            ShuffleIOOwnerContext ownerContext,
            IReadOnlyList<ResultPartitionDeploymentDescriptor> resultPartitionDeploymentDescriptors) =>
            [partition];

        public void ReleasePartitionsLocally(IReadOnlyCollection<ResultPartitionID> partitionIds)
        {
        }

        public IReadOnlyCollection<ResultPartitionID> GetPartitionsOccupyingLocalResources() => [];

        public IReadOnlyList<IndexedInputGate> CreateInputGates(
            ShuffleIOOwnerContext ownerContext,
            IReadOnlyList<InputGateDeploymentDescriptor> inputGateDeploymentDescriptors) => [];

        public void Dispose()
        {
        }
    }

    /// <summary>An invokable that can't be created.</summary>
    internal abstract class InvokableNonInstantiable : InvokableWithoutCheckpoints
    {
        public InvokableNonInstantiable(IEnvironment environment)
            : base(environment)
        {
        }
    }

    internal sealed class InvokableWithoutConstructor() : InvokableWithoutCheckpoints(null!);

    /// <summary>An invokable that neither takes part in checkpoints nor has operators with a
    /// coordinator.</summary>
    internal class InvokableWithoutCheckpoints(IEnvironment environment) : ITaskInvokable
    {
        public bool IsUsingNonBlockingInput => false;

        public void Restore()
        {
        }

        public void Invoke() => InvokableBehavior.Get(environment.ExecutionId).OnInvoke!(null!);

        public void CleanUp(Exception? throwable)
        {
        }

        public void Cancel()
        {
        }

        public void MaybeInterruptOnCancel(Thread toInterrupt, string? taskName, long? timeout) =>
            Interruption.Interrupt(toInterrupt);
    }
}
