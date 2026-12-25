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

using FlinkNet.Configuration;
using FlinkNet.Runtime.Rpc;
using FlinkNet.Runtime.Rpc.Exceptions;
using FlinkNet.Runtime.Rpc.Local;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Tests.TestUtils.Logging;
using Microsoft.Extensions.Logging;
using Xunit;

namespace FlinkNet.Tests.Runtime.Rpc.Local;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Tests for the calls of gateways.</summary>
public class RpcGatewayTest(RpcServiceFixture fixture) : IClassFixture<RpcServiceFixture>
{
    private readonly IRpcService _rpcService = fixture.RpcService;

    // ------------------------------------------------------------------------
    //  Methods of a gateway
    // ------------------------------------------------------------------------

    [Fact]
    public async Task MethodsCanHaveAnyForm()
    {
        await using var endpoint = new MethodsEndpoint(_rpcService);
        endpoint.Start();
        IMethodsGateway gateway = await _rpcService.Connect<IMethodsGateway>(endpoint.Address);
        var reference = new object();

        Assert.Equal("int 1", await gateway.Overloaded(1).OrTimeout());
        Assert.Equal("string a", await gateway.Overloaded("a").OrTimeout());
        Assert.Equal("7, x, [1, 2]", await gateway.WithDefaults(7, array: [1, 2]).OrTimeout());
        Assert.Equal(["a", "b"], await gateway.Generic("a", "b").OrTimeout());
        Assert.Equal([1, 2], await gateway.Generic(1, 2).OrTimeout());
        Assert.Equal("default", await gateway.DefaultImplementation().OrTimeout());
        Assert.Equal(Guid.Empty, gateway.BlockingValueType());
        Assert.Equal(5, gateway.Property);

        // Arguments and results are not copied
        Assert.Same(reference, await gateway.Same(reference).OrTimeout());
    }

    [Fact]
    public async Task SomeSignaturesAreNotSupported()
    {
        await using var endpoint = new UnsupportedEndpoint(_rpcService);
        endpoint.Start();
        IUnsupportedGateway gateway = endpoint.GetSelfGateway<IUnsupportedGateway>();
        int value = 0;

        const string noValueTask = "cannot return a ValueTask. Return a Task instead.";
        AssertNotSupported(noValueTask, () => _ = gateway.ValueTask());
        AssertNotSupported(noValueTask, () => _ = gateway.ValueTaskOf());
        AssertNotSupported("cannot have ref, out or in parameters.", () => gateway.Ref(ref value));
        AssertNotSupported("cannot have ref, out or in parameters.", () => gateway.Out(out value));
        AssertNotSupported("cannot have ref, out or in parameters.", () => gateway.In(in value));
        AssertNotSupported(
            "The rpc timeout parameter must be of type System.TimeSpan. The type System.Int32 is not "
            + "supported.",
            () => _ = gateway.WrongTimeout(5));

        static void AssertNotSupported(string message, Action call) =>
            Assert.EndsWith(message, Assert.Throws<NotSupportedException>(call).Message);
    }

    [Fact]
    public async Task AGatewayKnowsItsEndpointWithoutACall()
    {
        var endpoint = new MethodsEndpoint(_rpcService, "known");
        IMethodsGateway gateway = await _rpcService.Connect<IMethodsGateway>(endpoint.Address);
        IMethodsGateway selfGateway = endpoint.GetSelfGateway<IMethodsGateway>();

        Assert.Equal("rpc://flink/known", gateway.Address);
        Assert.Equal("localhost", gateway.Hostname);
        Assert.Equal("IMethodsGateway(rpc://flink/known)", gateway.ToString());
        Assert.Equal("IMethodsGateway(rpc://flink/known)", selfGateway.ToString());
        Assert.NotEqual(gateway, selfGateway);
        Assert.Equal(gateway, gateway);

        await endpoint.CloseAsync().OrTimeout();
        Assert.Equal("rpc://flink/known", gateway.Address);
    }

    [Fact]
    public async Task AGatewayHasToBeAnInterface()
    {
        await using var endpoint = new MethodsEndpoint(_rpcService);

        var exception = await Assert.ThrowsAsync<ArgumentException>(
            () => _rpcService.Connect<MethodsEndpoint>(endpoint.Address));
        Assert.Contains("must be an interface", exception.Message);
    }

    // ------------------------------------------------------------------------
    //  Answers
    // ------------------------------------------------------------------------

    [Fact]
    public async Task TheCallerGetsTheExceptionOfAFunction()
    {
        await using TestingRpcEndpoint endpoint = StartEndpoint();
        var error = new InvalidOperationException("the function fails");

        foreach (Task call in new[]
                 {
                     endpoint.Call((Func<int>)(() => throw error)),
                     endpoint.Call((Func<Task>)(() => throw error)),
                     endpoint.Call((Func<Task<int>>)(() => throw error)),
                 })
        {
            Assert.Same(
                error, await Assert.ThrowsAsync<InvalidOperationException>(() => call.OrTimeout()));
        }
    }

    [Fact]
    public async Task ACancelledTaskCancelsTheCall()
    {
        await using TestingRpcEndpoint endpoint = StartEndpoint();
        var token = new CancellationToken(true);

        Task<int> call = endpoint.Call(() => Task.FromCanceled<int>(token));

        var exception = await Assert.ThrowsAsync<TaskCanceledException>(() => call.OrTimeout());
        Assert.True(call.IsCanceled);
        Assert.Equal(token, exception.CancellationToken);
    }

    [Fact]
    public async Task TheCallerGetsAllExceptionsOfATask()
    {
        await using TestingRpcEndpoint endpoint = StartEndpoint();
        var first = new InvalidOperationException("first");
        var second = new IOException("second");

        Task call = endpoint.Call(
            () => Task.WhenAll(Task.FromException(first), Task.FromException(second)));
        await Assert.ThrowsAsync<InvalidOperationException>(() => call.OrTimeout());

        Assert.Equal([first, second], call.Exception!.InnerExceptions);
    }

    [Fact]
    public async Task AMissingTaskIsAnError()
    {
        await using var endpoint = new MethodsEndpoint(_rpcService);
        endpoint.Start();

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(
            () => endpoint.GetSelfGateway<IMethodsGateway>().NoTask().OrTimeout());

        Assert.Equal(
            "RpcInvocation(IMethodsGateway.NoTask()) returned null instead of a task.", exception.Message);
    }

    [Fact]
    public async Task ABlockingMethodThrowsAnRpcException()
    {
        await using var endpoint = new MethodsEndpoint(_rpcService);
        endpoint.Start();
        IMethodsGateway gateway = endpoint.GetSelfGateway<IMethodsGateway>();

        var exception = Assert.Throws<RpcException>(() => gateway.Blocking(TimeSpan.FromSeconds(60), null));
        Assert.Equal("Failure while obtaining synchronous RPC result.", exception.Message);
        Assert.IsType<ArgumentNullException>(exception.InnerException);

        using var unblock = new ManualResetEventSlim();
        exception = Assert.Throws<RpcException>(
            () => gateway.Blocking(TimeSpan.FromMilliseconds(1), unblock));
        Assert.IsType<TimeoutException>(exception.InnerException);

        unblock.Set();
        Assert.Equal("done", gateway.Blocking(TimeSpan.FromSeconds(60), unblock));
    }

    [Fact]
    public async Task TheExceptionOfAOneWayMethodIsLogged()
    {
        await using var endpoint = new MethodsEndpoint(_rpcService);
        endpoint.Start();
        IMethodsGateway gateway = endpoint.GetSelfGateway<IMethodsGateway>();
        using var loggerAuditing = new LoggerAuditing(typeof(LocalRpcServer), LogLevel.Error);
        var error = new InvalidOperationException("Nobody waits for this method");

        gateway.OneWay(error);
        Assert.Equal("int 1", await gateway.Overloaded(1).OrTimeout());

        LogEvent logEvent = Assert.Single(loggerAuditing.Events, logEvent => logEvent.Exception == error);
        Assert.Equal(
            "Error while executing remote procedure call IMethodsGateway.OneWay(Exception).",
            logEvent.Message);
    }

    [Fact]
    public async Task TheExceptionOfOtherMethodsIsOnlyLoggedForDebugging()
    {
        await using var endpoint = new MethodsEndpoint(_rpcService);
        endpoint.Start();
        using var loggerAuditing = new LoggerAuditing(typeof(LocalRpcServer), LogLevel.Debug);

        var exception = Assert.Throws<RpcException>(
            () => endpoint.GetSelfGateway<IMethodsGateway>().Blocking(TimeSpan.FromSeconds(60), null));

        LogEvent logEvent = Assert.Single(
            loggerAuditing.Events, logEvent => logEvent.Exception == exception.InnerException);
        Assert.Equal(LogLevel.Debug, logEvent.Level);
        Assert.Equal(
            "Reporting back error thrown in remote procedure "
            + "IMethodsGateway.Blocking(TimeSpan, ManualResetEventSlim)",
            logEvent.Message);
    }

    [Fact]
    public async Task TheMessagesDoNotContainTheArguments()
    {
        var endpoint = new MethodsEndpoint(_rpcService, "silent");
        IMethodsGateway gateway = endpoint.GetSelfGateway<IMethodsGateway>();

        var exception = await Assert.ThrowsAsync<EndpointNotStartedException>(
            () => gateway.Overloaded("password").OrTimeout());
        Assert.Equal(
            "Discard message RpcInvocation(IMethodsGateway.Overloaded(String)), because the rpc endpoint "
            + "rpc://flink/silent has not been started yet.",
            exception.Message);

        await endpoint.CloseAsync().OrTimeout();
        var unreachable = await Assert.ThrowsAsync<RecipientUnreachableException>(
            () => gateway.Overloaded("password").OrTimeout());
        Assert.StartsWith(
            "Could not send message [RpcInvocation(IMethodsGateway.Overloaded(String))] from sender "
            + "[unknown] to recipient [rpc://flink/silent], because the recipient is unreachable.",
            unreachable.Message);
    }

    // ------------------------------------------------------------------------
    //  Timeouts
    // ------------------------------------------------------------------------

    [Fact]
    public async Task TheConfigurationDeterminesTheTimeoutOfOtherMethods()
    {
        var configuration = new Configuration();
        configuration.Set(RpcOptions.AskTimeoutDuration, TimeSpan.FromMilliseconds(20));
        configuration.Set(RpcOptions.CaptureAskCallstack, false);
        IRpcService rpcService = IRpcSystem.Load().LocalServiceBuilder(configuration).CreateAndStart();
        var endpoint = new MethodsEndpoint(rpcService, "slow");
        endpoint.Start();
        IMethodsGateway gateway = endpoint.GetSelfGateway<IMethodsGateway>();

        Task call = gateway.Never();
        var exception = await Assert.ThrowsAsync<TimeoutException>(() => call.OrTimeout());

        Assert.Equal(
            "Invocation of [RpcInvocation(IMethodsGateway.Never())] at recipient [rpc://flink/slow] timed "
            + "out after 00:00:00.0200000. This is usually because the recipient needs more time for "
            + "responding, due to problems like a slow machine, or because something blocks its main thread. "
            + "If it needs more time, you can try to increase pekko.ask.timeout.",
            exception.Message);
        Assert.DoesNotContain(
            nameof(TheConfigurationDeterminesTheTimeoutOfOtherMethods),
            exception.StackTrace!.Split("--- End of stack trace")[0]);

        await rpcService.CloseAsync().OrTimeout();
    }

    [Fact]
    public async Task ATimeoutHasToBePositive()
    {
        await using var endpoint = new MethodsEndpoint(_rpcService, "timeouts");
        endpoint.Start();
        IMethodsGateway gateway = endpoint.GetSelfGateway<IMethodsGateway>();

        foreach (TimeSpan timeout in new[] { TimeSpan.Zero, TimeSpan.FromTicks(-1), TimeSpan.FromHours(-1) })
        {
            var exception = await Assert.ThrowsAsync<ArgumentException>(
                () => gateway.Later(timeout, Task.FromResult(1)).OrTimeout());
            Assert.Equal(
                "Timeout length must be positive, message [RpcInvocation(IMethodsGateway.Later(TimeSpan, "
                + "Task`1))] not sent to [rpc://flink/timeouts].",
                exception.Message);
        }
        Assert.Equal(0, endpoint.LaterCalls);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ACallCanTakeAnyTime(bool isInfinite)
    {
        await using var endpoint = new MethodsEndpoint(_rpcService);
        endpoint.Start();
        var result = new TaskCompletionSource<int>();

        Task<int> call = endpoint.GetSelfGateway<IMethodsGateway>().Later(
            isInfinite ? RpcUtils.InfTimeout : TimeSpan.MaxValue, result.Task);
        Assert.NotSame(call, await Task.WhenAny(call, Task.Delay(30)));
        result.SetResult(5);

        Assert.Equal(5, await call.OrTimeout());
        Assert.Equal(Timeout.InfiniteTimeSpan, RpcUtils.InfTimeout);
    }

    /// <summary>The timeout is only over much later.</summary>
    [Fact]
    public async Task AnAnsweredCallDoesNotNeedMemoryAnyMore()
    {
        await using var endpoint = new MethodsEndpoint(_rpcService);
        endpoint.Start();

        WeakReference argument = await Call(endpoint.GetSelfGateway<IMethodsGateway>());
        for (int i = 0; i < 100 && argument.IsAlive; i++)
        {
            await Task.Delay(10);
            GC.Collect();
        }

        Assert.False(argument.IsAlive);

        static async Task<WeakReference> Call(IMethodsGateway gateway)
        {
            Task<int> argument = Task.FromResult(12345);
            Assert.Equal(12345, await gateway.Later(TimeSpan.FromHours(1), argument).OrTimeout());
            return new WeakReference(argument);
        }
    }

    [Fact]
    public async Task AnAnswerAfterTheTimeoutIsIgnored()
    {
        await using var endpoint = new MethodsEndpoint(_rpcService);
        endpoint.Start();
        IMethodsGateway gateway = endpoint.GetSelfGateway<IMethodsGateway>();
        var result = new TaskCompletionSource<int>();

        Task<int> call = gateway.Later(TimeSpan.FromMilliseconds(1), result.Task);
        await Assert.ThrowsAsync<TimeoutException>(() => call.OrTimeout());
        result.SetResult(5);
        Assert.Equal("int 1", await gateway.Overloaded(1).OrTimeout());

        Assert.True(call.IsFaulted);
    }

    private TestingRpcEndpoint StartEndpoint()
    {
        var endpoint = new TestingRpcEndpoint(_rpcService);
        endpoint.Start();
        return endpoint;
    }

    // ------------------------------------------------------------------------
    //  test RPC endpoints
    // ------------------------------------------------------------------------

    private interface IMethodsGateway : IRpcGateway
    {
        int Property { get; }

        Task<string> Overloaded(int value);

        Task<string> Overloaded(string value);

        Task<string> WithDefaults(int number, string text = "x", params int[] array);

        Task<List<T>> Generic<T>(T first, T second);

        Task<string> DefaultImplementation() => Task.FromResult("default");

        Guid BlockingValueType();

        Task<object> Same(object reference);

        Task NoTask();

        string Blocking([RpcTimeout] TimeSpan timeout, ManualResetEventSlim? signal);

        void OneWay(Exception error);

        Task Never();

        Task<int> Later([RpcTimeout] TimeSpan timeout, Task<int> result);
    }

    private class MethodsEndpoint(IRpcService rpcService, string? endpointId = null)
        : RpcEndpoint(rpcService, endpointId ?? Guid.NewGuid().ToString()), IMethodsGateway
    {
        public int LaterCalls { get; private set; }

        int IMethodsGateway.Property => IsRunning ? 5 : 0;

        public Task<string> Overloaded(int value) => Task.FromResult($"int {value}");

        public Task<string> Overloaded(string value) => Task.FromResult($"string {value}");

        public Task<string> WithDefaults(int number, string text, params int[] array) =>
            Task.FromResult($"{number}, {text}, [{string.Join(", ", array)}]");

        public Task<List<T>> Generic<T>(T first, T second) => Task.FromResult(new List<T> { first, second });

        public Guid BlockingValueType() => Guid.Empty;

        public Task<object> Same(object reference) => Task.FromResult(reference);

        public Task NoTask() => null!;

        public string Blocking(TimeSpan timeout, ManualResetEventSlim? signal)
        {
            ArgumentNullException.ThrowIfNull(signal);
            signal.WaitOrTimeout();
            return "done";
        }

        public void OneWay(Exception error) => throw error;

        public Task Never() => new TaskCompletionSource().Task;

        public Task<int> Later(TimeSpan timeout, Task<int> result)
        {
            LaterCalls++;
            return result;
        }
    }

    private interface IUnsupportedGateway : IRpcGateway
    {
        ValueTask ValueTask();

        ValueTask<int> ValueTaskOf();

        void Ref(ref int value);

        void Out(out int value);

        void In(in int value);

        Task WrongTimeout([RpcTimeout] int timeout);
    }

    private class UnsupportedEndpoint(IRpcService rpcService) : RpcEndpoint(rpcService), IUnsupportedGateway
    {
        public ValueTask ValueTask() => default;

        public ValueTask<int> ValueTaskOf() => default;

        public void Ref(ref int value)
        {
        }

        public void Out(out int value) => value = 0;

        public void In(in int value)
        {
        }

        public Task WrongTimeout(int timeout) => Task.CompletedTask;
    }
}
