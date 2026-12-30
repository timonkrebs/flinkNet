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

using FlinkNet.Runtime.Io.Network.Partition;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition;

/// <summary>
/// Tests PrioritizedDeque.
///
/// <para>PORT NOTE: Java compares the elements by reference as well, so its tests rely on the cache of small
/// <c>Integer</c>s.</para>
/// </summary>
public class PrioritizedDequeTest
{
    private readonly object _zero = 0;
    private readonly object _one = 1;
    private readonly object _two = 2;
    private readonly object _three = 3;

    [Fact]
    public void TestPrioritizeOnAdd()
    {
        PrioritizedDeque<object> deque = Create(_zero, _one, _two, _three);
        deque.Add(_three, priority: true, prioritize: true);
        Assert.Equal([_three, _zero, _one, _two], deque);
        Assert.Equal(1, deque.NumPriorityElements);
    }

    [Fact]
    public void TestPrioritize()
    {
        PrioritizedDeque<object> deque = Create(_zero, _one, _two, _three);
        deque.Prioritize(_three);
        Assert.Equal([_three, _zero, _one, _two], deque);
    }

    [Fact]
    public void TestGetAndRemove()
    {
        PrioritizedDeque<object> deque = Create(_zero, _one, _two, _one, _three);

        Assert.Same(_one, deque.GetAndRemove(value => value == _one));
        Assert.Equal([_zero, _two, _one, _three], deque);
        Assert.Same(_one, deque.GetAndRemove(value => value == _one));
        Assert.Equal([_zero, _two, _three], deque);

        Assert.Throws<InvalidOperationException>(() => deque.GetAndRemove(value => value == _one));
    }

    [Fact]
    public void TestPriorityElements()
    {
        PrioritizedDeque<object> deque = Create(_zero, _one);
        deque.Add(_two, priority: true, prioritize: false);
        deque.AddPriorityElement(_three);

        // priority elements keep their order
        Assert.Equal([_two, _three, _zero, _one], deque);
        Assert.Equal(2, deque.NumPriorityElements);
        Assert.True(deque.ContainsPriorityElement(_three));
        Assert.False(deque.ContainsPriorityElement(_zero));
        Assert.True(deque.Contains(_zero));

        // an element with priority isn't moved again
        deque.Prioritize(_three);
        Assert.Equal([_two, _three, _zero, _one], deque);

        Assert.Same(_three, deque.GetAndRemove(value => value == _three));
        Assert.Equal(1, deque.NumPriorityElements);
        Assert.Same(_two, deque.Poll());
        Assert.Equal(0, deque.NumPriorityElements);
        Assert.Same(_zero, deque.Peek());
        Assert.Same(_one, deque.PeekLast());

        deque.Clear();
        Assert.True(deque.IsEmpty);
        Assert.Null(deque.Poll());
    }

    [Fact]
    public void TestAddPriorityElementAfterPoll()
    {
        PrioritizedDeque<object> deque = Create(_zero);
        deque.AddPriorityElement(_one);
        deque.AddPriorityElement(_two);
        Assert.Same(_one, deque.Poll());

        deque.AddPriorityElement(_three);

        Assert.Equal([_two, _three, _zero], deque);
    }

    [Fact]
    public void TestClearPriorityElements()
    {
        PrioritizedDeque<object> deque = Create(_zero);
        deque.AddPriorityElement(_one);
        deque.Clear();
        Assert.Equal(0, deque.NumPriorityElements);

        deque.Add(_two);
        deque.AddPriorityElement(_three);
        Assert.Equal([_three, _two], deque);
        Assert.Equal(1, deque.NumPriorityElements);
    }

    private static PrioritizedDeque<object> Create(params object[] elements)
    {
        var deque = new PrioritizedDeque<object>();
        foreach (object element in elements)
        {
            deque.Add(element);
        }
        return deque;
    }
}
