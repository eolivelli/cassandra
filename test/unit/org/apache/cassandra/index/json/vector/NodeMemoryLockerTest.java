/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.index.json.vector;

import java.nio.ByteBuffer;

import com.sun.jna.Native;
import com.sun.jna.Pointer;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import org.apache.cassandra.utils.INativeLibrary;
import org.apache.cassandra.utils.INativeLibrary.MlockResult;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * The space for locked files, and what the locker asks the system for.
 */
public class NodeMemoryLockerTest
{
    private final INativeLibrary library = Mockito.mock(INativeLibrary.class);
    private final ByteBuffer mapping = ByteBuffer.allocateDirect(1000);

    @Before
    public void linkLibrary()
    {
        when(library.isAvailable()).thenReturn(true);
        when(library.tryMunlock(anyLong(), anyLong())).thenReturn(true);
    }

    @Test
    public void testSpaceIsThatOfTheNode()
    {
        NodeMemoryLocker locker = new NodeMemoryLocker(library, 100);
        assertThat(locker.reserve(101)).isFalse();
        assertThat(locker.reserve(60)).isTrue();
        assertThat(locker.reserve(41)).isFalse();
        assertThat(locker.reserve(40)).isTrue();
        assertThat(locker.reserve(1)).isFalse();
        assertThat(locker.reservedBytes()).isEqualTo(100);
        locker.free(60);
        assertThat(locker.reserve(Long.MAX_VALUE)).isFalse();
        assertThat(locker.reserve(50)).isTrue();
        assertThat(locker.reservedBytes()).isEqualTo(90);
        assertThat(new NodeMemoryLocker(library, 0).reserve(1)).isFalse();
    }

    /** A piece in the middle of a mapping has its own address. */
    @Test
    public void testRangeOfAPiece()
    {
        long start = Pointer.nativeValue(Native.getDirectBufferPointer(mapping));
        mapping.position(300).limit(500);
        ByteBuffer piece = mapping.slice();
        when(library.tryMlock(start + 300, 200)).thenReturn(MlockResult.LOCKED);
        NodeMemoryLocker locker = new NodeMemoryLocker(library, 1000);
        assertThat(locker.lock(piece)).isEqualTo(MlockResult.LOCKED);
        locker.unlock(piece);
        verify(library).tryMunlock(start + 300, 200);
    }

    @Test
    public void testWhatCanPassIsTriedAgain()
    {
        for (MlockResult result : MlockResult.values())
        {
            when(library.tryMlock(anyLong(), anyLong())).thenReturn(result);
            NodeMemoryLocker locker = new NodeMemoryLocker(library, 1000);
            assertThat(locker.reserve(10)).isTrue();
            assertThat(locker.lock(mapping)).isEqualTo(result);
            locker.free(10);
            boolean isFinal = result == MlockResult.UNSUPPORTED || result == MlockResult.NOT_PERMITTED;
            assertThat(locker.reserve(10)).as("After %s", result).isEqualTo(!isFinal);
        }
    }

    @Test
    public void testWithoutTheLibrary()
    {
        when(library.isAvailable()).thenReturn(false);
        NodeMemoryLocker locker = new NodeMemoryLocker(library, 1000);
        assertThat(locker.lock(mapping)).isEqualTo(MlockResult.UNSUPPORTED);
        assertThat(locker.reserve(10)).isFalse();
        verify(library, never()).tryMlock(anyLong(), anyLong());
    }
}
