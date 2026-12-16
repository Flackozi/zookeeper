package org.apache.zookeeper.server.watch.llm;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.when;

import java.util.Collections;
import java.util.List;

import org.apache.zookeeper.WatchedEvent;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.Watcher.Event.EventType;
import org.apache.zookeeper.Watcher.Event.KeeperState;
import org.apache.zookeeper.data.ACL;
import org.apache.zookeeper.server.ServerCnxn;
import org.apache.zookeeper.server.watch.WatchManagerOptimized;
import org.apache.zookeeper.server.watch.WatcherOrBitSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class TOT4WatchManagerOptimizedTest {

    private WatchManagerOptimized manager;

    private Watcher w1;
    private Watcher w2;
    private Watcher w3;

    private static final String PATH_A = "/a";
    private static final String PATH_B = "/b";
    private static final String PATH_C = "/c";

    private static final long ZXID = 1L;

    private static final List<ACL> EMPTY_ACL = Collections.emptyList();

    @BeforeEach
    void setUp() {
        manager = new WatchManagerOptimized();

        w1 = mock(Watcher.class);
        w2 = mock(Watcher.class);
        w3 = mock(Watcher.class);
    }

    @AfterEach
    void tearDown() {
        manager.shutdown();
    }

// ============================================================
// Constructor
// ============================================================

    @Test
    void constructorCreatesEmptyManager() {
        assertNotNull(manager);
        assertEquals(0, manager.size());

        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertFalse(manager.containsWatcher(PATH_B, w2));
    }

    @Test
    void constructorCreatesManagerReadyForRegistrations() {
        assertTrue(manager.addWatch(PATH_A, w1));

        assertTrue(manager.containsWatcher(PATH_A, w1));
        assertEquals(1, manager.size());
    }

// ============================================================
// addWatch(String path, Watcher watcher)
// ============================================================

    @Test
    void addWatchReturnsTrueForNewRegistration() {
        boolean added = manager.addWatch(PATH_A, w1);

        assertTrue(added);
        assertTrue(manager.containsWatcher(PATH_A, w1));
        assertEquals(1, manager.size());
    }

    @Test
    void addWatchReturnsFalseForDuplicateRegistration() {
        assertTrue(manager.addWatch(PATH_A, w1));

        boolean addedAgain = manager.addWatch(PATH_A, w1);

        assertFalse(addedAgain);
        assertTrue(manager.containsWatcher(PATH_A, w1));
        assertEquals(1, manager.size());
    }

    @Test
    void addWatchAllowsDifferentWatchersOnSamePath() {
        assertTrue(manager.addWatch(PATH_A, w1));
        assertTrue(manager.addWatch(PATH_A, w2));

        assertTrue(manager.containsWatcher(PATH_A, w1));
        assertTrue(manager.containsWatcher(PATH_A, w2));

        assertEquals(2, manager.size());
    }

    @Test
    void addWatchAllowsSameWatcherOnDifferentPaths() {
        assertTrue(manager.addWatch(PATH_A, w1));
        assertTrue(manager.addWatch(PATH_B, w1));

        assertTrue(manager.containsWatcher(PATH_A, w1));
        assertTrue(manager.containsWatcher(PATH_B, w1));

        assertEquals(2, manager.size());
    }

    @Test
    void addWatchCountsOnlyDistinctPathWatcherPairs() {
        assertTrue(manager.addWatch(PATH_A, w1));
        assertTrue(manager.addWatch(PATH_A, w2));
        assertTrue(manager.addWatch(PATH_B, w1));

        assertFalse(manager.addWatch(PATH_A, w1));
        assertFalse(manager.addWatch(PATH_A, w2));
        assertFalse(manager.addWatch(PATH_B, w1));

        assertEquals(3, manager.size());
    }

    @Test
    void addWatchRejectsStaleServerConnection() {
        ServerCnxn staleWatcher = mock(ServerCnxn.class);
        when(staleWatcher.isStale()).thenReturn(true);

        boolean added = manager.addWatch(PATH_A, staleWatcher);

        assertFalse(added);
        assertFalse(manager.containsWatcher(PATH_A, staleWatcher));
        assertEquals(0, manager.size());
    }

    @Test
    void addWatchAcceptsNonStaleServerConnection() {
        ServerCnxn activeWatcher = mock(ServerCnxn.class);
        when(activeWatcher.isStale()).thenReturn(false);

        boolean added = manager.addWatch(PATH_A, activeWatcher);

        assertTrue(added);
        assertTrue(manager.containsWatcher(PATH_A, activeWatcher));
        assertEquals(1, manager.size());
    }

    @Test
    void addWatchRejectsNullPath() {
        assertThrows(
                NullPointerException.class,
                () -> manager.addWatch(null, w1)
        );

        assertEquals(0, manager.size());
    }

    @Test
    void addWatchAllowsRegistrationAfterPreviousWatchWasTriggered() {
        assertTrue(manager.addWatch(PATH_A, w1));

        manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                EMPTY_ACL
        );

        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertEquals(0, manager.size());

        assertTrue(manager.addWatch(PATH_A, w1));

        assertTrue(manager.containsWatcher(PATH_A, w1));
        assertEquals(1, manager.size());
    }

// ============================================================
// containsWatcher(String path, Watcher watcher)
// ============================================================

    @Test
    void containsWatcherReturnsFalseForEmptyManager() {
        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertEquals(0, manager.size());
    }

    @Test
    void containsWatcherReturnsTrueForRegisteredPair() {
        manager.addWatch(PATH_A, w1);

        assertTrue(manager.containsWatcher(PATH_A, w1));
        assertEquals(1, manager.size());
    }

    @Test
    void containsWatcherReturnsFalseForDifferentWatcher() {
        manager.addWatch(PATH_A, w1);

        assertFalse(manager.containsWatcher(PATH_A, w2));
        assertTrue(manager.containsWatcher(PATH_A, w1));

        assertEquals(1, manager.size());
    }

    @Test
    void containsWatcherReturnsFalseForDifferentPath() {
        manager.addWatch(PATH_A, w1);

        assertFalse(manager.containsWatcher(PATH_B, w1));
        assertTrue(manager.containsWatcher(PATH_A, w1));

        assertEquals(1, manager.size());
    }

    @Test
    void containsWatcherDoesNotModifyRegistrations() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_A, w2);

        assertTrue(manager.containsWatcher(PATH_A, w1));
        assertTrue(manager.containsWatcher(PATH_A, w1));
        assertTrue(manager.containsWatcher(PATH_A, w2));

        assertEquals(2, manager.size());
    }

    @Test
    void containsWatcherReturnsFalseAfterRemoval() {
        manager.addWatch(PATH_A, w1);

        assertTrue(manager.removeWatcher(PATH_A, w1));

        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertEquals(0, manager.size());
    }

    @Test
    void containsWatcherRejectsNullPath() {
        assertThrows(
                NullPointerException.class,
                () -> manager.containsWatcher(null, w1)
        );

        assertEquals(0, manager.size());
    }

// ============================================================
// removeWatcher(String path, Watcher watcher)
// ============================================================

    @Test
    void removeWatcherOnPathReturnsTrueForExistingRegistration() {
        manager.addWatch(PATH_A, w1);

        boolean removed = manager.removeWatcher(PATH_A, w1);

        assertTrue(removed);
        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertEquals(0, manager.size());
    }

    @Test
    void removeWatcherOnPathReturnsFalseForMissingPath() {
        manager.addWatch(PATH_A, w1);

        boolean removed = manager.removeWatcher(PATH_B, w1);

        assertFalse(removed);
        assertTrue(manager.containsWatcher(PATH_A, w1));
        assertEquals(1, manager.size());
    }

    @Test
    void removeWatcherOnPathReturnsFalseForUnregisteredWatcher() {
        manager.addWatch(PATH_A, w1);

        boolean removed = manager.removeWatcher(PATH_A, w2);

        assertFalse(removed);
        assertTrue(manager.containsWatcher(PATH_A, w1));
        assertEquals(1, manager.size());
    }

    @Test
    void removeWatcherOnPathReturnsFalseWhenRepeated() {
        manager.addWatch(PATH_A, w1);

        assertTrue(manager.removeWatcher(PATH_A, w1));

        boolean removedAgain = manager.removeWatcher(PATH_A, w1);

        assertFalse(removedAgain);
        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertEquals(0, manager.size());
    }

    @Test
    void removeWatcherOnPathKeepsOtherWatcherOnSharedPath() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_A, w2);

        boolean removed = manager.removeWatcher(PATH_A, w1);

        assertTrue(removed);

        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertTrue(manager.containsWatcher(PATH_A, w2));

        assertEquals(1, manager.size());
    }

    @Test
    void removeWatcherOnPathKeepsSameWatcherOnOtherPath() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_B, w1);

        boolean removed = manager.removeWatcher(PATH_A, w1);

        assertTrue(removed);

        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertTrue(manager.containsWatcher(PATH_B, w1));

        assertEquals(1, manager.size());
    }

    @Test
    void removeWatcherOnPathAllowsSubsequentRegistration() {
        manager.addWatch(PATH_A, w1);

        assertTrue(manager.removeWatcher(PATH_A, w1));
        assertEquals(0, manager.size());

        assertTrue(manager.addWatch(PATH_A, w1));

        assertTrue(manager.containsWatcher(PATH_A, w1));
        assertEquals(1, manager.size());
    }

    @Test
    void removeWatcherOnPathRejectsNullPath() {
        assertThrows(
                NullPointerException.class,
                () -> manager.removeWatcher(null, w1)
        );

        assertEquals(0, manager.size());
    }

// ============================================================
// removeWatcher(Watcher watcher)
// ============================================================

    @Test
    void removeWatcherByWatcherDoesNothingForUnknownWatcher() {
        manager.addWatch(PATH_A, w1);

        manager.removeWatcher(w2);

        assertTrue(manager.containsWatcher(PATH_A, w1));
        assertEquals(1, manager.size());
    }

    @Test
    void removeWatcherByWatcherDoesNothingOnEmptyManager() {
        manager.removeWatcher(w1);

        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertEquals(0, manager.size());
    }

    @Test
    void removeWatcherByWatcherCanBeCalledRepeatedlyForUnknownWatcher() {
        manager.removeWatcher(w1);
        manager.removeWatcher(w1);

        assertEquals(0, manager.size());

        assertTrue(manager.addWatch(PATH_A, w2));
        assertTrue(manager.containsWatcher(PATH_A, w2));
        assertEquals(1, manager.size());
    }

// ============================================================
// triggerWatch(String path, EventType type, long zxid,
//              List<ACL> acl)
// ============================================================

    @Test
    void triggerWatchReturnsNullForPathWithoutWatchers() {
        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                EMPTY_ACL
        );

        assertNull(result);
        assertEquals(0, manager.size());

        verifyNoInteractions(w1);
    }

    @Test
    void triggerWatchNotifiesAndConsumesSingleRegistration() {
        ArgumentCaptor<WatchedEvent> eventCaptor =
                ArgumentCaptor.forClass(WatchedEvent.class);

        manager.addWatch(PATH_A, w1);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                EMPTY_ACL
        );

        assertNotNull(result);
        assertEquals(1, result.size());

        verify(w1).process(eventCaptor.capture());

        WatchedEvent event = eventCaptor.getValue();

        assertEquals(PATH_A, event.getPath());
        assertEquals(EventType.NodeDataChanged, event.getType());
        assertEquals(KeeperState.SyncConnected, event.getState());
        assertEquals(ZXID, event.getZxid());

        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchNotifiesAllWatchersOnSamePath() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_A, w2);
        manager.addWatch(PATH_A, w3);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL
        );

        assertNotNull(result);
        assertEquals(3, result.size());

        verify(w1, times(1)).process(org.mockito.ArgumentMatchers.any(WatchedEvent.class));
        verify(w2, times(1)).process(org.mockito.ArgumentMatchers.any(WatchedEvent.class));
        verify(w3, times(1)).process(org.mockito.ArgumentMatchers.any(WatchedEvent.class));

        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertFalse(manager.containsWatcher(PATH_A, w2));
        assertFalse(manager.containsWatcher(PATH_A, w3));

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchOnlyConsumesRegistrationsOnTriggeredPath() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_B, w1);
        manager.addWatch(PATH_B, w2);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                EMPTY_ACL
        );

        assertNotNull(result);
        assertEquals(1, result.size());

        verify(w1, times(1)).process(org.mockito.ArgumentMatchers.any(WatchedEvent.class));
        verifyNoInteractions(w2);

        assertFalse(manager.containsWatcher(PATH_A, w1));

        assertTrue(manager.containsWatcher(PATH_B, w1));
        assertTrue(manager.containsWatcher(PATH_B, w2));

        assertEquals(2, manager.size());
    }

    @Test
    void triggerWatchNotifiesSameWatcherOncePerTriggeredPath() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_B, w1);

        WatcherOrBitSet firstResult = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL
        );

        WatcherOrBitSet secondResult = manager.triggerWatch(
                PATH_B,
                EventType.NodeDeleted,
                ZXID + 1,
                EMPTY_ACL
        );

        assertNotNull(firstResult);
        assertNotNull(secondResult);

        assertEquals(1, firstResult.size());
        assertEquals(1, secondResult.size());

        ArgumentCaptor<WatchedEvent> captor =
                ArgumentCaptor.forClass(WatchedEvent.class);

        verify(w1, times(2)).process(captor.capture());

        List<WatchedEvent> events = captor.getAllValues();

        assertEquals(2, events.size());

        assertEquals(PATH_A, events.get(0).getPath());
        assertEquals(EventType.NodeCreated, events.get(0).getType());
        assertEquals(ZXID, events.get(0).getZxid());

        assertEquals(PATH_B, events.get(1).getPath());
        assertEquals(EventType.NodeDeleted, events.get(1).getType());
        assertEquals(ZXID + 1, events.get(1).getZxid());

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchReturnsNullWhenRepeatedWithoutNewRegistration() {
        manager.addWatch(PATH_A, w1);

        WatcherOrBitSet firstResult = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                EMPTY_ACL
        );

        WatcherOrBitSet secondResult = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                EMPTY_ACL
        );

        assertNotNull(firstResult);
        assertEquals(1, firstResult.size());

        assertNull(secondResult);

        verify(w1, times(1)).process(org.mockito.ArgumentMatchers.any(WatchedEvent.class));

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchSupportsDifferentEventTypes() {
        EventType[] eventTypes = {
                EventType.NodeCreated,
                EventType.NodeDeleted,
                EventType.NodeDataChanged,
                EventType.NodeChildrenChanged
        };

        for (EventType type : eventTypes) {
            manager.addWatch(PATH_A, w1);

            WatcherOrBitSet result = manager.triggerWatch(
                    PATH_A,
                    type,
                    ZXID,
                    EMPTY_ACL
            );

            assertNotNull(result);
            assertEquals(1, result.size());

            assertFalse(manager.containsWatcher(PATH_A, w1));
            assertEquals(0, manager.size());
        }

        ArgumentCaptor<WatchedEvent> captor =
                ArgumentCaptor.forClass(WatchedEvent.class);

        verify(w1, times(eventTypes.length)).process(captor.capture());

        List<WatchedEvent> events = captor.getAllValues();

        assertEquals(eventTypes.length, events.size());

        for (int i = 0; i < eventTypes.length; i++) {
            assertEquals(eventTypes[i], events.get(i).getType());
            assertEquals(PATH_A, events.get(i).getPath());
            assertEquals(KeeperState.SyncConnected, events.get(i).getState());
            assertEquals(ZXID, events.get(i).getZxid());
        }
    }

    @Test
    void triggerWatchPreservesBoundaryZxidValues() {
        long[] zxids = {
                0L,
                1L,
                Long.MAX_VALUE
        };

        for (long zxid : zxids) {
            manager.addWatch(PATH_A, w1);

            WatcherOrBitSet result = manager.triggerWatch(
                    PATH_A,
                    EventType.NodeDataChanged,
                    zxid,
                    EMPTY_ACL
            );

            assertNotNull(result);
            assertEquals(1, result.size());
            assertEquals(0, manager.size());
        }

        ArgumentCaptor<WatchedEvent> captor =
                ArgumentCaptor.forClass(WatchedEvent.class);

        verify(w1, times(zxids.length)).process(captor.capture());

        List<WatchedEvent> events = captor.getAllValues();

        assertEquals(zxids.length, events.size());

        for (int i = 0; i < zxids.length; i++) {
            assertEquals(zxids[i], events.get(i).getZxid());
        }
    }

    @Test
    void triggerWatchAcceptsNullAclForOrdinaryWatcher() {
        manager.addWatch(PATH_A, w1);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                null
        );

        assertNotNull(result);
        assertEquals(1, result.size());

        verify(w1, times(1)).process(org.mockito.ArgumentMatchers.any(WatchedEvent.class));

        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchRejectsNullPath() {
        assertThrows(
                NullPointerException.class,
                () -> manager.triggerWatch(
                        null,
                        EventType.NodeDataChanged,
                        ZXID,
                        EMPTY_ACL
                )
        );

        assertEquals(0, manager.size());
    }

// ============================================================
// triggerWatch(String path, EventType type, long zxid,
//              List<ACL> acl, WatcherOrBitSet suppress)
// ============================================================

    @Test
    void triggerWatchWithNullSuppressNotifiesRegisteredWatcher() {
        manager.addWatch(PATH_A, w1);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                EMPTY_ACL,
                null
        );

        assertNotNull(result);
        assertEquals(1, result.size());

        verify(w1, times(1)).process(org.mockito.ArgumentMatchers.any(WatchedEvent.class));

        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressReturnsNullForMissingPath() {
        manager.addWatch(PATH_A, w1);

        WatcherOrBitSet suppress = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL
        );

        assertNotNull(suppress);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_B,
                EventType.NodeDataChanged,
                ZXID,
                EMPTY_ACL,
                suppress
        );

        assertNull(result);
        assertEquals(0, manager.size());

        verifyNoInteractions(w2);
    }

    @Test
    void triggerWatchWithSuppressSkipsPreviouslyTriggeredWatcher() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_B, w1);
        manager.addWatch(PATH_B, w2);

        WatcherOrBitSet suppress = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL
        );

        assertNotNull(suppress);
        assertEquals(1, suppress.size());

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_B,
                EventType.NodeDataChanged,
                ZXID + 1,
                EMPTY_ACL,
                suppress
        );

        assertNotNull(result);
        assertEquals(2, result.size());

        verify(w1, times(1)).process(org.mockito.ArgumentMatchers.any(WatchedEvent.class));
        verify(w2, times(1)).process(org.mockito.ArgumentMatchers.any(WatchedEvent.class));

        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertFalse(manager.containsWatcher(PATH_B, w1));
        assertFalse(manager.containsWatcher(PATH_B, w2));

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressSkipsAllSuppressedWatchers() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_A, w2);

        manager.addWatch(PATH_B, w1);
        manager.addWatch(PATH_B, w2);

        WatcherOrBitSet suppress = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL
        );

        assertNotNull(suppress);
        assertEquals(2, suppress.size());

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_B,
                EventType.NodeDeleted,
                ZXID + 1,
                EMPTY_ACL,
                suppress
        );

        assertNotNull(result);
        assertEquals(2, result.size());

        verify(w1, times(1)).process(org.mockito.ArgumentMatchers.any(WatchedEvent.class));
        verify(w2, times(1)).process(org.mockito.ArgumentMatchers.any(WatchedEvent.class));

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressDoesNotSuppressUnrelatedWatcher() {
        manager.addWatch(PATH_A, w1);

        WatcherOrBitSet suppress = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL
        );

        assertNotNull(suppress);

        manager.addWatch(PATH_B, w2);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_B,
                EventType.NodeDataChanged,
                ZXID + 1,
                EMPTY_ACL,
                suppress
        );

        assertNotNull(result);
        assertEquals(1, result.size());

        verify(w1, times(1)).process(org.mockito.ArgumentMatchers.any(WatchedEvent.class));
        verify(w2, times(1)).process(org.mockito.ArgumentMatchers.any(WatchedEvent.class));

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressReturnsAllRegistrationsIncludingSuppressed() {
        manager.addWatch(PATH_A, w1);

        WatcherOrBitSet suppress = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL
        );

        manager.addWatch(PATH_B, w1);
        manager.addWatch(PATH_B, w2);
        manager.addWatch(PATH_B, w3);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_B,
                EventType.NodeDataChanged,
                ZXID + 1,
                EMPTY_ACL,
                suppress
        );

        assertNotNull(result);
        assertEquals(3, result.size());

        verify(w1, times(1)).process(org.mockito.ArgumentMatchers.any(WatchedEvent.class));
        verify(w2, times(1)).process(org.mockito.ArgumentMatchers.any(WatchedEvent.class));
        verify(w3, times(1)).process(org.mockito.ArgumentMatchers.any(WatchedEvent.class));

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressConsumesSuppressedRegistration() {
        manager.addWatch(PATH_A, w1);

        WatcherOrBitSet suppress = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL
        );

        assertNotNull(suppress);

        manager.addWatch(PATH_B, w1);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_B,
                EventType.NodeDeleted,
                ZXID + 1,
                EMPTY_ACL,
                suppress
        );

        assertNotNull(result);
        assertEquals(1, result.size());

        assertFalse(manager.containsWatcher(PATH_B, w1));
        assertEquals(0, manager.size());

        verify(w1, times(1)).process(org.mockito.ArgumentMatchers.any(WatchedEvent.class));

        WatcherOrBitSet repeatedResult = manager.triggerWatch(
                PATH_B,
                EventType.NodeDeleted,
                ZXID + 2,
                EMPTY_ACL,
                suppress
        );

        assertNull(repeatedResult);

        verify(w1, times(1)).process(org.mockito.ArgumentMatchers.any(WatchedEvent.class));
    }

    @Test
    void triggerWatchWithSuppressPreservesEventInformationForUnsuppressedWatcher() {
        manager.addWatch(PATH_A, w1);

        WatcherOrBitSet suppress = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL
        );

        assertNotNull(suppress);

        manager.addWatch(PATH_B, w1);
        manager.addWatch(PATH_B, w2);

        long eventZxid = ZXID + 10;

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_B,
                EventType.NodeChildrenChanged,
                eventZxid,
                EMPTY_ACL,
                suppress
        );

        assertNotNull(result);
        assertEquals(2, result.size());

        ArgumentCaptor<WatchedEvent> captor =
                ArgumentCaptor.forClass(WatchedEvent.class);

        verify(w2).process(captor.capture());

        WatchedEvent event = captor.getValue();

        assertEquals(PATH_B, event.getPath());
        assertEquals(EventType.NodeChildrenChanged, event.getType());
        assertEquals(KeeperState.SyncConnected, event.getState());
        assertEquals(eventZxid, event.getZxid());

        verify(w1, times(1)).process(org.mockito.ArgumentMatchers.any(WatchedEvent.class));

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressDoesNotAffectOtherPaths() {
        manager.addWatch(PATH_A, w1);

        WatcherOrBitSet suppress = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL
        );

        manager.addWatch(PATH_B, w1);
        manager.addWatch(PATH_B, w2);
        manager.addWatch(PATH_C, w3);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_B,
                EventType.NodeDataChanged,
                ZXID + 1,
                EMPTY_ACL,
                suppress
        );

        assertNotNull(result);
        assertEquals(2, result.size());

        assertFalse(manager.containsWatcher(PATH_B, w1));
        assertFalse(manager.containsWatcher(PATH_B, w2));

        assertTrue(manager.containsWatcher(PATH_C, w3));

        assertEquals(1, manager.size());

        verify(w3, never()).process(org.mockito.ArgumentMatchers.any(WatchedEvent.class));
    }

    @Test
    void triggerWatchWithSuppressRejectsNullPath() {
        assertThrows(
                NullPointerException.class,
                () -> manager.triggerWatch(
                        null,
                        EventType.NodeDataChanged,
                        ZXID,
                        EMPTY_ACL,
                        null
                )
        );

        assertEquals(0, manager.size());
    }

// ============================================================
// State transitions and interactions between operations
// ============================================================

    @Test
    void addRemoveAndTriggerMaintainConsistentState() {
        assertEquals(0, manager.size());

        assertTrue(manager.addWatch(PATH_A, w1));
        assertTrue(manager.addWatch(PATH_A, w2));
        assertTrue(manager.addWatch(PATH_B, w1));

        assertEquals(3, manager.size());

        assertTrue(manager.removeWatcher(PATH_A, w1));

        assertEquals(2, manager.size());

        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertTrue(manager.containsWatcher(PATH_A, w2));
        assertTrue(manager.containsWatcher(PATH_B, w1));

        WatcherOrBitSet firstResult = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                EMPTY_ACL
        );

        assertNotNull(firstResult);
        assertEquals(1, firstResult.size());

        assertEquals(1, manager.size());

        verify(w1, never()).process(org.mockito.ArgumentMatchers.any(WatchedEvent.class));
        verify(w2, times(1)).process(org.mockito.ArgumentMatchers.any(WatchedEvent.class));

        WatcherOrBitSet secondResult = manager.triggerWatch(
                PATH_B,
                EventType.NodeDeleted,
                ZXID + 1,
                EMPTY_ACL
        );

        assertNotNull(secondResult);
        assertEquals(1, secondResult.size());

        verify(w1, times(1)).process(org.mockito.ArgumentMatchers.any(WatchedEvent.class));

        assertEquals(0, manager.size());

        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertFalse(manager.containsWatcher(PATH_A, w2));
        assertFalse(manager.containsWatcher(PATH_B, w1));
    }

    @Test
    void removingAllWatchersFromPathAllowsFreshRegistrationAndTrigger() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_A, w2);

        assertTrue(manager.removeWatcher(PATH_A, w1));
        assertTrue(manager.removeWatcher(PATH_A, w2));

        assertEquals(0, manager.size());

        assertTrue(manager.addWatch(PATH_A, w3));

        assertEquals(1, manager.size());

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL
        );

        assertNotNull(result);
        assertEquals(1, result.size());

        verifyNoInteractions(w1, w2);
        verify(w3, times(1)).process(org.mockito.ArgumentMatchers.any(WatchedEvent.class));

        assertEquals(0, manager.size());
    }

    @Test
    void removedWatcherIsNotNotifiedWhenRemainingWatchersAreTriggered() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_A, w2);

        assertTrue(manager.removeWatcher(PATH_A, w1));

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                EMPTY_ACL
        );

        assertNotNull(result);
        assertEquals(1, result.size());

        verifyNoInteractions(w1);
        verify(w2, times(1)).process(org.mockito.ArgumentMatchers.any(WatchedEvent.class));

        assertEquals(0, manager.size());
    }

    @Test
    void independentPathsCanBeTriggeredInDifferentOrder() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_B, w2);
        manager.addWatch(PATH_C, w3);

        assertEquals(3, manager.size());

        WatcherOrBitSet resultC = manager.triggerWatch(
                PATH_C,
                EventType.NodeDeleted,
                ZXID,
                EMPTY_ACL
        );

        assertNotNull(resultC);
        assertEquals(1, resultC.size());
        assertEquals(2, manager.size());

        assertTrue(manager.containsWatcher(PATH_A, w1));
        assertTrue(manager.containsWatcher(PATH_B, w2));

        WatcherOrBitSet resultA = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID + 1,
                EMPTY_ACL
        );

        assertNotNull(resultA);
        assertEquals(1, resultA.size());
        assertEquals(1, manager.size());

        assertTrue(manager.containsWatcher(PATH_B, w2));

        WatcherOrBitSet resultB = manager.triggerWatch(
                PATH_B,
                EventType.NodeDataChanged,
                ZXID + 2,
                EMPTY_ACL
        );

        assertNotNull(resultB);
        assertEquals(1, resultB.size());

        assertEquals(0, manager.size());

        verify(w1, times(1)).process(org.mockito.ArgumentMatchers.any(WatchedEvent.class));
        verify(w2, times(1)).process(org.mockito.ArgumentMatchers.any(WatchedEvent.class));
        verify(w3, times(1)).process(org.mockito.ArgumentMatchers.any(WatchedEvent.class));
    }

    @Test
    void multipleRegistrationsAndRemovalsPreserveExactWatchCount() {
        assertEquals(0, manager.size());

        assertTrue(manager.addWatch(PATH_A, w1));
        assertEquals(1, manager.size());

        assertTrue(manager.addWatch(PATH_A, w2));
        assertEquals(2, manager.size());

        assertTrue(manager.addWatch(PATH_B, w1));
        assertEquals(3, manager.size());

        assertTrue(manager.addWatch(PATH_B, w3));
        assertEquals(4, manager.size());

        assertFalse(manager.addWatch(PATH_B, w3));
        assertEquals(4, manager.size());

        assertTrue(manager.removeWatcher(PATH_A, w2));
        assertEquals(3, manager.size());

        assertFalse(manager.removeWatcher(PATH_A, w2));
        assertEquals(3, manager.size());

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_B,
                EventType.NodeDataChanged,
                ZXID,
                EMPTY_ACL
        );

        assertNotNull(result);
        assertEquals(2, result.size());

        assertEquals(1, manager.size());

        assertTrue(manager.containsWatcher(PATH_A, w1));

        assertTrue(manager.removeWatcher(PATH_A, w1));
        assertEquals(0, manager.size());
    }


}