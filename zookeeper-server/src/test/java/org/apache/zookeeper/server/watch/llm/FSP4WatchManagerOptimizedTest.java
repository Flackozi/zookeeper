package org.apache.zookeeper.server.watch.llm;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.zookeeper.WatchedEvent;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.Watcher.Event.EventType;
import org.apache.zookeeper.Watcher.Event.KeeperState;
import org.apache.zookeeper.data.ACL;
import org.apache.zookeeper.server.ServerCnxn;
import org.apache.zookeeper.server.ServerWatcher;
import org.apache.zookeeper.server.watch.WatchManagerOptimized;
import org.apache.zookeeper.server.watch.WatcherOrBitSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class FSP4WatchManagerOptimizedTest {

    private static final String PATH_A = "/a";
    private static final String PATH_B = "/b";
    private static final String PATH_C = "/c";
    private static final String ROOT_PATH = "/";
    private static final String NESTED_PATH = "/a/b";

    private static final long ZXID = 1L;

    private WatchManagerOptimized manager;
    private Watcher w1;
    private Watcher w2;
    private Watcher w3;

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

    private List<ACL> emptyAcl() {
        return Collections.emptyList();
    }

    private void assertEvent(
            WatchedEvent event,
            String expectedPath,
            EventType expectedType,
            long expectedZxid) {

        assertNotNull(event);
        assertEquals(expectedPath, event.getPath());
        assertEquals(expectedType, event.getType());
        assertEquals(KeeperState.SyncConnected, event.getState());
        assertEquals(expectedZxid, event.getZxid());
    }

    private void assertSingleEvent(
            Watcher watcher,
            String expectedPath,
            EventType expectedType,
            long expectedZxid) {

        ArgumentCaptor<WatchedEvent> captor =
                ArgumentCaptor.forClass(WatchedEvent.class);

        verify(watcher, times(1)).process(captor.capture());

        assertEvent(
                captor.getValue(),
                expectedPath,
                expectedType,
                expectedZxid);
    }

    private WatcherOrBitSet suppressionOf(Watcher... watchers) {
        Set<Watcher> suppressed = new HashSet<>(Arrays.asList(watchers));
        return new WatcherOrBitSet(suppressed);
    }

    @Test
    void constructorCreatesAnEmptyManager() {
        assertNotNull(manager);
        assertEquals(0, manager.size());

        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertFalse(manager.containsWatcher(PATH_B, w2));

        assertTrue(manager.getWatcher2PathesMap().isEmpty());

        assertNull(manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                emptyAcl()));
    }

    @Test
    void addWatchRegistersFirstWatcherOnNewPath() {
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
    void addWatchCountsRegistrationsAcrossMultiplePaths() {
        assertTrue(manager.addWatch(PATH_A, w1));
        assertTrue(manager.addWatch(PATH_A, w2));
        assertTrue(manager.addWatch(PATH_B, w1));
        assertTrue(manager.addWatch(PATH_C, w3));

        assertEquals(4, manager.size());

        assertTrue(manager.containsWatcher(PATH_A, w1));
        assertTrue(manager.containsWatcher(PATH_A, w2));
        assertTrue(manager.containsWatcher(PATH_B, w1));
        assertTrue(manager.containsWatcher(PATH_C, w3));

        assertFalse(manager.containsWatcher(PATH_B, w2));
        assertFalse(manager.containsWatcher(PATH_C, w1));
    }

    @Test
    void addWatchSupportsRootAndNestedPathsIndependently() {
        assertTrue(manager.addWatch(ROOT_PATH, w1));
        assertTrue(manager.addWatch(PATH_A, w1));
        assertTrue(manager.addWatch(NESTED_PATH, w2));

        assertEquals(3, manager.size());

        assertTrue(manager.containsWatcher(ROOT_PATH, w1));
        assertTrue(manager.containsWatcher(PATH_A, w1));
        assertTrue(manager.containsWatcher(NESTED_PATH, w2));

        assertFalse(manager.containsWatcher(ROOT_PATH, w2));
        assertFalse(manager.containsWatcher(NESTED_PATH, w1));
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
    void addWatchAllowsRegistrationAgainAfterExplicitRemoval() {
        assertTrue(manager.addWatch(PATH_A, w1));
        assertTrue(manager.removeWatcher(PATH_A, w1));

        assertEquals(0, manager.size());

        assertTrue(manager.addWatch(PATH_A, w1));

        assertTrue(manager.containsWatcher(PATH_A, w1));
        assertEquals(1, manager.size());
    }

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
    void containsWatcherReturnsFalseForUnregisteredWatcherOnExistingPath() {
        manager.addWatch(PATH_A, w1);

        assertFalse(manager.containsWatcher(PATH_A, w2));
        assertEquals(1, manager.size());
    }

    @Test
    void containsWatcherReturnsFalseForRegisteredWatcherOnDifferentPath() {
        manager.addWatch(PATH_A, w1);

        assertFalse(manager.containsWatcher(PATH_B, w1));
        assertTrue(manager.containsWatcher(PATH_A, w1));
        assertEquals(1, manager.size());
    }

    @Test
    void containsWatcherDoesNotModifyRegistrations() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_A, w2);
        manager.addWatch(PATH_B, w1);

        assertTrue(manager.containsWatcher(PATH_A, w1));
        assertTrue(manager.containsWatcher(PATH_A, w1));
        assertFalse(manager.containsWatcher(PATH_B, w2));

        assertEquals(3, manager.size());

        assertTrue(manager.containsWatcher(PATH_A, w2));
        assertTrue(manager.containsWatcher(PATH_B, w1));
    }

    @Test
    void containsWatcherReturnsFalseAfterExplicitRemoval() {
        manager.addWatch(PATH_A, w1);

        assertTrue(manager.containsWatcher(PATH_A, w1));
        assertTrue(manager.removeWatcher(PATH_A, w1));

        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertEquals(0, manager.size());
    }

    @Test
    void containsWatcherReturnsFalseAfterTriggerConsumesRegistration() {
        manager.addWatch(PATH_A, w1);

        manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                emptyAcl());

        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertEquals(0, manager.size());
    }

    @Test
    void removeWatcherByPathReturnsFalseWhenPathDoesNotExist() {
        boolean removed = manager.removeWatcher(PATH_A, w1);

        assertFalse(removed);
        assertEquals(0, manager.size());
    }

    @Test
    void removeWatcherByPathReturnsFalseForUnregisteredWatcher() {
        manager.addWatch(PATH_A, w1);

        boolean removed = manager.removeWatcher(PATH_A, w2);

        assertFalse(removed);
        assertTrue(manager.containsWatcher(PATH_A, w1));
        assertEquals(1, manager.size());
    }

    @Test
    void removeWatcherByPathRemovesOnlyRegistration() {
        manager.addWatch(PATH_A, w1);

        boolean removed = manager.removeWatcher(PATH_A, w1);

        assertTrue(removed);
        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertEquals(0, manager.size());

        assertTrue(manager.getWatcher2PathesMap().isEmpty());
    }

    @Test
    void removeWatcherByPathKeepsOtherWatcherOnSharedPath() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_A, w2);

        boolean removed = manager.removeWatcher(PATH_A, w1);

        assertTrue(removed);
        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertTrue(manager.containsWatcher(PATH_A, w2));
        assertEquals(1, manager.size());
    }

    @Test
    void removeWatcherByPathKeepsSameWatcherOnOtherPaths() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_B, w1);

        boolean removed = manager.removeWatcher(PATH_A, w1);

        assertTrue(removed);
        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertTrue(manager.containsWatcher(PATH_B, w1));
        assertEquals(1, manager.size());
    }

    @Test
    void removeWatcherByPathReturnsFalseWhenRepeated() {
        manager.addWatch(PATH_A, w1);

        assertTrue(manager.removeWatcher(PATH_A, w1));
        assertFalse(manager.removeWatcher(PATH_A, w1));

        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertEquals(0, manager.size());
    }

    @Test
    void removeWatcherByPathRemovesLastWatcherWithoutAffectingOtherPaths() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_B, w2);

        assertTrue(manager.removeWatcher(PATH_A, w1));

        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertTrue(manager.containsWatcher(PATH_B, w2));
        assertEquals(1, manager.size());

        assertNull(manager.triggerWatch(
                PATH_A,
                EventType.NodeDeleted,
                ZXID,
                emptyAcl()));

        verifyNoInteractions(w1);
    }

    @Test
    void removeWatcherByPathDoesNotNotifyRemovedWatcher() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_A, w2);

        assertTrue(manager.removeWatcher(PATH_A, w1));

        manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                emptyAcl());

        verifyNoInteractions(w1);

        assertSingleEvent(
                w2,
                PATH_A,
                EventType.NodeDataChanged,
                ZXID);

        assertEquals(0, manager.size());
    }

    @Test
    void removeWatcherWithoutPathDoesNothingForUnknownWatcher() {
        manager.addWatch(PATH_A, w1);

        manager.removeWatcher(w2);

        assertTrue(manager.containsWatcher(PATH_A, w1));
        assertEquals(1, manager.size());
    }

    @Test
    void removeWatcherWithoutPathDoesNothingOnEmptyManager() {
        manager.removeWatcher(w1);

        assertEquals(0, manager.size());
        assertFalse(manager.containsWatcher(PATH_A, w1));
    }

    @Test
    void removeWatcherWithoutPathSchedulesRegisteredWatcherForCleanup() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_B, w1);

        manager.removeWatcher(w1);

        // Cleanup is asynchronous. No immediate removal is assumed.
        // The public trigger API must remain usable after scheduling.
        manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                emptyAcl());

        manager.triggerWatch(
                PATH_B,
                EventType.NodeDeleted,
                ZXID,
                emptyAcl());

        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertFalse(manager.containsWatcher(PATH_B, w1));
        assertEquals(0, manager.size());
    }

    @Test
    void removeWatcherWithoutPathCanBeCalledRepeatedly() {
        manager.addWatch(PATH_A, w1);

        manager.removeWatcher(w1);
        manager.removeWatcher(w1);

        manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                emptyAcl());

        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertEquals(0, manager.size());
    }

    @Test
    void removeWatcherWithoutPathDoesNotRemoveOtherWatcherRegistrations() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_A, w2);
        manager.addWatch(PATH_B, w2);

        manager.removeWatcher(w1);

        assertTrue(manager.containsWatcher(PATH_A, w2));
        assertTrue(manager.containsWatcher(PATH_B, w2));

        manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                emptyAcl());

        assertSingleEvent(
                w2,
                PATH_A,
                EventType.NodeDataChanged,
                ZXID);

        assertTrue(manager.containsWatcher(PATH_B, w2));
    }

    @Test
    void triggerWatchWithoutSuppressionReturnsNullForUnknownPath() {
        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                emptyAcl());

        assertNull(result);
        assertEquals(0, manager.size());

        verifyNoInteractions(w1, w2, w3);
    }

    @Test
    void triggerWatchWithoutSuppressionNotifiesSingleWatcher() {
        manager.addWatch(PATH_A, w1);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                emptyAcl());

        assertNotNull(result);
        assertEquals(1, result.size());

        assertSingleEvent(
                w1,
                PATH_A,
                EventType.NodeDataChanged,
                ZXID);

        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithoutSuppressionNotifiesAllWatchersOnPath() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_A, w2);
        manager.addWatch(PATH_A, w3);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                emptyAcl());

        assertNotNull(result);
        assertEquals(3, result.size());

        assertSingleEvent(w1, PATH_A, EventType.NodeCreated, ZXID);
        assertSingleEvent(w2, PATH_A, EventType.NodeCreated, ZXID);
        assertSingleEvent(w3, PATH_A, EventType.NodeCreated, ZXID);

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithoutSuppressionConsumesOnlyTargetPath() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_A, w2);
        manager.addWatch(PATH_B, w1);
        manager.addWatch(PATH_B, w3);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                emptyAcl());

        assertNotNull(result);
        assertEquals(2, result.size());

        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertFalse(manager.containsWatcher(PATH_A, w2));

        assertTrue(manager.containsWatcher(PATH_B, w1));
        assertTrue(manager.containsWatcher(PATH_B, w3));

        assertEquals(2, manager.size());

        assertSingleEvent(
                w1,
                PATH_A,
                EventType.NodeDataChanged,
                ZXID);

        assertSingleEvent(
                w2,
                PATH_A,
                EventType.NodeDataChanged,
                ZXID);

        verifyNoInteractions(w3);
    }

    @Test
    void triggerWatchWithoutSuppressionConsumesRegistrationOnlyOnce() {
        manager.addWatch(PATH_A, w1);

        WatcherOrBitSet first = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                emptyAcl());

        WatcherOrBitSet second = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                emptyAcl());

        assertNotNull(first);
        assertEquals(1, first.size());
        assertNull(second);

        verify(w1, times(1)).process(any(WatchedEvent.class));

        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithoutSuppressionSupportsReregistrationAfterTrigger() {
        manager.addWatch(PATH_A, w1);

        manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                emptyAcl());

        assertFalse(manager.containsWatcher(PATH_A, w1));

        assertTrue(manager.addWatch(PATH_A, w1));

        manager.triggerWatch(
                PATH_A,
                EventType.NodeDeleted,
                ZXID + 1,
                emptyAcl());

        ArgumentCaptor<WatchedEvent> captor =
                ArgumentCaptor.forClass(WatchedEvent.class);

        verify(w1, times(2)).process(captor.capture());

        List<WatchedEvent> events = captor.getAllValues();

        assertEvent(events.get(0), PATH_A, EventType.NodeCreated, ZXID);
        assertEvent(events.get(1), PATH_A, EventType.NodeDeleted, ZXID + 1);

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithoutSuppressionSupportsNodeCreated() {
        manager.addWatch(PATH_A, w1);

        manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                emptyAcl());

        assertSingleEvent(w1, PATH_A, EventType.NodeCreated, ZXID);
        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithoutSuppressionSupportsNodeDeleted() {
        manager.addWatch(PATH_A, w1);

        manager.triggerWatch(
                PATH_A,
                EventType.NodeDeleted,
                ZXID,
                emptyAcl());

        assertSingleEvent(w1, PATH_A, EventType.NodeDeleted, ZXID);
        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithoutSuppressionSupportsNodeDataChanged() {
        manager.addWatch(PATH_A, w1);

        manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                emptyAcl());

        assertSingleEvent(
                w1,
                PATH_A,
                EventType.NodeDataChanged,
                ZXID);

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithoutSuppressionSupportsNodeChildrenChanged() {
        manager.addWatch(PATH_A, w1);

        manager.triggerWatch(
                PATH_A,
                EventType.NodeChildrenChanged,
                ZXID,
                emptyAcl());

        assertSingleEvent(
                w1,
                PATH_A,
                EventType.NodeChildrenChanged,
                ZXID);

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithoutSuppressionPreservesZeroZxid() {
        manager.addWatch(PATH_A, w1);

        manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                0L,
                emptyAcl());

        assertSingleEvent(
                w1,
                PATH_A,
                EventType.NodeDataChanged,
                0L);
    }

    @Test
    void triggerWatchWithoutSuppressionPreservesNegativeZxid() {
        manager.addWatch(PATH_A, w1);

        manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                -1L,
                emptyAcl());

        assertSingleEvent(
                w1,
                PATH_A,
                EventType.NodeDataChanged,
                -1L);
    }

    @Test
    void triggerWatchWithoutSuppressionPreservesMaximumZxid() {
        manager.addWatch(PATH_A, w1);

        manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                Long.MAX_VALUE,
                emptyAcl());

        assertSingleEvent(
                w1,
                PATH_A,
                EventType.NodeDataChanged,
                Long.MAX_VALUE);
    }

    @Test
    void triggerWatchWithoutSuppressionPreservesMinimumZxid() {
        manager.addWatch(PATH_A, w1);

        manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                Long.MIN_VALUE,
                emptyAcl());

        assertSingleEvent(
                w1,
                PATH_A,
                EventType.NodeDataChanged,
                Long.MIN_VALUE);
    }

    @Test
    void triggerWatchWithoutSuppressionAcceptsNullAclForRegularWatcher() {
        manager.addWatch(PATH_A, w1);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                null);

        assertNotNull(result);
        assertEquals(1, result.size());

        assertSingleEvent(
                w1,
                PATH_A,
                EventType.NodeDataChanged,
                ZXID);

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithoutSuppressionPassesAclToServerWatcher() {
        ServerWatcher serverWatcher = mock(ServerWatcher.class);
        List<ACL> acl = Collections.singletonList(mock(ACL.class));

        manager.addWatch(PATH_A, serverWatcher);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                acl);

        assertNotNull(result);
        assertEquals(1, result.size());

        ArgumentCaptor<WatchedEvent> captor =
                ArgumentCaptor.forClass(WatchedEvent.class);

        verify(serverWatcher, times(1)).process(captor.capture(), same(acl));

        assertEvent(
                captor.getValue(),
                PATH_A,
                EventType.NodeCreated,
                ZXID);

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithoutSuppressionSkipsStaleServerConnection() {
        ServerCnxn connection = mock(ServerCnxn.class);

        when(connection.isStale()).thenReturn(false, true);

        assertTrue(manager.addWatch(PATH_A, connection));

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDeleted,
                ZXID,
                emptyAcl());

        assertNotNull(result);
        assertEquals(1, result.size());

        verify(connection, never()).process(any(WatchedEvent.class));

        assertFalse(manager.containsWatcher(PATH_A, connection));
        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithoutSuppressionSkipsStaleConnectionButNotifiesActiveWatcher() {
        ServerCnxn connection = mock(ServerCnxn.class);

        when(connection.isStale()).thenReturn(false, true);

        manager.addWatch(PATH_A, connection);
        manager.addWatch(PATH_A, w1);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                emptyAcl());

        assertNotNull(result);
        assertEquals(2, result.size());

        verify(connection, never()).process(any(WatchedEvent.class));

        assertSingleEvent(
                w1,
                PATH_A,
                EventType.NodeDataChanged,
                ZXID);

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithNullSuppressionNotifiesAllWatchers() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_A, w2);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                emptyAcl(),
                null);

        assertNotNull(result);
        assertEquals(2, result.size());

        assertSingleEvent(
                w1,
                PATH_A,
                EventType.NodeDataChanged,
                ZXID);

        assertSingleEvent(
                w2,
                PATH_A,
                EventType.NodeDataChanged,
                ZXID);

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithEmptySuppressionNotifiesAllWatchers() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_A, w2);

        WatcherOrBitSet suppress = suppressionOf();

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                emptyAcl(),
                suppress);

        assertNotNull(result);
        assertEquals(2, result.size());

        assertSingleEvent(w1, PATH_A, EventType.NodeCreated, ZXID);
        assertSingleEvent(w2, PATH_A, EventType.NodeCreated, ZXID);

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressionSkipsSelectedWatcher() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_A, w2);
        manager.addWatch(PATH_A, w3);

        WatcherOrBitSet suppress = suppressionOf(w2);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                emptyAcl(),
                suppress);

        assertNotNull(result);
        assertEquals(3, result.size());

        assertSingleEvent(
                w1,
                PATH_A,
                EventType.NodeDataChanged,
                ZXID);

        assertSingleEvent(
                w3,
                PATH_A,
                EventType.NodeDataChanged,
                ZXID);

        verifyNoInteractions(w2);

        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertFalse(manager.containsWatcher(PATH_A, w2));
        assertFalse(manager.containsWatcher(PATH_A, w3));

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressionSkipsAllSelectedWatchers() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_A, w2);

        WatcherOrBitSet suppress = suppressionOf(w1, w2);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDeleted,
                ZXID,
                emptyAcl(),
                suppress);

        assertNotNull(result);
        assertEquals(2, result.size());

        verifyNoInteractions(w1, w2);

        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertFalse(manager.containsWatcher(PATH_A, w2));

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressionIgnoresUnregisteredSuppressedWatcher() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_A, w2);

        WatcherOrBitSet suppress = suppressionOf(w3);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeChildrenChanged,
                ZXID,
                emptyAcl(),
                suppress);

        assertNotNull(result);
        assertEquals(2, result.size());

        assertSingleEvent(
                w1,
                PATH_A,
                EventType.NodeChildrenChanged,
                ZXID);

        assertSingleEvent(
                w2,
                PATH_A,
                EventType.NodeChildrenChanged,
                ZXID);

        verifyNoInteractions(w3);

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressionReturnsNullForUnknownPath() {
        WatcherOrBitSet suppress = suppressionOf(w1);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                emptyAcl(),
                suppress);

        assertNull(result);
        assertEquals(0, manager.size());

        verifyNoInteractions(w1);
    }

    @Test
    void triggerWatchWithSuppressionConsumesSuppressedRegistrations() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_A, w2);

        WatcherOrBitSet suppress = suppressionOf(w1);

        WatcherOrBitSet first = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                emptyAcl(),
                suppress);

        WatcherOrBitSet second = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                emptyAcl(),
                null);

        assertNotNull(first);
        assertEquals(2, first.size());

        assertNull(second);

        verifyNoInteractions(w1);

        assertSingleEvent(
                w2,
                PATH_A,
                EventType.NodeDataChanged,
                ZXID);

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressionDoesNotAffectOtherPaths() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_A, w2);
        manager.addWatch(PATH_B, w1);
        manager.addWatch(PATH_B, w3);

        WatcherOrBitSet suppress = suppressionOf(w1);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                emptyAcl(),
                suppress);

        assertNotNull(result);
        assertEquals(2, result.size());

        verifyNoInteractions(w1, w3);

        assertSingleEvent(
                w2,
                PATH_A,
                EventType.NodeDataChanged,
                ZXID);

        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertFalse(manager.containsWatcher(PATH_A, w2));

        assertTrue(manager.containsWatcher(PATH_B, w1));
        assertTrue(manager.containsWatcher(PATH_B, w3));

        assertEquals(2, manager.size());
    }

    @Test
    void triggerWatchWithSuppressionAllowsSuppressedWatcherToFireOnAnotherPath() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_B, w1);

        WatcherOrBitSet suppress = suppressionOf(w1);

        manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                emptyAcl(),
                suppress);

        verifyNoInteractions(w1);

        assertTrue(manager.containsWatcher(PATH_B, w1));

        manager.triggerWatch(
                PATH_B,
                EventType.NodeDeleted,
                ZXID + 1,
                emptyAcl(),
                null);

        assertSingleEvent(
                w1,
                PATH_B,
                EventType.NodeDeleted,
                ZXID + 1);

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressionAllowsReregistrationOfSuppressedWatcher() {
        manager.addWatch(PATH_A, w1);

        WatcherOrBitSet suppress = suppressionOf(w1);

        manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                emptyAcl(),
                suppress);

        verifyNoInteractions(w1);

        assertFalse(manager.containsWatcher(PATH_A, w1));

        assertTrue(manager.addWatch(PATH_A, w1));

        manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID + 1,
                emptyAcl(),
                null);

        assertSingleEvent(
                w1,
                PATH_A,
                EventType.NodeCreated,
                ZXID + 1);

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressionPassesAclOnlyToNonSuppressedServerWatcher() {
        ServerWatcher serverWatcher1 = mock(ServerWatcher.class);
        ServerWatcher serverWatcher2 = mock(ServerWatcher.class);

        List<ACL> acl = Collections.singletonList(mock(ACL.class));

        manager.addWatch(PATH_A, serverWatcher1);
        manager.addWatch(PATH_A, serverWatcher2);

        WatcherOrBitSet suppress = suppressionOf(serverWatcher1);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                acl,
                suppress);

        assertNotNull(result);
        assertEquals(2, result.size());

        verifyNoInteractions(serverWatcher1);

        ArgumentCaptor<WatchedEvent> captor =
                ArgumentCaptor.forClass(WatchedEvent.class);

        verify(serverWatcher2, times(1))
                .process(captor.capture(), same(acl));

        assertEvent(
                captor.getValue(),
                PATH_A,
                EventType.NodeCreated,
                ZXID);

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressionSkipsStaleServerConnection() {
        ServerCnxn staleConnection = mock(ServerCnxn.class);

        when(staleConnection.isStale()).thenReturn(false, true);

        manager.addWatch(PATH_A, staleConnection);
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_A, w2);

        WatcherOrBitSet suppress = suppressionOf(w2);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDeleted,
                ZXID,
                emptyAcl(),
                suppress);

        assertNotNull(result);
        assertEquals(3, result.size());

        verify(staleConnection, never())
                .process(any(WatchedEvent.class));

        verifyNoInteractions(w2);

        assertSingleEvent(
                w1,
                PATH_A,
                EventType.NodeDeleted,
                ZXID);

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressionSupportsZeroZxid() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_A, w2);

        WatcherOrBitSet suppress = suppressionOf(w2);

        manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                0L,
                emptyAcl(),
                suppress);

        assertSingleEvent(
                w1,
                PATH_A,
                EventType.NodeDataChanged,
                0L);

        verifyNoInteractions(w2);
        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressionSupportsMaximumZxid() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_A, w2);

        WatcherOrBitSet suppress = suppressionOf(w2);

        manager.triggerWatch(
                PATH_A,
                EventType.NodeDeleted,
                Long.MAX_VALUE,
                emptyAcl(),
                suppress);

        assertSingleEvent(
                w1,
                PATH_A,
                EventType.NodeDeleted,
                Long.MAX_VALUE);

        verifyNoInteractions(w2);
        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressionAcceptsNullAclForRegularWatcher() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_A, w2);

        WatcherOrBitSet suppress = suppressionOf(w2);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                null,
                suppress);

        assertNotNull(result);
        assertEquals(2, result.size());

        assertSingleEvent(
                w1,
                PATH_A,
                EventType.NodeDataChanged,
                ZXID);

        verifyNoInteractions(w2);

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressionSupportsDifferentEventTypesAcrossPaths() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_A, w2);
        manager.addWatch(PATH_B, w1);
        manager.addWatch(PATH_B, w3);

        WatcherOrBitSet suppress = suppressionOf(w2);

        WatcherOrBitSet first = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                emptyAcl(),
                suppress);

        WatcherOrBitSet second = manager.triggerWatch(
                PATH_B,
                EventType.NodeChildrenChanged,
                ZXID + 1,
                emptyAcl(),
                null);

        assertNotNull(first);
        assertEquals(2, first.size());

        assertNotNull(second);
        assertEquals(2, second.size());

        ArgumentCaptor<WatchedEvent> captor =
                ArgumentCaptor.forClass(WatchedEvent.class);

        verify(w1, times(2)).process(captor.capture());

        List<WatchedEvent> events = captor.getAllValues();

        assertEvent(
                events.get(0),
                PATH_A,
                EventType.NodeCreated,
                ZXID);

        assertEvent(
                events.get(1),
                PATH_B,
                EventType.NodeChildrenChanged,
                ZXID + 1);

        verifyNoInteractions(w2);

        assertSingleEvent(
                w3,
                PATH_B,
                EventType.NodeChildrenChanged,
                ZXID + 1);

        assertEquals(0, manager.size());
    }

    @Test
    void registrationRemovalAndTriggerFollowExpectedStateTransitions() {
        assertEquals(0, manager.size());

        assertTrue(manager.addWatch(PATH_A, w1));
        assertEquals(1, manager.size());

        assertFalse(manager.addWatch(PATH_A, w1));
        assertEquals(1, manager.size());

        assertTrue(manager.addWatch(PATH_A, w2));
        assertEquals(2, manager.size());

        assertTrue(manager.addWatch(PATH_B, w1));
        assertEquals(3, manager.size());

        assertTrue(manager.removeWatcher(PATH_A, w2));
        assertEquals(2, manager.size());

        assertFalse(manager.containsWatcher(PATH_A, w2));
        assertTrue(manager.containsWatcher(PATH_A, w1));
        assertTrue(manager.containsWatcher(PATH_B, w1));

        WatcherOrBitSet first = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                emptyAcl());

        assertNotNull(first);
        assertEquals(1, first.size());

        assertEquals(1, manager.size());

        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertTrue(manager.containsWatcher(PATH_B, w1));

        WatcherOrBitSet second = manager.triggerWatch(
                PATH_B,
                EventType.NodeDeleted,
                ZXID + 1,
                emptyAcl());

        assertNotNull(second);
        assertEquals(1, second.size());

        assertEquals(0, manager.size());

        ArgumentCaptor<WatchedEvent> captor =
                ArgumentCaptor.forClass(WatchedEvent.class);

        verify(w1, times(2)).process(captor.capture());

        List<WatchedEvent> events = captor.getAllValues();

        assertEvent(
                events.get(0),
                PATH_A,
                EventType.NodeDataChanged,
                ZXID);

        assertEvent(
                events.get(1),
                PATH_B,
                EventType.NodeDeleted,
                ZXID + 1);

        verifyNoInteractions(w2);
    }

    @Test
    void removedWatcherDoesNotReceiveEventsAfterReregistrationOfAnotherWatcher() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(PATH_A, w2);

        assertTrue(manager.removeWatcher(PATH_A, w1));
        assertTrue(manager.removeWatcher(PATH_A, w2));

        assertEquals(0, manager.size());

        assertTrue(manager.addWatch(PATH_A, w3));

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                emptyAcl());

        assertNotNull(result);
        assertEquals(1, result.size());

        verifyNoInteractions(w1, w2);

        assertSingleEvent(
                w3,
                PATH_A,
                EventType.NodeCreated,
                ZXID);

        assertEquals(0, manager.size());
    }

    @Test
    void triggeringParentPathDoesNotConsumeNestedPath() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(NESTED_PATH, w2);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeChildrenChanged,
                ZXID,
                emptyAcl());

        assertNotNull(result);
        assertEquals(1, result.size());

        assertSingleEvent(
                w1,
                PATH_A,
                EventType.NodeChildrenChanged,
                ZXID);

        verifyNoInteractions(w2);

        assertFalse(manager.containsWatcher(PATH_A, w1));
        assertTrue(manager.containsWatcher(NESTED_PATH, w2));

        assertEquals(1, manager.size());
    }

    @Test
    void triggeringNestedPathDoesNotConsumeParentPath() {
        manager.addWatch(PATH_A, w1);
        manager.addWatch(NESTED_PATH, w2);

        WatcherOrBitSet result = manager.triggerWatch(
                NESTED_PATH,
                EventType.NodeDeleted,
                ZXID,
                emptyAcl());

        assertNotNull(result);
        assertEquals(1, result.size());

        assertSingleEvent(
                w2,
                NESTED_PATH,
                EventType.NodeDeleted,
                ZXID);

        verifyNoInteractions(w1);

        assertTrue(manager.containsWatcher(PATH_A, w1));
        assertFalse(manager.containsWatcher(NESTED_PATH, w2));

        assertEquals(1, manager.size());
    }

    @Test
    void shutdownCanBeCalledMoreThanOnce() {
        manager.shutdown();
        manager.shutdown();

        assertEquals(0, manager.size());
    }


}