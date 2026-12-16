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
import org.apache.zookeeper.server.watch.WatchManagerOptimized;
import org.apache.zookeeper.server.watch.WatcherOrBitSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class ZSP1WatchManagerOptimizedTest {

    private WatchManagerOptimized manager;

    private static final String PATH_A = "/test/a";
    private static final String PATH_B = "/test/b";
    private static final String PATH_C = "/test/c";

    private static final long ZXID = 12345L;

    private static final List<ACL> EMPTY_ACL = Collections.emptyList();

    @BeforeEach
    void setUp() {
        manager = new WatchManagerOptimized();
    }

    @AfterEach
    void tearDown() {
        if (manager != null) {
            manager.shutdown();
        }
    }

    private Watcher newWatcher() {
        return mock(Watcher.class);
    }

    private void assertEvent(
            Watcher watcher,
            EventType expectedType,
            String expectedPath,
            long expectedZxid) {

        verify(watcher, times(1)).process(argThat(event ->
                event != null
                        && event.getType() == expectedType
                        && event.getState() == KeeperState.SyncConnected
                        && expectedPath.equals(event.getPath())
                        && event.getZxid() == expectedZxid
        ));
    }

    private WatcherOrBitSet suppressionOf(Watcher... watchers) {
        Set<Watcher> suppressed = new HashSet<>(Arrays.asList(watchers));
        return new WatcherOrBitSet(suppressed);
    }

// ============================================================
// Constructor
// ============================================================

    @Test
    void constructorCreatesEmptyManager() {
        assertNotNull(manager);
        assertEquals(0, manager.size());
        assertTrue(manager.getWatcher2PathesMap().isEmpty());
    }

    @Test
    void constructorCreatesIndependentInstances() {
        WatchManagerOptimized anotherManager = new WatchManagerOptimized();

        try {
            Watcher watcher = newWatcher();

            assertTrue(manager.addWatch(PATH_A, watcher));

            assertEquals(1, manager.size());
            assertEquals(0, anotherManager.size());

            assertTrue(manager.containsWatcher(PATH_A, watcher));
            assertFalse(anotherManager.containsWatcher(PATH_A, watcher));
        } finally {
            anotherManager.shutdown();
        }
    }

// ============================================================
// addWatch(String, Watcher)
// ============================================================

    @Test
    void addWatchReturnsTrueForNewRegistration() {
        Watcher watcher = newWatcher();

        assertTrue(manager.addWatch(PATH_A, watcher));

        assertTrue(manager.containsWatcher(PATH_A, watcher));
        assertEquals(1, manager.size());
    }

    @Test
    void addWatchReturnsFalseForDuplicateRegistration() {
        Watcher watcher = newWatcher();

        assertTrue(manager.addWatch(PATH_A, watcher));
        assertFalse(manager.addWatch(PATH_A, watcher));

        assertEquals(1, manager.size());
        assertTrue(manager.containsWatcher(PATH_A, watcher));
    }

    @Test
    void addWatchAllowsSameWatcherOnDifferentPaths() {
        Watcher watcher = newWatcher();

        assertTrue(manager.addWatch(PATH_A, watcher));
        assertTrue(manager.addWatch(PATH_B, watcher));

        assertEquals(2, manager.size());
        assertTrue(manager.containsWatcher(PATH_A, watcher));
        assertTrue(manager.containsWatcher(PATH_B, watcher));
    }

    @Test
    void addWatchAllowsDifferentWatchersOnSamePath() {
        Watcher first = newWatcher();
        Watcher second = newWatcher();

        assertTrue(manager.addWatch(PATH_A, first));
        assertTrue(manager.addWatch(PATH_A, second));

        assertEquals(2, manager.size());
        assertTrue(manager.containsWatcher(PATH_A, first));
        assertTrue(manager.containsWatcher(PATH_A, second));
    }

    @Test
    void addWatchSupportsMultipleWatchersAndPaths() {
        Watcher first = newWatcher();
        Watcher second = newWatcher();
        Watcher third = newWatcher();

        assertTrue(manager.addWatch(PATH_A, first));
        assertTrue(manager.addWatch(PATH_A, second));
        assertTrue(manager.addWatch(PATH_B, first));
        assertTrue(manager.addWatch(PATH_C, third));

        assertEquals(4, manager.size());

        assertTrue(manager.containsWatcher(PATH_A, first));
        assertTrue(manager.containsWatcher(PATH_A, second));
        assertTrue(manager.containsWatcher(PATH_B, first));
        assertTrue(manager.containsWatcher(PATH_C, third));
    }

    @Test
    void addWatchAllowsRegistrationAfterPreviousTrigger() {
        Watcher watcher = newWatcher();

        assertTrue(manager.addWatch(PATH_A, watcher));

        manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL
        );

        assertFalse(manager.containsWatcher(PATH_A, watcher));

        assertTrue(manager.addWatch(PATH_A, watcher));
        assertTrue(manager.containsWatcher(PATH_A, watcher));
        assertEquals(1, manager.size());
    }

// ============================================================
// containsWatcher(String, Watcher)
// ============================================================

    @Test
    void containsWatcherReturnsFalseForUnknownPath() {
        Watcher watcher = newWatcher();

        assertFalse(manager.containsWatcher(PATH_A, watcher));
    }

    @Test
    void containsWatcherReturnsTrueForRegisteredWatcher() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);

        assertTrue(manager.containsWatcher(PATH_A, watcher));
    }

    @Test
    void containsWatcherReturnsFalseForUnregisteredWatcher() {
        Watcher registered = newWatcher();
        Watcher unregistered = newWatcher();

        manager.addWatch(PATH_A, registered);

        assertFalse(manager.containsWatcher(PATH_A, unregistered));
        assertTrue(manager.containsWatcher(PATH_A, registered));
    }

    @Test
    void containsWatcherDistinguishesPaths() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);

        assertTrue(manager.containsWatcher(PATH_A, watcher));
        assertFalse(manager.containsWatcher(PATH_B, watcher));
    }

    @Test
    void containsWatcherDoesNotModifyRegistrations() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);

        assertTrue(manager.containsWatcher(PATH_A, watcher));
        assertTrue(manager.containsWatcher(PATH_A, watcher));
        assertTrue(manager.containsWatcher(PATH_A, watcher));

        assertEquals(1, manager.size());
    }

    @Test
    void containsWatcherReturnsFalseAfterExplicitRemoval() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);

        assertTrue(manager.removeWatcher(PATH_A, watcher));

        assertFalse(manager.containsWatcher(PATH_A, watcher));
    }

    @Test
    void containsWatcherReturnsFalseAfterTrigger() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);

        manager.triggerWatch(
                PATH_A,
                EventType.NodeDeleted,
                ZXID,
                EMPTY_ACL
        );

        assertFalse(manager.containsWatcher(PATH_A, watcher));
    }

// ============================================================
// removeWatcher(String, Watcher)
// ============================================================

    @Test
    void removeWatcherByPathReturnsTrueForExistingRegistration() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);

        assertTrue(manager.removeWatcher(PATH_A, watcher));

        assertFalse(manager.containsWatcher(PATH_A, watcher));
        assertEquals(0, manager.size());
    }

    @Test
    void removeWatcherByPathReturnsFalseForUnknownPath() {
        Watcher watcher = newWatcher();

        assertFalse(manager.removeWatcher(PATH_A, watcher));
        assertEquals(0, manager.size());
    }

    @Test
    void removeWatcherByPathReturnsFalseForUnknownWatcher() {
        Watcher registered = newWatcher();
        Watcher unknown = newWatcher();

        manager.addWatch(PATH_A, registered);

        assertFalse(manager.removeWatcher(PATH_A, unknown));

        assertTrue(manager.containsWatcher(PATH_A, registered));
        assertEquals(1, manager.size());
    }

    @Test
    void removeWatcherByPathReturnsFalseWhenAlreadyRemoved() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);

        assertTrue(manager.removeWatcher(PATH_A, watcher));
        assertFalse(manager.removeWatcher(PATH_A, watcher));

        assertEquals(0, manager.size());
    }

    @Test
    void removeWatcherByPathPreservesOtherWatchersOnSamePath() {
        Watcher first = newWatcher();
        Watcher second = newWatcher();

        manager.addWatch(PATH_A, first);
        manager.addWatch(PATH_A, second);

        assertTrue(manager.removeWatcher(PATH_A, first));

        assertFalse(manager.containsWatcher(PATH_A, first));
        assertTrue(manager.containsWatcher(PATH_A, second));
        assertEquals(1, manager.size());
    }

    @Test
    void removeWatcherByPathPreservesSameWatcherOnOtherPaths() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);
        manager.addWatch(PATH_B, watcher);

        assertTrue(manager.removeWatcher(PATH_A, watcher));

        assertFalse(manager.containsWatcher(PATH_A, watcher));
        assertTrue(manager.containsWatcher(PATH_B, watcher));
        assertEquals(1, manager.size());
    }

    @Test
    void removeWatcherByPathAllowsReregistration() {
        Watcher watcher = newWatcher();

        assertTrue(manager.addWatch(PATH_A, watcher));
        assertTrue(manager.removeWatcher(PATH_A, watcher));

        assertTrue(manager.addWatch(PATH_A, watcher));

        assertTrue(manager.containsWatcher(PATH_A, watcher));
        assertEquals(1, manager.size());
    }

    @Test
    void removeWatcherByPathPreventsSubsequentNotification() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);
        manager.removeWatcher(PATH_A, watcher);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                EMPTY_ACL
        );

        assertNull(result);
        verifyNoInteractions(watcher);
    }

// ============================================================
// removeWatcher(Watcher)
// ============================================================

    @Test
    void removeWatcherWithoutPathAcceptsUnknownWatcher() {
        Watcher watcher = newWatcher();

        assertDoesNotThrow(() -> manager.removeWatcher(watcher));

        assertEquals(0, manager.size());
    }

    @Test
    void removeWatcherWithoutPathAcceptsRegisteredWatcher() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);

        assertDoesNotThrow(() -> manager.removeWatcher(watcher));
    }

    @Test
    void removeWatcherWithoutPathAcceptsWatcherOnMultiplePaths() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);
        manager.addWatch(PATH_B, watcher);
        manager.addWatch(PATH_C, watcher);

        assertDoesNotThrow(() -> manager.removeWatcher(watcher));
    }

    @Test
    void removeWatcherWithoutPathCanBeCalledRepeatedly() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);

        assertDoesNotThrow(() -> {
            manager.removeWatcher(watcher);
            manager.removeWatcher(watcher);
        });
    }

// ============================================================
// triggerWatch(String, EventType, long, List<ACL>)
// ============================================================

    @Test
    void triggerWatchReturnsNullForUnknownPath() {
        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL
        );

        assertNull(result);
        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchNotifiesSingleWatcher() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL
        );

        assertNotNull(result);
        assertEquals(1, result.size());
        assertEvent(watcher, EventType.NodeCreated, PATH_A, ZXID);

        assertFalse(manager.containsWatcher(PATH_A, watcher));
        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchNotifiesAllWatchersOnPath() {
        Watcher first = newWatcher();
        Watcher second = newWatcher();
        Watcher third = newWatcher();

        manager.addWatch(PATH_A, first);
        manager.addWatch(PATH_A, second);
        manager.addWatch(PATH_A, third);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                EMPTY_ACL
        );

        assertNotNull(result);
        assertEquals(3, result.size());

        assertEvent(first, EventType.NodeDataChanged, PATH_A, ZXID);
        assertEvent(second, EventType.NodeDataChanged, PATH_A, ZXID);
        assertEvent(third, EventType.NodeDataChanged, PATH_A, ZXID);

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchNotifiesOnlyWatchersOnMatchingPath() {
        Watcher first = newWatcher();
        Watcher second = newWatcher();

        manager.addWatch(PATH_A, first);
        manager.addWatch(PATH_B, second);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDeleted,
                ZXID,
                EMPTY_ACL
        );

        assertNotNull(result);
        assertEquals(1, result.size());

        assertEvent(first, EventType.NodeDeleted, PATH_A, ZXID);
        verifyNoInteractions(second);

        assertFalse(manager.containsWatcher(PATH_A, first));
        assertTrue(manager.containsWatcher(PATH_B, second));
        assertEquals(1, manager.size());
    }

    @Test
    void triggerWatchConsumesRegistrationOnlyOnce() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);

        WatcherOrBitSet firstResult = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL
        );

        WatcherOrBitSet secondResult = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID + 1,
                EMPTY_ACL
        );

        assertNotNull(firstResult);
        assertNull(secondResult);

        assertEvent(watcher, EventType.NodeCreated, PATH_A, ZXID);
        verify(watcher, times(1)).process(any(WatchedEvent.class));

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchDeliversNodeCreatedEvent() {
        assertTriggerEvent(
                EventType.NodeCreated,
                PATH_A,
                100L
        );
    }

    @Test
    void triggerWatchDeliversNodeDeletedEvent() {
        assertTriggerEvent(
                EventType.NodeDeleted,
                PATH_A,
                200L
        );
    }

    @Test
    void triggerWatchDeliversNodeDataChangedEvent() {
        assertTriggerEvent(
                EventType.NodeDataChanged,
                PATH_A,
                300L
        );
    }

    @Test
    void triggerWatchDeliversNodeChildrenChangedEvent() {
        assertTriggerEvent(
                EventType.NodeChildrenChanged,
                PATH_A,
                400L
        );
    }

    private void assertTriggerEvent(
            EventType type,
            String path,
            long zxid) {

        Watcher watcher = newWatcher();

        manager.addWatch(path, watcher);

        WatcherOrBitSet result = manager.triggerWatch(
                path,
                type,
                zxid,
                EMPTY_ACL
        );

        assertNotNull(result);
        assertEquals(1, result.size());

        assertEvent(watcher, type, path, zxid);
        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchPreservesZeroZxid() {
        assertTriggerEvent(
                EventType.NodeCreated,
                PATH_A,
                0L
        );
    }

    @Test
    void triggerWatchPreservesNegativeZxid() {
        assertTriggerEvent(
                EventType.NodeDeleted,
                PATH_A,
                -1L
        );
    }

    @Test
    void triggerWatchPreservesLargeZxid() {
        assertTriggerEvent(
                EventType.NodeDataChanged,
                PATH_A,
                Long.MAX_VALUE
        );
    }

    @Test
    void triggerWatchAcceptsNullAcl() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                null
        );

        assertNotNull(result);
        assertEquals(1, result.size());

        assertEvent(watcher, EventType.NodeCreated, PATH_A, ZXID);
    }

    @Test
    void triggerWatchDoesNotNotifyRemovedWatcher() {
        Watcher removed = newWatcher();
        Watcher remaining = newWatcher();

        manager.addWatch(PATH_A, removed);
        manager.addWatch(PATH_A, remaining);

        assertTrue(manager.removeWatcher(PATH_A, removed));

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDeleted,
                ZXID,
                EMPTY_ACL
        );

        assertNotNull(result);
        assertEquals(1, result.size());

        verifyNoInteractions(removed);
        assertEvent(remaining, EventType.NodeDeleted, PATH_A, ZXID);
    }

    @Test
    void triggerWatchAllowsWatcherToBeRegisteredAgain() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);

        manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL
        );

        assertTrue(manager.addWatch(PATH_A, watcher));

        manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID + 1,
                EMPTY_ACL
        );

        verify(watcher, times(2)).process(any(WatchedEvent.class));

        verify(watcher).process(argThat(event ->
                event.getType() == EventType.NodeCreated
                        && event.getZxid() == ZXID
        ));

        verify(watcher).process(argThat(event ->
                event.getType() == EventType.NodeDataChanged
                        && event.getZxid() == ZXID + 1
        ));

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchPreservesRegistrationsOnOtherPaths() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);
        manager.addWatch(PATH_B, watcher);

        WatcherOrBitSet firstResult = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL
        );

        assertNotNull(firstResult);
        assertTrue(manager.containsWatcher(PATH_B, watcher));
        assertEquals(1, manager.size());

        WatcherOrBitSet secondResult = manager.triggerWatch(
                PATH_B,
                EventType.NodeDeleted,
                ZXID + 1,
                EMPTY_ACL
        );

        assertNotNull(secondResult);

        verify(watcher, times(2)).process(any(WatchedEvent.class));

        assertEquals(0, manager.size());
    }

// ============================================================
// triggerWatch(String, EventType, long, List<ACL>,
//              WatcherOrBitSet)
// ============================================================

    @Test
    void triggerWatchWithSuppressionReturnsNullForUnknownPath() {
        Watcher suppressed = newWatcher();

        WatcherOrBitSet suppress = suppressionOf(suppressed);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL,
                suppress
        );

        assertNull(result);
        assertEquals(0, manager.size());

        verifyNoInteractions(suppressed);
    }

    @Test
    void triggerWatchWithNullSuppressionNotifiesWatcher() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL,
                null
        );

        assertNotNull(result);
        assertEquals(1, result.size());

        assertEvent(watcher, EventType.NodeCreated, PATH_A, ZXID);

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithEmptySuppressionNotifiesAllWatchers() {
        Watcher first = newWatcher();
        Watcher second = newWatcher();

        manager.addWatch(PATH_A, first);
        manager.addWatch(PATH_A, second);

        WatcherOrBitSet suppress = suppressionOf();

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                EMPTY_ACL,
                suppress
        );

        assertNotNull(result);
        assertEquals(2, result.size());

        assertEvent(first, EventType.NodeDataChanged, PATH_A, ZXID);
        assertEvent(second, EventType.NodeDataChanged, PATH_A, ZXID);

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressionSkipsSelectedWatcher() {
        Watcher suppressed = newWatcher();
        Watcher notified = newWatcher();

        manager.addWatch(PATH_A, suppressed);
        manager.addWatch(PATH_A, notified);

        WatcherOrBitSet suppress = suppressionOf(suppressed);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDeleted,
                ZXID,
                EMPTY_ACL,
                suppress
        );

        assertNotNull(result);
        assertEquals(2, result.size());

        verifyNoInteractions(suppressed);

        assertEvent(notified, EventType.NodeDeleted, PATH_A, ZXID);

        assertFalse(manager.containsWatcher(PATH_A, suppressed));
        assertFalse(manager.containsWatcher(PATH_A, notified));

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressionSkipsMultipleWatchers() {
        Watcher first = newWatcher();
        Watcher second = newWatcher();
        Watcher third = newWatcher();

        manager.addWatch(PATH_A, first);
        manager.addWatch(PATH_A, second);
        manager.addWatch(PATH_A, third);

        WatcherOrBitSet suppress = suppressionOf(first, second);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeChildrenChanged,
                ZXID,
                EMPTY_ACL,
                suppress
        );

        assertNotNull(result);
        assertEquals(3, result.size());

        verifyNoInteractions(first);
        verifyNoInteractions(second);

        assertEvent(
                third,
                EventType.NodeChildrenChanged,
                PATH_A,
                ZXID
        );

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressionSkipsAllWatchers() {
        Watcher first = newWatcher();
        Watcher second = newWatcher();

        manager.addWatch(PATH_A, first);
        manager.addWatch(PATH_A, second);

        WatcherOrBitSet suppress = suppressionOf(first, second);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL,
                suppress
        );

        assertNotNull(result);
        assertEquals(2, result.size());

        verifyNoInteractions(first);
        verifyNoInteractions(second);

        assertEquals(0, manager.size());

        assertFalse(manager.containsWatcher(PATH_A, first));
        assertFalse(manager.containsWatcher(PATH_A, second));
    }

    @Test
    void triggerWatchWithSuppressionIgnoresUnregisteredWatcher() {
        Watcher registered = newWatcher();
        Watcher unrelated = newWatcher();

        manager.addWatch(PATH_A, registered);

        WatcherOrBitSet suppress = suppressionOf(unrelated);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL,
                suppress
        );

        assertNotNull(result);
        assertEquals(1, result.size());

        assertEvent(registered, EventType.NodeCreated, PATH_A, ZXID);

        verifyNoInteractions(unrelated);

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressionRemovesSuppressedRegistration() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);

        WatcherOrBitSet suppress = suppressionOf(watcher);

        WatcherOrBitSet firstResult = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL,
                suppress
        );

        assertNotNull(firstResult);
        assertEquals(1, firstResult.size());

        verifyNoInteractions(watcher);

        assertFalse(manager.containsWatcher(PATH_A, watcher));

        WatcherOrBitSet secondResult = manager.triggerWatch(
                PATH_A,
                EventType.NodeDeleted,
                ZXID + 1,
                EMPTY_ACL
        );

        assertNull(secondResult);

        verifyNoInteractions(watcher);
    }

    @Test
    void triggerWatchWithSuppressionPreservesOtherPaths() {
        Watcher suppressed = newWatcher();
        Watcher other = newWatcher();

        manager.addWatch(PATH_A, suppressed);
        manager.addWatch(PATH_B, suppressed);
        manager.addWatch(PATH_B, other);

        WatcherOrBitSet suppress = suppressionOf(suppressed);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL,
                suppress
        );

        assertNotNull(result);
        assertEquals(1, result.size());

        verifyNoInteractions(suppressed);
        verifyNoInteractions(other);

        assertFalse(manager.containsWatcher(PATH_A, suppressed));

        assertTrue(manager.containsWatcher(PATH_B, suppressed));
        assertTrue(manager.containsWatcher(PATH_B, other));

        assertEquals(2, manager.size());
    }

    @Test
    void triggerWatchWithSuppressionPreservesEventInformation() {
        Watcher suppressed = newWatcher();
        Watcher notified = newWatcher();

        manager.addWatch(PATH_A, suppressed);
        manager.addWatch(PATH_A, notified);

        WatcherOrBitSet suppress = suppressionOf(suppressed);

        long zxid = Long.MAX_VALUE;

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                zxid,
                EMPTY_ACL,
                suppress
        );

        assertNotNull(result);

        verifyNoInteractions(suppressed);

        assertEvent(
                notified,
                EventType.NodeDataChanged,
                PATH_A,
                zxid
        );
    }

    @Test
    void triggerWatchWithSuppressionAcceptsNullAcl() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                null,
                null
        );

        assertNotNull(result);
        assertEquals(1, result.size());

        assertEvent(watcher, EventType.NodeCreated, PATH_A, ZXID);
    }

// ============================================================
// Interaction between operations
// ============================================================

    @Test
    void removedWatcherIsNotIncludedInTriggeredSet() {
        Watcher removed = newWatcher();
        Watcher remaining = newWatcher();

        manager.addWatch(PATH_A, removed);
        manager.addWatch(PATH_A, remaining);

        assertTrue(manager.removeWatcher(PATH_A, removed));

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL
        );

        assertNotNull(result);
        assertEquals(1, result.size());

        verifyNoInteractions(removed);

        assertEvent(
                remaining,
                EventType.NodeCreated,
                PATH_A,
                ZXID
        );
    }

    @Test
    void removingLastWatcherLeavesNoPendingNotification() {
        Watcher first = newWatcher();
        Watcher second = newWatcher();

        manager.addWatch(PATH_A, first);
        manager.addWatch(PATH_A, second);

        assertTrue(manager.removeWatcher(PATH_A, first));
        assertTrue(manager.removeWatcher(PATH_A, second));

        assertEquals(0, manager.size());

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDeleted,
                ZXID,
                EMPTY_ACL
        );

        assertNull(result);

        verifyNoInteractions(first);
        verifyNoInteractions(second);
    }

    @Test
    void duplicateRegistrationProducesSingleNotification() {
        Watcher watcher = newWatcher();

        assertTrue(manager.addWatch(PATH_A, watcher));
        assertFalse(manager.addWatch(PATH_A, watcher));
        assertFalse(manager.addWatch(PATH_A, watcher));

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL
        );

        assertNotNull(result);
        assertEquals(1, result.size());

        verify(watcher, times(1)).process(any(WatchedEvent.class));

        assertEquals(0, manager.size());
    }

    @Test
    void sameWatcherReceivesIndependentEventsForDifferentPaths() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);
        manager.addWatch(PATH_B, watcher);

        manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                100L,
                EMPTY_ACL
        );

        manager.triggerWatch(
                PATH_B,
                EventType.NodeDeleted,
                200L,
                EMPTY_ACL
        );

        verify(watcher).process(argThat(event ->
                event.getType() == EventType.NodeCreated
                        && PATH_A.equals(event.getPath())
                        && event.getZxid() == 100L
                        && event.getState() == KeeperState.SyncConnected
        ));

        verify(watcher).process(argThat(event ->
                event.getType() == EventType.NodeDeleted
                        && PATH_B.equals(event.getPath())
                        && event.getZxid() == 200L
                        && event.getState() == KeeperState.SyncConnected
        ));

        verify(watcher, times(2)).process(any(WatchedEvent.class));

        assertEquals(0, manager.size());
    }

    @Test
    void managerMaintainsConsistentStateAcrossOperations() {
        Watcher first = newWatcher();
        Watcher second = newWatcher();
        Watcher third = newWatcher();

        assertTrue(manager.addWatch(PATH_A, first));
        assertTrue(manager.addWatch(PATH_A, second));
        assertTrue(manager.addWatch(PATH_B, first));
        assertTrue(manager.addWatch(PATH_C, third));

        assertEquals(4, manager.size());

        assertTrue(manager.removeWatcher(PATH_A, second));

        assertEquals(3, manager.size());

        WatcherOrBitSet firstResult = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                100L,
                EMPTY_ACL
        );

        assertNotNull(firstResult);
        assertEquals(1, firstResult.size());

        assertEquals(2, manager.size());

        assertFalse(manager.containsWatcher(PATH_A, first));
        assertTrue(manager.containsWatcher(PATH_B, first));
        assertTrue(manager.containsWatcher(PATH_C, third));

        WatcherOrBitSet secondResult = manager.triggerWatch(
                PATH_B,
                EventType.NodeDeleted,
                200L,
                EMPTY_ACL
        );

        assertNotNull(secondResult);
        assertEquals(1, secondResult.size());

        assertEquals(1, manager.size());

        WatcherOrBitSet thirdResult = manager.triggerWatch(
                PATH_C,
                EventType.NodeDataChanged,
                300L,
                EMPTY_ACL
        );

        assertNotNull(thirdResult);
        assertEquals(1, thirdResult.size());

        assertEquals(0, manager.size());

        assertEvent(first, EventType.NodeCreated, PATH_A, 100L);

        verify(first).process(argThat(event ->
                event.getType() == EventType.NodeDeleted
                        && PATH_B.equals(event.getPath())
                        && event.getZxid() == 200L
        ));

        verify(first, times(2)).process(any(WatchedEvent.class));

        verifyNoInteractions(second);

        assertEvent(third, EventType.NodeDataChanged, PATH_C, 300L);
    }

    @Test
    void managerCanBeReusedAfterAllWatchesAreTriggered() {
        Watcher first = newWatcher();
        Watcher second = newWatcher();

        manager.addWatch(PATH_A, first);

        manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL
        );

        assertEquals(0, manager.size());

        assertTrue(manager.addWatch(PATH_B, second));

        assertEquals(1, manager.size());

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_B,
                EventType.NodeDeleted,
                ZXID + 1,
                EMPTY_ACL
        );

        assertNotNull(result);
        assertEquals(1, result.size());

        assertEvent(first, EventType.NodeCreated, PATH_A, ZXID);

        assertEvent(
                second,
                EventType.NodeDeleted,
                PATH_B,
                ZXID + 1
        );

        assertEquals(0, manager.size());
    }


}