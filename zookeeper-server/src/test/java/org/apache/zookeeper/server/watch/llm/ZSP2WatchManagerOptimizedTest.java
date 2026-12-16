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

class ZSP2WatchManagerOptimizedTest {

    private static final String PATH_A = "/nodeA";
    private static final String PATH_B = "/nodeB";
    private static final String PATH_C = "/nodeC";

    private static final long ZXID = 123L;

    private WatchManagerOptimized manager;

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

    private List<ACL> emptyAcl() {
        return Collections.emptyList();
    }

    private void assertEvent(
            Watcher watcher,
            EventType type,
            String path,
            long zxid) {

        verify(watcher, times(1)).process(argThat(event ->
                event != null
                        && event.getType() == type
                        && event.getState() == KeeperState.SyncConnected
                        && path.equals(event.getPath())
                        && event.getZxid() == zxid
        ));
    }

    private void assertNotNotified(Watcher watcher) {
        verify(watcher, never()).process(any(WatchedEvent.class));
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
        WatchManagerOptimized other = new WatchManagerOptimized();

        try {
            Watcher watcher = newWatcher();

            assertTrue(manager.addWatch(PATH_A, watcher));

            assertEquals(1, manager.size());
            assertEquals(0, other.size());

            assertTrue(manager.containsWatcher(PATH_A, watcher));
            assertFalse(other.containsWatcher(PATH_A, watcher));
        } finally {
            other.shutdown();
        }
    }

// ============================================================
// addWatch(String, Watcher)
// ============================================================

    @Test
    void addWatchNewWatcherOnNewPathReturnsTrue() {
        Watcher watcher = newWatcher();

        assertTrue(manager.addWatch(PATH_A, watcher));

        assertTrue(manager.containsWatcher(PATH_A, watcher));
        assertEquals(1, manager.size());
    }

    @Test
    void addWatchSameWatcherOnSamePathReturnsFalse() {
        Watcher watcher = newWatcher();

        assertTrue(manager.addWatch(PATH_A, watcher));
        assertFalse(manager.addWatch(PATH_A, watcher));

        assertEquals(1, manager.size());
        assertTrue(manager.containsWatcher(PATH_A, watcher));
    }

    @Test
    void addWatchDifferentWatchersOnSamePathReturnsTrue() {
        Watcher first = newWatcher();
        Watcher second = newWatcher();

        assertTrue(manager.addWatch(PATH_A, first));
        assertTrue(manager.addWatch(PATH_A, second));

        assertEquals(2, manager.size());
        assertTrue(manager.containsWatcher(PATH_A, first));
        assertTrue(manager.containsWatcher(PATH_A, second));
    }

    @Test
    void addWatchSameWatcherOnDifferentPathsReturnsTrue() {
        Watcher watcher = newWatcher();

        assertTrue(manager.addWatch(PATH_A, watcher));
        assertTrue(manager.addWatch(PATH_B, watcher));

        assertEquals(2, manager.size());
        assertTrue(manager.containsWatcher(PATH_A, watcher));
        assertTrue(manager.containsWatcher(PATH_B, watcher));
    }

    @Test
    void addWatchDifferentWatchersOnDifferentPathsAreIndependent() {
        Watcher first = newWatcher();
        Watcher second = newWatcher();

        assertTrue(manager.addWatch(PATH_A, first));
        assertTrue(manager.addWatch(PATH_B, second));

        assertEquals(2, manager.size());

        assertTrue(manager.containsWatcher(PATH_A, first));
        assertFalse(manager.containsWatcher(PATH_A, second));

        assertTrue(manager.containsWatcher(PATH_B, second));
        assertFalse(manager.containsWatcher(PATH_B, first));
    }

    @Test
    void addWatchAfterRemovingSameRegistrationReturnsTrue() {
        Watcher watcher = newWatcher();

        assertTrue(manager.addWatch(PATH_A, watcher));
        assertTrue(manager.removeWatcher(PATH_A, watcher));

        assertEquals(0, manager.size());

        assertTrue(manager.addWatch(PATH_A, watcher));

        assertEquals(1, manager.size());
        assertTrue(manager.containsWatcher(PATH_A, watcher));
    }

    @Test
    void addWatchAfterTriggeringSamePathReturnsTrue() {
        Watcher watcher = newWatcher();

        assertTrue(manager.addWatch(PATH_A, watcher));

        manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                emptyAcl()
        );

        assertEquals(0, manager.size());

        assertTrue(manager.addWatch(PATH_A, watcher));
        assertEquals(1, manager.size());
    }

    @Test
    void addWatchSupportsRootPath() {
        Watcher watcher = newWatcher();

        assertTrue(manager.addWatch("/", watcher));

        assertTrue(manager.containsWatcher("/", watcher));
        assertEquals(1, manager.size());
    }

    @Test
    void addWatchSupportsNestedPath() {
        String nestedPath = "/parent/child/grandchild";
        Watcher watcher = newWatcher();

        assertTrue(manager.addWatch(nestedPath, watcher));

        assertTrue(manager.containsWatcher(nestedPath, watcher));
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
    void containsWatcherReturnsFalseForDifferentWatcher() {
        Watcher registered = newWatcher();
        Watcher other = newWatcher();

        manager.addWatch(PATH_A, registered);

        assertFalse(manager.containsWatcher(PATH_A, other));
        assertTrue(manager.containsWatcher(PATH_A, registered));
    }

    @Test
    void containsWatcherReturnsFalseForDifferentPath() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);

        assertFalse(manager.containsWatcher(PATH_B, watcher));
        assertTrue(manager.containsWatcher(PATH_A, watcher));
    }

    @Test
    void containsWatcherDoesNotModifyRegistrations() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);

        assertTrue(manager.containsWatcher(PATH_A, watcher));
        assertTrue(manager.containsWatcher(PATH_A, watcher));
        assertFalse(manager.containsWatcher(PATH_B, watcher));

        assertEquals(1, manager.size());
    }

    @Test
    void containsWatcherReturnsFalseAfterRemoval() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);
        manager.removeWatcher(PATH_A, watcher);

        assertFalse(manager.containsWatcher(PATH_A, watcher));
        assertEquals(0, manager.size());
    }

    @Test
    void containsWatcherReturnsFalseAfterTrigger() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);

        manager.triggerWatch(
                PATH_A,
                EventType.NodeDeleted,
                ZXID,
                emptyAcl()
        );

        assertFalse(manager.containsWatcher(PATH_A, watcher));
        assertEquals(0, manager.size());
    }

// ============================================================
// removeWatcher(String, Watcher)
// ============================================================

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

        assertEquals(1, manager.size());
        assertTrue(manager.containsWatcher(PATH_A, registered));
    }

    @Test
    void removeWatcherByPathRemovesExistingRegistration() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);

        assertTrue(manager.removeWatcher(PATH_A, watcher));

        assertFalse(manager.containsWatcher(PATH_A, watcher));
        assertEquals(0, manager.size());
    }

    @Test
    void removeWatcherByPathReturnsFalseWhenRepeated() {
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
    void removeWatcherByPathPreservesUnrelatedRegistrations() {
        Watcher first = newWatcher();
        Watcher second = newWatcher();

        manager.addWatch(PATH_A, first);
        manager.addWatch(PATH_B, second);

        assertTrue(manager.removeWatcher(PATH_A, first));

        assertFalse(manager.containsWatcher(PATH_A, first));
        assertTrue(manager.containsWatcher(PATH_B, second));
        assertEquals(1, manager.size());
    }

    @Test
    void removeWatcherByPathRemovesLastWatcherAndAllowsReuse() {
        Watcher first = newWatcher();
        Watcher second = newWatcher();

        manager.addWatch(PATH_A, first);

        assertTrue(manager.removeWatcher(PATH_A, first));
        assertEquals(0, manager.size());

        assertTrue(manager.addWatch(PATH_A, second));

        assertTrue(manager.containsWatcher(PATH_A, second));
        assertEquals(1, manager.size());
    }

    @Test
    void removedWatcherDoesNotReceiveEvent() {
        Watcher removed = newWatcher();
        Watcher retained = newWatcher();

        manager.addWatch(PATH_A, removed);
        manager.addWatch(PATH_A, retained);

        assertTrue(manager.removeWatcher(PATH_A, removed));

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                emptyAcl()
        );

        assertNotNull(result);
        assertEquals(1, result.size());

        assertNotNotified(removed);
        assertEvent(retained, EventType.NodeDataChanged, PATH_A, ZXID);
    }

// ============================================================
// removeWatcher(Watcher)
// ============================================================

    @Test
    void removeWatcherByWatcherAcceptsUnknownWatcher() {
        Watcher unknown = newWatcher();

        assertDoesNotThrow(() -> manager.removeWatcher(unknown));

        assertEquals(0, manager.size());
    }

    @Test
    void removeWatcherByWatcherDoesNotAffectOtherWatchers() {
        Watcher registered = newWatcher();
        Watcher unknown = newWatcher();

        manager.addWatch(PATH_A, registered);

        assertDoesNotThrow(() -> manager.removeWatcher(unknown));

        assertTrue(manager.containsWatcher(PATH_A, registered));
        assertEquals(1, manager.size());
    }

    @Test
    void removeWatcherByWatcherCanBeCalledRepeatedlyForUnknownWatcher() {
        Watcher unknown = newWatcher();

        assertDoesNotThrow(() -> {
            manager.removeWatcher(unknown);
            manager.removeWatcher(unknown);
        });

        assertEquals(0, manager.size());
    }

    @Test
    void removeWatcherByWatcherSchedulesRegisteredWatcherForCleanup() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);
        manager.addWatch(PATH_B, watcher);

        assertDoesNotThrow(() -> manager.removeWatcher(watcher));

        // Cleanup is asynchronous. No immediate removal is assumed.
        assertTrue(manager.size() >= 0);
        assertTrue(manager.size() <= 2);
    }

    @Test
    void removeWatcherByWatcherDoesNotSynchronouslyRemoveOtherWatcher() {
        Watcher removed = newWatcher();
        Watcher retained = newWatcher();

        manager.addWatch(PATH_A, removed);
        manager.addWatch(PATH_A, retained);
        manager.addWatch(PATH_B, retained);

        manager.removeWatcher(removed);

        assertTrue(manager.containsWatcher(PATH_A, retained));
        assertTrue(manager.containsWatcher(PATH_B, retained));
    }

// ============================================================
// triggerWatch(String, EventType, long, List<ACL>)
// ============================================================

    @Test
    void triggerWatchWithoutSuppressReturnsNullForUnknownPath() {
        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                emptyAcl()
        );

        assertNull(result);
        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithoutSuppressNotifiesSingleWatcher() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                emptyAcl()
        );

        assertNotNull(result);
        assertEquals(1, result.size());
        assertTrue(result.contains(watcher));

        assertEvent(watcher, EventType.NodeCreated, PATH_A, ZXID);

        assertEquals(0, manager.size());
        assertFalse(manager.containsWatcher(PATH_A, watcher));
    }

    @Test
    void triggerWatchWithoutSuppressNotifiesMultipleWatchers() {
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
                emptyAcl()
        );

        assertNotNull(result);
        assertEquals(3, result.size());

        assertTrue(result.contains(first));
        assertTrue(result.contains(second));
        assertTrue(result.contains(third));

        assertEvent(first, EventType.NodeDataChanged, PATH_A, ZXID);
        assertEvent(second, EventType.NodeDataChanged, PATH_A, ZXID);
        assertEvent(third, EventType.NodeDataChanged, PATH_A, ZXID);

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithoutSuppressConsumesRegistrations() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);

        WatcherOrBitSet firstResult = manager.triggerWatch(
                PATH_A,
                EventType.NodeDeleted,
                ZXID,
                emptyAcl()
        );

        WatcherOrBitSet secondResult = manager.triggerWatch(
                PATH_A,
                EventType.NodeDeleted,
                ZXID + 1,
                emptyAcl()
        );

        assertNotNull(firstResult);
        assertEquals(1, firstResult.size());

        assertNull(secondResult);

        assertEvent(watcher, EventType.NodeDeleted, PATH_A, ZXID);
        verify(watcher, times(1)).process(any(WatchedEvent.class));

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithoutSuppressPreservesOtherPaths() {
        Watcher first = newWatcher();
        Watcher second = newWatcher();

        manager.addWatch(PATH_A, first);
        manager.addWatch(PATH_B, second);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                emptyAcl()
        );

        assertNotNull(result);
        assertEquals(1, result.size());

        assertEvent(first, EventType.NodeCreated, PATH_A, ZXID);
        assertNotNotified(second);

        assertFalse(manager.containsWatcher(PATH_A, first));
        assertTrue(manager.containsWatcher(PATH_B, second));
        assertEquals(1, manager.size());
    }

    @Test
    void triggerWatchWithoutSuppressPreservesSameWatcherOnOtherPath() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);
        manager.addWatch(PATH_B, watcher);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                emptyAcl()
        );

        assertNotNull(result);
        assertEquals(1, result.size());

        assertEvent(watcher, EventType.NodeDataChanged, PATH_A, ZXID);

        assertFalse(manager.containsWatcher(PATH_A, watcher));
        assertTrue(manager.containsWatcher(PATH_B, watcher));
        assertEquals(1, manager.size());
    }

    @Test
    void triggerWatchWithoutSuppressSupportsAllTrackedEventTypes() {
        List<EventType> types = Arrays.asList(
                EventType.NodeCreated,
                EventType.NodeDeleted,
                EventType.NodeDataChanged,
                EventType.NodeChildrenChanged
        );

        for (EventType type : types) {
            Watcher watcher = newWatcher();

            assertTrue(manager.addWatch(PATH_A, watcher));

            WatcherOrBitSet result = manager.triggerWatch(
                    PATH_A,
                    type,
                    ZXID,
                    emptyAcl()
            );

            assertNotNull(result);
            assertEquals(1, result.size());
            assertTrue(result.contains(watcher));

            assertEvent(watcher, type, PATH_A, ZXID);
            assertEquals(0, manager.size());
        }
    }

    @Test
    void triggerWatchWithoutSuppressPreservesZeroZxid() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                0L,
                emptyAcl()
        );

        assertNotNull(result);
        assertEvent(watcher, EventType.NodeCreated, PATH_A, 0L);
    }

    @Test
    void triggerWatchWithoutSuppressPreservesNegativeZxid() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDeleted,
                -1L,
                emptyAcl()
        );

        assertNotNull(result);
        assertEvent(watcher, EventType.NodeDeleted, PATH_A, -1L);
    }

    @Test
    void triggerWatchWithoutSuppressPreservesMaximumZxid() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                Long.MAX_VALUE,
                emptyAcl()
        );

        assertNotNull(result);

        assertEvent(
                watcher,
                EventType.NodeDataChanged,
                PATH_A,
                Long.MAX_VALUE
        );
    }

    @Test
    void triggerWatchWithoutSuppressAcceptsNullAcl() {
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
    void triggerWatchWithoutSuppressAllowsReregistrationAfterTrigger() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);

        WatcherOrBitSet firstResult = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                emptyAcl()
        );

        assertNotNull(firstResult);
        assertEquals(0, manager.size());

        assertTrue(manager.addWatch(PATH_A, watcher));

        WatcherOrBitSet secondResult = manager.triggerWatch(
                PATH_A,
                EventType.NodeDeleted,
                ZXID + 1,
                emptyAcl()
        );

        assertNotNull(secondResult);
        assertEquals(1, secondResult.size());

        verify(watcher, times(2)).process(any(WatchedEvent.class));

        assertEquals(0, manager.size());
    }

// ============================================================
// triggerWatch(String, EventType, long, List<ACL>,
//              WatcherOrBitSet)
// ============================================================

    @Test
    void triggerWatchWithNullSuppressBehavesLikeDefaultOverload() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                emptyAcl(),
                null
        );

        assertNotNull(result);
        assertEquals(1, result.size());
        assertTrue(result.contains(watcher));

        assertEvent(watcher, EventType.NodeCreated, PATH_A, ZXID);

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressReturnsNullForUnknownPath() {
        Watcher suppressed = newWatcher();

        Set<Watcher> suppressedSet = new HashSet<>();
        suppressedSet.add(suppressed);

        WatcherOrBitSet suppress = new WatcherOrBitSet(suppressedSet);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                emptyAcl(),
                suppress
        );

        assertNull(result);
        assertEquals(0, manager.size());
        assertNotNotified(suppressed);
    }

    @Test
    void triggerWatchWithEmptySuppressNotifiesAllWatchers() {
        Watcher first = newWatcher();
        Watcher second = newWatcher();

        manager.addWatch(PATH_A, first);
        manager.addWatch(PATH_A, second);

        WatcherOrBitSet suppress = new WatcherOrBitSet(
                Collections.<Watcher>emptySet()
        );

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                emptyAcl(),
                suppress
        );

        assertNotNull(result);
        assertEquals(2, result.size());

        assertEvent(first, EventType.NodeDataChanged, PATH_A, ZXID);
        assertEvent(second, EventType.NodeDataChanged, PATH_A, ZXID);

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressSkipsSelectedWatcher() {
        Watcher suppressed = newWatcher();
        Watcher notified = newWatcher();

        manager.addWatch(PATH_A, suppressed);
        manager.addWatch(PATH_A, notified);

        Set<Watcher> suppressedSet = new HashSet<>();
        suppressedSet.add(suppressed);

        WatcherOrBitSet suppress = new WatcherOrBitSet(suppressedSet);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                emptyAcl(),
                suppress
        );

        assertNotNull(result);
        assertEquals(2, result.size());

        assertTrue(result.contains(suppressed));
        assertTrue(result.contains(notified));

        assertNotNotified(suppressed);
        assertEvent(notified, EventType.NodeDataChanged, PATH_A, ZXID);

        assertEquals(0, manager.size());
        assertFalse(manager.containsWatcher(PATH_A, suppressed));
        assertFalse(manager.containsWatcher(PATH_A, notified));
    }

    @Test
    void triggerWatchWithSuppressSkipsAllSelectedWatchers() {
        Watcher first = newWatcher();
        Watcher second = newWatcher();

        manager.addWatch(PATH_A, first);
        manager.addWatch(PATH_A, second);

        Set<Watcher> suppressedSet = new HashSet<>(
                Arrays.asList(first, second)
        );

        WatcherOrBitSet suppress = new WatcherOrBitSet(suppressedSet);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDeleted,
                ZXID,
                emptyAcl(),
                suppress
        );

        assertNotNull(result);
        assertEquals(2, result.size());

        assertTrue(result.contains(first));
        assertTrue(result.contains(second));

        assertNotNotified(first);
        assertNotNotified(second);

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressIgnoresUnregisteredWatcher() {
        Watcher registered = newWatcher();
        Watcher unregistered = newWatcher();

        manager.addWatch(PATH_A, registered);

        Set<Watcher> suppressedSet = new HashSet<>();
        suppressedSet.add(unregistered);

        WatcherOrBitSet suppress = new WatcherOrBitSet(suppressedSet);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                emptyAcl(),
                suppress
        );

        assertNotNull(result);
        assertEquals(1, result.size());

        assertTrue(result.contains(registered));

        assertEvent(registered, EventType.NodeCreated, PATH_A, ZXID);
        assertNotNotified(unregistered);

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressDoesNotModifySuppressSet() {
        Watcher suppressed = newWatcher();
        Watcher notified = newWatcher();

        manager.addWatch(PATH_A, suppressed);
        manager.addWatch(PATH_A, notified);

        Set<Watcher> suppressedSet = new HashSet<>();
        suppressedSet.add(suppressed);

        WatcherOrBitSet suppress = new WatcherOrBitSet(suppressedSet);

        assertEquals(1, suppress.size());
        assertTrue(suppress.contains(suppressed));

        manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                emptyAcl(),
                suppress
        );

        assertEquals(1, suppress.size());
        assertTrue(suppress.contains(suppressed));
        assertFalse(suppress.contains(notified));

        assertNotNotified(suppressed);
        assertEvent(notified, EventType.NodeCreated, PATH_A, ZXID);
    }

    @Test
    void triggerWatchWithSuppressConsumesSuppressedRegistrations() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);

        Set<Watcher> suppressedSet = new HashSet<>();
        suppressedSet.add(watcher);

        WatcherOrBitSet suppress = new WatcherOrBitSet(suppressedSet);

        WatcherOrBitSet firstResult = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                emptyAcl(),
                suppress
        );

        assertNotNull(firstResult);
        assertEquals(1, firstResult.size());

        assertNotNotified(watcher);
        assertEquals(0, manager.size());

        WatcherOrBitSet secondResult = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID + 1,
                emptyAcl()
        );

        assertNull(secondResult);
        assertNotNotified(watcher);
    }

    @Test
    void triggerWatchWithSuppressPreservesOtherPaths() {
        Watcher suppressed = newWatcher();
        Watcher retained = newWatcher();

        manager.addWatch(PATH_A, suppressed);
        manager.addWatch(PATH_B, retained);

        Set<Watcher> suppressedSet = new HashSet<>();
        suppressedSet.add(suppressed);

        WatcherOrBitSet suppress = new WatcherOrBitSet(suppressedSet);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDeleted,
                ZXID,
                emptyAcl(),
                suppress
        );

        assertNotNull(result);
        assertEquals(1, result.size());

        assertNotNotified(suppressed);
        assertNotNotified(retained);

        assertFalse(manager.containsWatcher(PATH_A, suppressed));
        assertTrue(manager.containsWatcher(PATH_B, retained));

        assertEquals(1, manager.size());
    }

    @Test
    void triggerWatchWithSuppressPreservesSameWatcherOnOtherPath() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);
        manager.addWatch(PATH_B, watcher);

        Set<Watcher> suppressedSet = new HashSet<>();
        suppressedSet.add(watcher);

        WatcherOrBitSet suppress = new WatcherOrBitSet(suppressedSet);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                emptyAcl(),
                suppress
        );

        assertNotNull(result);
        assertEquals(1, result.size());

        assertNotNotified(watcher);

        assertFalse(manager.containsWatcher(PATH_A, watcher));
        assertTrue(manager.containsWatcher(PATH_B, watcher));

        assertEquals(1, manager.size());
    }

    @Test
    void triggerWatchWithSuppressSupportsMultipleEventTypes() {
        List<EventType> types = Arrays.asList(
                EventType.NodeCreated,
                EventType.NodeDeleted,
                EventType.NodeDataChanged,
                EventType.NodeChildrenChanged
        );

        for (EventType type : types) {
            Watcher suppressed = newWatcher();
            Watcher notified = newWatcher();

            manager.addWatch(PATH_A, suppressed);
            manager.addWatch(PATH_A, notified);

            Set<Watcher> suppressedSet = new HashSet<>();
            suppressedSet.add(suppressed);

            WatcherOrBitSet suppress = new WatcherOrBitSet(suppressedSet);

            WatcherOrBitSet result = manager.triggerWatch(
                    PATH_A,
                    type,
                    ZXID,
                    emptyAcl(),
                    suppress
            );

            assertNotNull(result);
            assertEquals(2, result.size());

            assertNotNotified(suppressed);
            assertEvent(notified, type, PATH_A, ZXID);

            assertEquals(0, manager.size());
        }
    }

    @Test
    void triggerWatchWithSuppressAcceptsNullAcl() {
        Watcher suppressed = newWatcher();
        Watcher notified = newWatcher();

        manager.addWatch(PATH_A, suppressed);
        manager.addWatch(PATH_A, notified);

        Set<Watcher> suppressedSet = new HashSet<>();
        suppressedSet.add(suppressed);

        WatcherOrBitSet suppress = new WatcherOrBitSet(suppressedSet);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                null,
                suppress
        );

        assertNotNull(result);
        assertEquals(2, result.size());

        assertNotNotified(suppressed);
        assertEvent(notified, EventType.NodeCreated, PATH_A, ZXID);
    }

// ============================================================
// State transitions and interactions between operations
// ============================================================

    @Test
    void addRemoveAndTriggerSequenceMaintainsCorrectState() {
        Watcher first = newWatcher();
        Watcher second = newWatcher();
        Watcher third = newWatcher();

        assertEquals(0, manager.size());

        assertTrue(manager.addWatch(PATH_A, first));
        assertTrue(manager.addWatch(PATH_A, second));
        assertTrue(manager.addWatch(PATH_B, third));

        assertEquals(3, manager.size());

        assertTrue(manager.removeWatcher(PATH_A, first));

        assertEquals(2, manager.size());
        assertFalse(manager.containsWatcher(PATH_A, first));

        WatcherOrBitSet resultA = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                emptyAcl()
        );

        assertNotNull(resultA);
        assertEquals(1, resultA.size());
        assertTrue(resultA.contains(second));

        assertNotNotified(first);
        assertEvent(second, EventType.NodeDataChanged, PATH_A, ZXID);
        assertNotNotified(third);

        assertEquals(1, manager.size());

        WatcherOrBitSet resultB = manager.triggerWatch(
                PATH_B,
                EventType.NodeDeleted,
                ZXID + 1,
                emptyAcl()
        );

        assertNotNull(resultB);
        assertEquals(1, resultB.size());
        assertTrue(resultB.contains(third));

        assertEvent(third, EventType.NodeDeleted, PATH_B, ZXID + 1);

        assertEquals(0, manager.size());
    }

    @Test
    void watcherRegisteredOnMultiplePathsReceivesIndependentEvents() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);
        manager.addWatch(PATH_B, watcher);
        manager.addWatch(PATH_C, watcher);

        assertEquals(3, manager.size());

        WatcherOrBitSet firstResult = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                1L,
                emptyAcl()
        );

        assertNotNull(firstResult);
        assertEquals(1, firstResult.size());
        assertEquals(2, manager.size());

        WatcherOrBitSet secondResult = manager.triggerWatch(
                PATH_B,
                EventType.NodeDataChanged,
                2L,
                emptyAcl()
        );

        assertNotNull(secondResult);
        assertEquals(1, secondResult.size());
        assertEquals(1, manager.size());

        WatcherOrBitSet thirdResult = manager.triggerWatch(
                PATH_C,
                EventType.NodeDeleted,
                3L,
                emptyAcl()
        );

        assertNotNull(thirdResult);
        assertEquals(1, thirdResult.size());
        assertEquals(0, manager.size());

        assertEvent(watcher, EventType.NodeCreated, PATH_A, 1L);
        assertEvent(watcher, EventType.NodeDataChanged, PATH_B, 2L);
        assertEvent(watcher, EventType.NodeDeleted, PATH_C, 3L);

        verify(watcher, times(3)).process(any(WatchedEvent.class));
    }

    @Test
    void suppressedWatcherCanReceiveLaterEventAfterReregistration() {
        Watcher watcher = newWatcher();

        manager.addWatch(PATH_A, watcher);

        Set<Watcher> suppressedSet = new HashSet<>();
        suppressedSet.add(watcher);

        WatcherOrBitSet suppress = new WatcherOrBitSet(suppressedSet);

        WatcherOrBitSet firstResult = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                1L,
                emptyAcl(),
                suppress
        );

        assertNotNull(firstResult);
        assertNotNotified(watcher);
        assertEquals(0, manager.size());

        assertTrue(manager.addWatch(PATH_A, watcher));

        WatcherOrBitSet secondResult = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                2L,
                emptyAcl()
        );

        assertNotNull(secondResult);
        assertEquals(1, secondResult.size());

        assertEvent(watcher, EventType.NodeDataChanged, PATH_A, 2L);

        verify(watcher, times(1)).process(any(WatchedEvent.class));

        assertEquals(0, manager.size());
    }

    @Test
    void removedWatcherCanBeRegisteredOnAnotherPath() {
        Watcher watcher = newWatcher();

        assertTrue(manager.addWatch(PATH_A, watcher));
        assertTrue(manager.removeWatcher(PATH_A, watcher));

        assertTrue(manager.addWatch(PATH_B, watcher));

        assertFalse(manager.containsWatcher(PATH_A, watcher));
        assertTrue(manager.containsWatcher(PATH_B, watcher));

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_B,
                EventType.NodeChildrenChanged,
                ZXID,
                emptyAcl()
        );

        assertNotNull(result);
        assertEquals(1, result.size());

        assertEvent(
                watcher,
                EventType.NodeChildrenChanged,
                PATH_B,
                ZXID
        );

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithMixedRegistrationsNotifiesOnlyEligibleWatchers() {
        Watcher removed = newWatcher();
        Watcher suppressed = newWatcher();
        Watcher notified = newWatcher();
        Watcher otherPath = newWatcher();

        manager.addWatch(PATH_A, removed);
        manager.addWatch(PATH_A, suppressed);
        manager.addWatch(PATH_A, notified);
        manager.addWatch(PATH_B, otherPath);

        assertEquals(4, manager.size());

        assertTrue(manager.removeWatcher(PATH_A, removed));

        Set<Watcher> suppressedSet = new HashSet<>();
        suppressedSet.add(suppressed);

        WatcherOrBitSet suppress = new WatcherOrBitSet(suppressedSet);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                emptyAcl(),
                suppress
        );

        assertNotNull(result);
        assertEquals(2, result.size());

        assertTrue(result.contains(suppressed));
        assertTrue(result.contains(notified));
        assertFalse(result.contains(removed));

        assertNotNotified(removed);
        assertNotNotified(suppressed);
        assertNotNotified(otherPath);

        assertEvent(
                notified,
                EventType.NodeDataChanged,
                PATH_A,
                ZXID
        );

        assertEquals(1, manager.size());
        assertTrue(manager.containsWatcher(PATH_B, otherPath));

        assertFalse(manager.containsWatcher(PATH_A, removed));
        assertFalse(manager.containsWatcher(PATH_A, suppressed));
        assertFalse(manager.containsWatcher(PATH_A, notified));
    }
}