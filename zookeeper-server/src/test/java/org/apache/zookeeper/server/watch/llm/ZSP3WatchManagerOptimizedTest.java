package org.apache.zookeeper.server.watch.llm;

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

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class ZSP3WatchManagerOptimizedTest {

    private WatchManagerOptimized manager;

    private static final String PATH_A = "/zsp3/a";
    private static final String PATH_B = "/zsp3/b";
    private static final String PATH_C = "/zsp3/c";

    private static final long ZXID_ZERO = 0L;
    private static final long ZXID_ONE = 1L;
    private static final long ZXID_MAX = Long.MAX_VALUE;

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
            EventType expectedType,
            String expectedPath,
            long expectedZxid) {

        ArgumentCaptor<WatchedEvent> captor =
                ArgumentCaptor.forClass(WatchedEvent.class);

        verify(watcher, times(1)).process(captor.capture());

        WatchedEvent event = captor.getValue();

        assertAll(
                () -> assertEquals(expectedType, event.getType()),
                () -> assertEquals(KeeperState.SyncConnected, event.getState()),
                () -> assertEquals(expectedPath, event.getPath()),
                () -> assertEquals(expectedZxid, event.getZxid())
        );
    }

    private void assertTriggeredWatchers(
            WatcherOrBitSet result,
            Watcher... expectedWatchers) {

        assertNotNull(result);

        assertEquals(
                expectedWatchers.length,
                result.size(),
                "Il numero di watcher restituiti non corrisponde"
        );

        for (Watcher watcher : expectedWatchers) {
            assertTrue(
                    result.contains(watcher),
                    "Il risultato deve contenere il watcher atteso"
            );
        }
    }

// ============================================================
// COSTRUTTORE
// ============================================================

    @Test
    void constructorShouldInitializeEmptyManager() {
        WatchManagerOptimized freshManager =
                new WatchManagerOptimized();

        try {
            Watcher watcher = newWatcher();

            assertAll(
                    () -> assertEquals(0, freshManager.size()),
                    () -> assertFalse(
                            freshManager.containsWatcher(PATH_A, watcher)
                    ),
                    () -> assertFalse(
                            freshManager.removeWatcher(PATH_A, watcher)
                    ),
                    () -> assertNull(
                            freshManager.triggerWatch(
                                    PATH_A,
                                    EventType.NodeCreated,
                                    ZXID_ZERO,
                                    emptyAcl()
                            )
                    )
            );
        } finally {
            freshManager.shutdown();
        }
    }

// ============================================================
// addWatch(String path, Watcher watcher)
// ============================================================

    @Test
    void addWatchShouldRegisterNewWatcherOnEmptyPath() {
        Watcher watcher = newWatcher();

        boolean added = manager.addWatch(PATH_A, watcher);

        assertAll(
                () -> assertTrue(added),
                () -> assertTrue(manager.containsWatcher(PATH_A, watcher)),
                () -> assertEquals(1, manager.size())
        );
    }

    @Test
    void addWatchShouldRejectDuplicateRegistration() {
        Watcher watcher = newWatcher();

        assertTrue(manager.addWatch(PATH_A, watcher));

        boolean addedAgain = manager.addWatch(PATH_A, watcher);

        assertAll(
                () -> assertFalse(addedAgain),
                () -> assertEquals(1, manager.size()),
                () -> assertTrue(manager.containsWatcher(PATH_A, watcher))
        );
    }

    @Test
    void addWatchShouldAllowDifferentWatchersOnSamePath() {
        Watcher first = newWatcher();
        Watcher second = newWatcher();

        assertTrue(manager.addWatch(PATH_A, first));
        assertTrue(manager.addWatch(PATH_A, second));

        assertAll(
                () -> assertEquals(2, manager.size()),
                () -> assertTrue(manager.containsWatcher(PATH_A, first)),
                () -> assertTrue(manager.containsWatcher(PATH_A, second))
        );
    }

    @Test
    void addWatchShouldAllowSameWatcherOnDifferentPaths() {
        Watcher watcher = newWatcher();

        assertTrue(manager.addWatch(PATH_A, watcher));
        assertTrue(manager.addWatch(PATH_B, watcher));

        assertAll(
                () -> assertEquals(2, manager.size()),
                () -> assertTrue(manager.containsWatcher(PATH_A, watcher)),
                () -> assertTrue(manager.containsWatcher(PATH_B, watcher))
        );
    }

    @Test
    void addWatchShouldAcceptEmptyPath() {
        Watcher watcher = newWatcher();

        assertTrue(manager.addWatch("", watcher));

        assertAll(
                () -> assertEquals(1, manager.size()),
                () -> assertTrue(manager.containsWatcher("", watcher))
        );

        WatcherOrBitSet result = manager.triggerWatch(
                "",
                EventType.NodeCreated,
                ZXID_ONE,
                emptyAcl()
        );

        assertTriggeredWatchers(result, watcher);
        assertEvent(watcher, EventType.NodeCreated, "", ZXID_ONE);

        assertEquals(0, manager.size());
    }

    @Test
    void addWatchShouldRejectStaleServerConnection() {
        ServerCnxn staleWatcher = mock(ServerCnxn.class);

        when(staleWatcher.isStale()).thenReturn(true);

        boolean added = manager.addWatch(PATH_A, staleWatcher);

        assertAll(
                () -> assertFalse(added),
                () -> assertFalse(
                        manager.containsWatcher(PATH_A, staleWatcher)
                ),
                () -> assertEquals(0, manager.size())
        );

        verify(staleWatcher, never()).process(any(WatchedEvent.class));
    }

    @Test
    void addWatchShouldAllowActiveServerConnection() {
        ServerCnxn activeWatcher = mock(ServerCnxn.class);

        when(activeWatcher.isStale()).thenReturn(false);

        assertTrue(manager.addWatch(PATH_A, activeWatcher));

        assertAll(
                () -> assertEquals(1, manager.size()),
                () -> assertTrue(
                        manager.containsWatcher(PATH_A, activeWatcher)
                )
        );
    }

// ============================================================
// containsWatcher(String path, Watcher watcher)
// ============================================================

    @Test
    void containsWatcherShouldReturnFalseForUnknownPath() {
        Watcher watcher = newWatcher();

        assertFalse(manager.containsWatcher(PATH_A, watcher));
        assertEquals(0, manager.size());
    }

    @Test
    void containsWatcherShouldReturnFalseForUnknownWatcher() {
        Watcher registered = newWatcher();
        Watcher unknown = newWatcher();

        assertTrue(manager.addWatch(PATH_A, registered));

        assertAll(
                () -> assertTrue(
                        manager.containsWatcher(PATH_A, registered)
                ),
                () -> assertFalse(
                        manager.containsWatcher(PATH_A, unknown)
                ),
                () -> assertEquals(1, manager.size())
        );
    }

    @Test
    void containsWatcherShouldDistinguishPathsAndWatchers() {
        Watcher first = newWatcher();
        Watcher second = newWatcher();

        assertTrue(manager.addWatch(PATH_A, first));
        assertTrue(manager.addWatch(PATH_B, second));

        assertAll(
                () -> assertTrue(manager.containsWatcher(PATH_A, first)),
                () -> assertTrue(manager.containsWatcher(PATH_B, second)),
                () -> assertFalse(manager.containsWatcher(PATH_A, second)),
                () -> assertFalse(manager.containsWatcher(PATH_B, first)),
                () -> assertFalse(manager.containsWatcher(PATH_C, first)),
                () -> assertEquals(2, manager.size())
        );
    }

    @Test
    void containsWatcherShouldReflectRegistrationAndRemoval() {
        Watcher watcher = newWatcher();

        assertFalse(manager.containsWatcher(PATH_A, watcher));

        assertTrue(manager.addWatch(PATH_A, watcher));
        assertTrue(manager.containsWatcher(PATH_A, watcher));

        assertTrue(manager.removeWatcher(PATH_A, watcher));

        assertAll(
                () -> assertFalse(manager.containsWatcher(PATH_A, watcher)),
                () -> assertEquals(0, manager.size())
        );
    }

// ============================================================
// removeWatcher(String path, Watcher watcher)
// ============================================================

    @Test
    void removeWatcherByPathShouldReturnFalseForUnknownPath() {
        Watcher watcher = newWatcher();

        assertFalse(manager.removeWatcher(PATH_A, watcher));
        assertEquals(0, manager.size());
    }

    @Test
    void removeWatcherByPathShouldReturnFalseForUnknownWatcher() {
        Watcher registered = newWatcher();
        Watcher unknown = newWatcher();

        assertTrue(manager.addWatch(PATH_A, registered));

        boolean removed = manager.removeWatcher(PATH_A, unknown);

        assertAll(
                () -> assertFalse(removed),
                () -> assertTrue(
                        manager.containsWatcher(PATH_A, registered)
                ),
                () -> assertEquals(1, manager.size())
        );
    }

    @Test
    void removeWatcherByPathShouldRemoveExistingRegistration() {
        Watcher watcher = newWatcher();

        assertTrue(manager.addWatch(PATH_A, watcher));

        boolean removed = manager.removeWatcher(PATH_A, watcher);

        assertAll(
                () -> assertTrue(removed),
                () -> assertFalse(manager.containsWatcher(PATH_A, watcher)),
                () -> assertEquals(0, manager.size())
        );
    }

    @Test
    void removeWatcherByPathShouldReturnFalseWhenRepeated() {
        Watcher watcher = newWatcher();

        assertTrue(manager.addWatch(PATH_A, watcher));
        assertTrue(manager.removeWatcher(PATH_A, watcher));

        assertFalse(manager.removeWatcher(PATH_A, watcher));

        assertAll(
                () -> assertEquals(0, manager.size()),
                () -> assertFalse(manager.containsWatcher(PATH_A, watcher))
        );
    }

    @Test
    void removeWatcherByPathShouldPreserveOtherWatchers() {
        Watcher first = newWatcher();
        Watcher second = newWatcher();

        assertTrue(manager.addWatch(PATH_A, first));
        assertTrue(manager.addWatch(PATH_A, second));

        assertTrue(manager.removeWatcher(PATH_A, first));

        assertAll(
                () -> assertFalse(manager.containsWatcher(PATH_A, first)),
                () -> assertTrue(manager.containsWatcher(PATH_A, second)),
                () -> assertEquals(1, manager.size())
        );

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID_ONE,
                emptyAcl()
        );

        assertTriggeredWatchers(result, second);

        verify(first, never()).process(any(WatchedEvent.class));

        assertEvent(
                second,
                EventType.NodeDataChanged,
                PATH_A,
                ZXID_ONE
        );
    }

    @Test
    void removeWatcherByPathShouldPreserveSameWatcherOnOtherPath() {
        Watcher watcher = newWatcher();

        assertTrue(manager.addWatch(PATH_A, watcher));
        assertTrue(manager.addWatch(PATH_B, watcher));

        assertTrue(manager.removeWatcher(PATH_A, watcher));

        assertAll(
                () -> assertFalse(manager.containsWatcher(PATH_A, watcher)),
                () -> assertTrue(manager.containsWatcher(PATH_B, watcher)),
                () -> assertEquals(1, manager.size())
        );

        assertNull(
                manager.triggerWatch(
                        PATH_A,
                        EventType.NodeDeleted,
                        ZXID_ONE,
                        emptyAcl()
                )
        );

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_B,
                EventType.NodeDeleted,
                ZXID_ONE,
                emptyAcl()
        );

        assertTriggeredWatchers(result, watcher);

        assertEvent(
                watcher,
                EventType.NodeDeleted,
                PATH_B,
                ZXID_ONE
        );
    }

    @Test
    void removeWatcherByPathShouldAllowSubsequentRegistration() {
        Watcher watcher = newWatcher();

        assertTrue(manager.addWatch(PATH_A, watcher));
        assertTrue(manager.removeWatcher(PATH_A, watcher));

        assertTrue(manager.addWatch(PATH_A, watcher));

        assertAll(
                () -> assertTrue(manager.containsWatcher(PATH_A, watcher)),
                () -> assertEquals(1, manager.size())
        );

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID_ONE,
                emptyAcl()
        );

        assertTriggeredWatchers(result, watcher);

        assertEvent(
                watcher,
                EventType.NodeCreated,
                PATH_A,
                ZXID_ONE
        );
    }

// ============================================================
// removeWatcher(Watcher watcher)
// ============================================================

    @Test
    void removeWatcherByWatcherShouldAcceptUnknownWatcher() {
        Watcher unknown = newWatcher();
        Watcher registered = newWatcher();

        assertTrue(manager.addWatch(PATH_A, registered));

        assertDoesNotThrow(() -> manager.removeWatcher(unknown));

        assertAll(
                () -> assertEquals(1, manager.size()),
                () -> assertTrue(
                        manager.containsWatcher(PATH_A, registered)
                )
        );

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID_ONE,
                emptyAcl()
        );

        assertTriggeredWatchers(result, registered);

        assertEvent(
                registered,
                EventType.NodeCreated,
                PATH_A,
                ZXID_ONE
        );

        verify(unknown, never()).process(any(WatchedEvent.class));
    }

    @Test
    void removeWatcherByWatcherShouldScheduleTrackedWatcherCleanup() {
        ServerCnxn connection = mock(ServerCnxn.class);
        Watcher other = newWatcher();

        when(connection.isStale()).thenReturn(false);

        assertTrue(manager.addWatch(PATH_A, connection));
        assertTrue(manager.addWatch(PATH_B, connection));
        assertTrue(manager.addWatch(PATH_C, other));

        when(connection.isStale()).thenReturn(true);

        assertDoesNotThrow(() -> manager.removeWatcher(connection));

        assertFalse(
                manager.addWatch("/zsp3/new", connection),
                "Una connessione stale non deve accettare nuove registrazioni"
        );

        assertTrue(
                manager.containsWatcher(PATH_C, other),
                "La rimozione di una connessione non deve alterare altri watcher"
        );

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_C,
                EventType.NodeCreated,
                ZXID_ONE,
                emptyAcl()
        );

        assertTriggeredWatchers(result, other);

        assertEvent(
                other,
                EventType.NodeCreated,
                PATH_C,
                ZXID_ONE
        );
    }

    @Test
    void removeWatcherByWatcherShouldNotDeliverEventsToStaleConnection() {
        ServerCnxn connection = mock(ServerCnxn.class);
        Watcher active = newWatcher();

        when(connection.isStale()).thenReturn(false);

        assertTrue(manager.addWatch(PATH_A, connection));
        assertTrue(manager.addWatch(PATH_A, active));

        when(connection.isStale()).thenReturn(true);

        manager.removeWatcher(connection);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID_ONE,
                emptyAcl()
        );

        assertNotNull(result);

        verify(connection, never()).process(any(WatchedEvent.class));

        assertEvent(
                active,
                EventType.NodeDataChanged,
                PATH_A,
                ZXID_ONE
        );

        assertAll(
                () -> assertEquals(0, manager.size()),
                () -> assertFalse(manager.containsWatcher(PATH_A, active))
        );
    }

// ============================================================
// triggerWatch(String, EventType, long, List<ACL>)
// ============================================================

    @Test
    void triggerWatchWithoutSuppressShouldReturnNullForUnknownPath() {
        Watcher watcher = newWatcher();

        assertTrue(manager.addWatch(PATH_B, watcher));

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID_ONE,
                emptyAcl()
        );

        assertAll(
                () -> assertNull(result),
                () -> assertEquals(1, manager.size()),
                () -> assertTrue(manager.containsWatcher(PATH_B, watcher))
        );

        verify(watcher, never()).process(any(WatchedEvent.class));
    }

    @Test
    void triggerWatchWithoutSuppressShouldNotifySingleWatcher() {
        Watcher watcher = newWatcher();

        assertTrue(manager.addWatch(PATH_A, watcher));

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID_ONE,
                emptyAcl()
        );

        assertTriggeredWatchers(result, watcher);

        assertEvent(
                watcher,
                EventType.NodeCreated,
                PATH_A,
                ZXID_ONE
        );

        assertAll(
                () -> assertEquals(0, manager.size()),
                () -> assertFalse(manager.containsWatcher(PATH_A, watcher))
        );
    }

    @Test
    void triggerWatchWithoutSuppressShouldNotifyMultipleWatchers() {
        Watcher first = newWatcher();
        Watcher second = newWatcher();
        Watcher third = newWatcher();

        assertTrue(manager.addWatch(PATH_A, first));
        assertTrue(manager.addWatch(PATH_A, second));
        assertTrue(manager.addWatch(PATH_A, third));

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID_ONE,
                emptyAcl()
        );

        assertTriggeredWatchers(result, first, second, third);

        assertEvent(
                first,
                EventType.NodeDataChanged,
                PATH_A,
                ZXID_ONE
        );

        assertEvent(
                second,
                EventType.NodeDataChanged,
                PATH_A,
                ZXID_ONE
        );

        assertEvent(
                third,
                EventType.NodeDataChanged,
                PATH_A,
                ZXID_ONE
        );

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithoutSuppressShouldConsumeRegistration() {
        Watcher watcher = newWatcher();

        assertTrue(manager.addWatch(PATH_A, watcher));

        WatcherOrBitSet firstResult = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID_ONE,
                emptyAcl()
        );

        WatcherOrBitSet secondResult = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID_ONE,
                emptyAcl()
        );

        assertAll(
                () -> assertTriggeredWatchers(firstResult, watcher),
                () -> assertNull(secondResult),
                () -> assertEquals(0, manager.size())
        );

        verify(watcher, times(1)).process(any(WatchedEvent.class));

        assertEvent(
                watcher,
                EventType.NodeCreated,
                PATH_A,
                ZXID_ONE
        );
    }

    @Test
    void triggerWatchWithoutSuppressShouldPreserveOtherPaths() {
        Watcher first = newWatcher();
        Watcher second = newWatcher();

        assertTrue(manager.addWatch(PATH_A, first));
        assertTrue(manager.addWatch(PATH_B, second));

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDeleted,
                ZXID_ONE,
                emptyAcl()
        );

        assertTriggeredWatchers(result, first);

        assertAll(
                () -> assertEquals(1, manager.size()),
                () -> assertFalse(manager.containsWatcher(PATH_A, first)),
                () -> assertTrue(manager.containsWatcher(PATH_B, second))
        );

        verify(second, never()).process(any(WatchedEvent.class));

        assertEvent(
                first,
                EventType.NodeDeleted,
                PATH_A,
                ZXID_ONE
        );
    }

    @Test
    void triggerWatchWithoutSuppressShouldSupportAllRelevantEventTypes() {
        List<EventType> eventTypes = Arrays.asList(
                EventType.NodeCreated,
                EventType.NodeDeleted,
                EventType.NodeDataChanged,
                EventType.NodeChildrenChanged,
                EventType.None
        );

        long zxid = ZXID_ONE;

        for (EventType type : eventTypes) {
            Watcher watcher = newWatcher();

            assertTrue(manager.addWatch(PATH_A, watcher));

            WatcherOrBitSet result = manager.triggerWatch(
                    PATH_A,
                    type,
                    zxid,
                    emptyAcl()
            );

            assertTriggeredWatchers(result, watcher);

            assertEvent(watcher, type, PATH_A, zxid);

            assertEquals(
                    0,
                    manager.size(),
                    "Il trigger deve consumare la registrazione per " + type
            );

            zxid++;
        }
    }

    @Test
    void triggerWatchWithoutSuppressShouldPreserveBoundaryZxidValues() {
        List<Long> zxids = Arrays.asList(
                ZXID_ZERO,
                ZXID_ONE,
                ZXID_MAX
        );

        for (long zxid : zxids) {
            Watcher watcher = newWatcher();

            assertTrue(manager.addWatch(PATH_A, watcher));

            WatcherOrBitSet result = manager.triggerWatch(
                    PATH_A,
                    EventType.NodeDataChanged,
                    zxid,
                    emptyAcl()
            );

            assertTriggeredWatchers(result, watcher);

            assertEvent(
                    watcher,
                    EventType.NodeDataChanged,
                    PATH_A,
                    zxid
            );

            assertEquals(0, manager.size());
        }
    }

    @Test
    void triggerWatchWithoutSuppressShouldAcceptNullAcl() {
        Watcher watcher = newWatcher();

        assertTrue(manager.addWatch(PATH_A, watcher));

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID_ONE,
                null
        );

        assertTriggeredWatchers(result, watcher);

        assertEvent(
                watcher,
                EventType.NodeCreated,
                PATH_A,
                ZXID_ONE
        );

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithoutSuppressShouldAllowReRegistrationAfterTrigger() {
        Watcher watcher = newWatcher();

        assertTrue(manager.addWatch(PATH_A, watcher));

        WatcherOrBitSet firstResult = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID_ONE,
                emptyAcl()
        );

        assertTriggeredWatchers(firstResult, watcher);

        assertTrue(manager.addWatch(PATH_A, watcher));

        WatcherOrBitSet secondResult = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID_MAX,
                emptyAcl()
        );

        assertTriggeredWatchers(secondResult, watcher);

        ArgumentCaptor<WatchedEvent> captor =
                ArgumentCaptor.forClass(WatchedEvent.class);

        verify(watcher, times(2)).process(captor.capture());

        List<WatchedEvent> events = captor.getAllValues();

        assertEquals(2, events.size());

        WatchedEvent firstEvent = events.get(0);
        WatchedEvent secondEvent = events.get(1);

        assertAll(
                () -> assertEquals(
                        EventType.NodeCreated,
                        firstEvent.getType()
                ),
                () -> assertEquals(PATH_A, firstEvent.getPath()),
                () -> assertEquals(ZXID_ONE, firstEvent.getZxid()),
                () -> assertEquals(
                        KeeperState.SyncConnected,
                        firstEvent.getState()
                ),
                () -> assertEquals(
                        EventType.NodeDataChanged,
                        secondEvent.getType()
                ),
                () -> assertEquals(PATH_A, secondEvent.getPath()),
                () -> assertEquals(ZXID_MAX, secondEvent.getZxid()),
                () -> assertEquals(
                        KeeperState.SyncConnected,
                        secondEvent.getState()
                ),
                () -> assertEquals(0, manager.size())
        );
    }

// ============================================================
// triggerWatch(String, EventType, long, List<ACL>,
//              WatcherOrBitSet)
// ============================================================

    @Test
    void triggerWatchWithSuppressShouldReturnNullForUnknownPath() {
        Watcher watcher = newWatcher();

        assertTrue(manager.addWatch(PATH_B, watcher));

        WatcherOrBitSet suppress = manager.triggerWatch(
                PATH_B,
                EventType.NodeCreated,
                ZXID_ONE,
                emptyAcl()
        );

        assertTriggeredWatchers(suppress, watcher);

        reset(watcher);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDeleted,
                ZXID_ONE,
                emptyAcl(),
                suppress
        );

        assertAll(
                () -> assertNull(result),
                () -> assertEquals(0, manager.size())
        );

        verify(watcher, never()).process(any(WatchedEvent.class));
    }

    @Test
    void triggerWatchWithNullSuppressShouldNotifyAllWatchers() {
        Watcher first = newWatcher();
        Watcher second = newWatcher();

        assertTrue(manager.addWatch(PATH_A, first));
        assertTrue(manager.addWatch(PATH_A, second));

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID_ONE,
                emptyAcl(),
                null
        );

        assertTriggeredWatchers(result, first, second);

        assertEvent(
                first,
                EventType.NodeCreated,
                PATH_A,
                ZXID_ONE
        );

        assertEvent(
                second,
                EventType.NodeCreated,
                PATH_A,
                ZXID_ONE
        );

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressShouldSkipSelectedWatcher() {
        Watcher suppressed = newWatcher();
        Watcher active = newWatcher();

        assertTrue(manager.addWatch(PATH_A, suppressed));

        WatcherOrBitSet suppress = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID_ONE,
                emptyAcl()
        );

        assertTriggeredWatchers(suppress, suppressed);

        reset(suppressed);

        assertTrue(manager.addWatch(PATH_B, suppressed));
        assertTrue(manager.addWatch(PATH_B, active));

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_B,
                EventType.NodeDataChanged,
                ZXID_MAX,
                emptyAcl(),
                suppress
        );

        assertTriggeredWatchers(result, suppressed, active);

        verify(suppressed, never()).process(any(WatchedEvent.class));

        assertEvent(
                active,
                EventType.NodeDataChanged,
                PATH_B,
                ZXID_MAX
        );

        assertAll(
                () -> assertEquals(0, manager.size()),
                () -> assertFalse(manager.containsWatcher(PATH_B, suppressed)),
                () -> assertFalse(manager.containsWatcher(PATH_B, active))
        );
    }

    @Test
    void triggerWatchWithSuppressShouldSkipAllSelectedWatchers() {
        Watcher first = newWatcher();
        Watcher second = newWatcher();

        assertTrue(manager.addWatch(PATH_A, first));
        assertTrue(manager.addWatch(PATH_A, second));

        WatcherOrBitSet suppress = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID_ONE,
                emptyAcl()
        );

        assertTriggeredWatchers(suppress, first, second);

        reset(first, second);

        assertTrue(manager.addWatch(PATH_B, first));
        assertTrue(manager.addWatch(PATH_B, second));

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_B,
                EventType.NodeDeleted,
                ZXID_MAX,
                emptyAcl(),
                suppress
        );

        assertTriggeredWatchers(result, first, second);

        verify(first, never()).process(any(WatchedEvent.class));
        verify(second, never()).process(any(WatchedEvent.class));

        assertAll(
                () -> assertEquals(0, manager.size()),
                () -> assertFalse(manager.containsWatcher(PATH_B, first)),
                () -> assertFalse(manager.containsWatcher(PATH_B, second))
        );
    }

    @Test
    void triggerWatchWithSuppressShouldNotAffectUnrelatedWatchers() {
        Watcher suppressed = newWatcher();
        Watcher firstActive = newWatcher();
        Watcher secondActive = newWatcher();

        assertTrue(manager.addWatch(PATH_A, suppressed));

        WatcherOrBitSet suppress = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID_ONE,
                emptyAcl()
        );

        assertTriggeredWatchers(suppress, suppressed);

        reset(suppressed);

        assertTrue(manager.addWatch(PATH_B, suppressed));
        assertTrue(manager.addWatch(PATH_B, firstActive));
        assertTrue(manager.addWatch(PATH_B, secondActive));

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_B,
                EventType.NodeChildrenChanged,
                ZXID_MAX,
                emptyAcl(),
                suppress
        );

        assertTriggeredWatchers(
                result,
                suppressed,
                firstActive,
                secondActive
        );

        verify(suppressed, never()).process(any(WatchedEvent.class));

        assertEvent(
                firstActive,
                EventType.NodeChildrenChanged,
                PATH_B,
                ZXID_MAX
        );

        assertEvent(
                secondActive,
                EventType.NodeChildrenChanged,
                PATH_B,
                ZXID_MAX
        );

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressShouldIgnoreUnrelatedSuppression() {
        Watcher unrelated = newWatcher();
        Watcher target = newWatcher();

        assertTrue(manager.addWatch(PATH_A, unrelated));

        WatcherOrBitSet suppress = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID_ONE,
                emptyAcl()
        );

        assertTriggeredWatchers(suppress, unrelated);

        assertTrue(manager.addWatch(PATH_B, target));

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_B,
                EventType.NodeDataChanged,
                ZXID_MAX,
                emptyAcl(),
                suppress
        );

        assertTriggeredWatchers(result, target);

        assertEvent(
                target,
                EventType.NodeDataChanged,
                PATH_B,
                ZXID_MAX
        );

        verify(unrelated, times(1)).process(any(WatchedEvent.class));

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressShouldAcceptNullAcl() {
        Watcher suppressed = newWatcher();
        Watcher active = newWatcher();

        assertTrue(manager.addWatch(PATH_A, suppressed));

        WatcherOrBitSet suppress = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID_ONE,
                emptyAcl()
        );

        assertTriggeredWatchers(suppress, suppressed);

        reset(suppressed);

        assertTrue(manager.addWatch(PATH_B, suppressed));
        assertTrue(manager.addWatch(PATH_B, active));

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_B,
                EventType.NodeDeleted,
                ZXID_MAX,
                null,
                suppress
        );

        assertTriggeredWatchers(result, suppressed, active);

        verify(suppressed, never()).process(any(WatchedEvent.class));

        assertEvent(
                active,
                EventType.NodeDeleted,
                PATH_B,
                ZXID_MAX
        );

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressShouldConsumeSuppressedRegistrations() {
        Watcher suppressed = newWatcher();

        assertTrue(manager.addWatch(PATH_A, suppressed));

        WatcherOrBitSet suppress = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID_ONE,
                emptyAcl()
        );

        assertTriggeredWatchers(suppress, suppressed);

        reset(suppressed);

        assertTrue(manager.addWatch(PATH_B, suppressed));

        WatcherOrBitSet firstResult = manager.triggerWatch(
                PATH_B,
                EventType.NodeDataChanged,
                ZXID_ONE,
                emptyAcl(),
                suppress
        );

        WatcherOrBitSet secondResult = manager.triggerWatch(
                PATH_B,
                EventType.NodeDeleted,
                ZXID_MAX,
                emptyAcl(),
                null
        );

        assertTriggeredWatchers(firstResult, suppressed);

        assertAll(
                () -> assertNull(secondResult),
                () -> assertEquals(0, manager.size()),
                () -> assertFalse(
                        manager.containsWatcher(PATH_B, suppressed)
                )
        );

        verify(suppressed, never()).process(any(WatchedEvent.class));
    }

// ============================================================
// SEQUENZE DI STATO E INTERAZIONI TRA OPERAZIONI
// ============================================================

    @Test
    void managerShouldSupportCompleteWatcherLifecycle() {
        Watcher first = newWatcher();
        Watcher second = newWatcher();

        assertEquals(0, manager.size());

        assertTrue(manager.addWatch(PATH_A, first));
        assertEquals(1, manager.size());

        assertFalse(manager.addWatch(PATH_A, first));
        assertEquals(1, manager.size());

        assertTrue(manager.addWatch(PATH_A, second));
        assertEquals(2, manager.size());

        assertTrue(manager.addWatch(PATH_B, first));
        assertEquals(3, manager.size());

        assertTrue(manager.removeWatcher(PATH_A, first));
        assertEquals(2, manager.size());

        assertFalse(manager.containsWatcher(PATH_A, first));
        assertTrue(manager.containsWatcher(PATH_A, second));
        assertTrue(manager.containsWatcher(PATH_B, first));

        WatcherOrBitSet firstResult = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID_ONE,
                emptyAcl()
        );

        assertTriggeredWatchers(firstResult, second);
        assertEquals(1, manager.size());

        WatcherOrBitSet secondResult = manager.triggerWatch(
                PATH_B,
                EventType.NodeDeleted,
                ZXID_MAX,
                emptyAcl()
        );

        assertTriggeredWatchers(secondResult, first);

        assertAll(
                () -> assertEquals(0, manager.size()),
                () -> assertFalse(manager.containsWatcher(PATH_A, first)),
                () -> assertFalse(manager.containsWatcher(PATH_A, second)),
                () -> assertFalse(manager.containsWatcher(PATH_B, first))
        );

        assertEvent(
                first,
                EventType.NodeDeleted,
                PATH_B,
                ZXID_MAX
        );

        assertEvent(
                second,
                EventType.NodeDataChanged,
                PATH_A,
                ZXID_ONE
        );
    }

    @Test
    void managerShouldKeepIndependentPathsConsistent() {
        Watcher first = newWatcher();
        Watcher second = newWatcher();
        Watcher third = newWatcher();

        assertTrue(manager.addWatch(PATH_A, first));
        assertTrue(manager.addWatch(PATH_A, second));
        assertTrue(manager.addWatch(PATH_B, second));
        assertTrue(manager.addWatch(PATH_C, third));

        assertEquals(4, manager.size());

        assertTrue(manager.removeWatcher(PATH_A, first));

        assertEquals(3, manager.size());

        WatcherOrBitSet resultA = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID_ONE,
                emptyAcl()
        );

        assertTriggeredWatchers(resultA, second);
        assertEquals(2, manager.size());

        WatcherOrBitSet resultB = manager.triggerWatch(
                PATH_B,
                EventType.NodeDataChanged,
                ZXID_MAX,
                emptyAcl()
        );

        assertTriggeredWatchers(resultB, second);
        assertEquals(1, manager.size());

        assertTrue(manager.containsWatcher(PATH_C, third));

        WatcherOrBitSet resultC = manager.triggerWatch(
                PATH_C,
                EventType.NodeDeleted,
                ZXID_ZERO,
                emptyAcl()
        );

        assertTriggeredWatchers(resultC, third);

        assertEquals(0, manager.size());

        verify(first, never()).process(any(WatchedEvent.class));

        ArgumentCaptor<WatchedEvent> secondCaptor =
                ArgumentCaptor.forClass(WatchedEvent.class);

        verify(second, times(2)).process(secondCaptor.capture());

        List<WatchedEvent> secondEvents = secondCaptor.getAllValues();

        assertAll(
                () -> assertEquals(
                        EventType.NodeCreated,
                        secondEvents.get(0).getType()
                ),
                () -> assertEquals(
                        PATH_A,
                        secondEvents.get(0).getPath()
                ),
                () -> assertEquals(
                        EventType.NodeDataChanged,
                        secondEvents.get(1).getType()
                ),
                () -> assertEquals(
                        PATH_B,
                        secondEvents.get(1).getPath()
                )
        );

        assertEvent(
                third,
                EventType.NodeDeleted,
                PATH_C,
                ZXID_ZERO
        );
    }

    @Test
    void managerShouldHandleRepeatedAddRemoveAndTriggerCycles() {
        Watcher watcher = newWatcher();

        for (int cycle = 0; cycle < 3; cycle++) {
            assertTrue(manager.addWatch(PATH_A, watcher));

            assertTrue(manager.containsWatcher(PATH_A, watcher));
            assertEquals(1, manager.size());

            assertFalse(manager.addWatch(PATH_A, watcher));

            assertEquals(1, manager.size());

            if (cycle == 1) {
                assertTrue(manager.removeWatcher(PATH_A, watcher));

                assertEquals(0, manager.size());

                assertFalse(manager.containsWatcher(PATH_A, watcher));

                assertNull(
                        manager.triggerWatch(
                                PATH_A,
                                EventType.NodeCreated,
                                cycle,
                                emptyAcl()
                        )
                );
            } else {
                WatcherOrBitSet result = manager.triggerWatch(
                        PATH_A,
                        EventType.NodeCreated,
                        cycle,
                        emptyAcl()
                );

                assertTriggeredWatchers(result, watcher);

                assertEquals(0, manager.size());

                assertFalse(manager.containsWatcher(PATH_A, watcher));
            }
        }

        ArgumentCaptor<WatchedEvent> captor =
                ArgumentCaptor.forClass(WatchedEvent.class);

        verify(watcher, times(2)).process(captor.capture());

        List<WatchedEvent> events = captor.getAllValues();

        assertEquals(2, events.size());

        assertAll(
                () -> assertEquals(0L, events.get(0).getZxid()),
                () -> assertEquals(2L, events.get(1).getZxid()),
                () -> assertEquals(
                        EventType.NodeCreated,
                        events.get(0).getType()
                ),
                () -> assertEquals(
                        EventType.NodeCreated,
                        events.get(1).getType()
                ),
                () -> assertEquals(PATH_A, events.get(0).getPath()),
                () -> assertEquals(PATH_A, events.get(1).getPath()),
                () -> assertEquals(
                        KeeperState.SyncConnected,
                        events.get(0).getState()
                ),
                () -> assertEquals(
                        KeeperState.SyncConnected,
                        events.get(1).getState()
                ),
                () -> assertEquals(0, manager.size())
        );
    }
}