package org.apache.zookeeper.server.watch.llm;

import java.util.ArrayList;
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

class ZSP4WatchManagerOptimizedTest {

    private WatchManagerOptimized manager;

    private static final String PATH_A = "/test/a";
    private static final String PATH_B = "/test/b";
    private static final String PATH_C = "/test/c";
    private static final String MISSING_PATH = "/test/missing";

    private static final long ZXID = 123L;

    private static final List<ACL> EMPTY_ACL = Collections.emptyList();

    private static class RecordingWatcher implements Watcher {

        private final List<WatchedEvent> events = new ArrayList<>();

        @Override
        public void process(WatchedEvent event) {
            events.add(event);
        }

        int eventCount() {
            return events.size();
        }

        WatchedEvent eventAt(int index) {
            return events.get(index);
        }
    }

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

    private void assertEvent(
            RecordingWatcher watcher,
            int index,
            String expectedPath,
            EventType expectedType,

            long expectedZxid) {

        WatchedEvent event = watcher.eventAt(index);

        assertEquals(expectedPath, event.getPath());
        assertEquals(expectedType, event.getType());
        assertEquals(KeeperState.SyncConnected, event.getState());
        assertEquals(expectedZxid, event.getZxid());
    }

    private void assertWatchPresent(String path, Watcher watcher) {
        assertTrue(manager.containsWatcher(path, watcher));
    }

    private void assertWatchAbsent(String path, Watcher watcher) {
        assertFalse(manager.containsWatcher(path, watcher));
    }

    @Test
    void constructorCreatesEmptyManager() {
        assertEquals(0, manager.size());
        assertFalse(manager.containsWatcher(PATH_A, new RecordingWatcher()));
        assertNull(manager.triggerWatch(
                PATH_A, EventType.NodeCreated, ZXID, EMPTY_ACL));

    }

    @Test
    void constructorCreatesIndependentInstances() {
        WatchManagerOptimized anotherManager = new WatchManagerOptimized();

        try {
            RecordingWatcher watcher = new RecordingWatcher();

            assertTrue(manager.addWatch(PATH_A, watcher));

            assertEquals(1, manager.size());
            assertEquals(0, anotherManager.size());

            assertFalse(anotherManager.containsWatcher(PATH_A, watcher));
        } finally {

            anotherManager.shutdown();
        }
    }

    @Test
    void addWatchRegistersFirstWatcherOnNewPath() {
        RecordingWatcher watcher = new RecordingWatcher();

        assertTrue(manager.addWatch(PATH_A, watcher));

        assertWatchPresent(PATH_A, watcher);
        assertEquals(1, manager.size());
    }

    @Test
    void addWatchRejectsDuplicateRegistration() {
        RecordingWatcher watcher = new RecordingWatcher();

        assertTrue(manager.addWatch(PATH_A, watcher));
        assertFalse(manager.addWatch(PATH_A, watcher));

        assertEquals(1, manager.size());
        assertWatchPresent(PATH_A, watcher);
    }

    @Test
    void addWatchAllowsMultipleWatchersOnSamePath() {
        RecordingWatcher first = new RecordingWatcher();
        RecordingWatcher second = new RecordingWatcher();

        assertTrue(manager.addWatch(PATH_A, first));
        assertTrue(manager.addWatch(PATH_A, second));

        assertEquals(2, manager.size());
        assertWatchPresent(PATH_A, first);
        assertWatchPresent(PATH_A, second);
    }

    @Test
    void addWatchAllowsSameWatcherOnDifferentPaths() {
        RecordingWatcher watcher = new RecordingWatcher();

        assertTrue(manager.addWatch(PATH_A, watcher));
        assertTrue(manager.addWatch(PATH_B, watcher));

        assertEquals(2, manager.size());
        assertWatchPresent(PATH_A, watcher);
        assertWatchPresent(PATH_B, watcher);
    }

    @Test
    void addWatchAllowsDistinctWatchersOnDistinctPaths() {
        RecordingWatcher first = new RecordingWatcher();

        RecordingWatcher second = new RecordingWatcher();

        assertTrue(manager.addWatch(PATH_A, first));
        assertTrue(manager.addWatch(PATH_B, second));

        assertEquals(2, manager.size());
        assertWatchPresent(PATH_A, first);
        assertWatchPresent(PATH_B, second);
        assertWatchAbsent(PATH_A, second);
        assertWatchAbsent(PATH_B, first);
    }

    @Test
    void addWatchSupportsRootPath() {
        RecordingWatcher watcher = new RecordingWatcher();

        assertTrue(manager.addWatch("/", watcher));

        assertWatchPresent("/", watcher);
        assertEquals(1, manager.size());
    }

    @Test
    void addWatchSupportsEmptyPath() {
        RecordingWatcher watcher = new RecordingWatcher();

        assertTrue(manager.addWatch("", watcher));

        assertWatchPresent("", watcher);
        assertEquals(1, manager.size());
    }

    @Test
    void addWatchAllowsReregistrationAfterRemoval() {
        RecordingWatcher watcher = new RecordingWatcher();

        assertTrue(manager.addWatch(PATH_A, watcher));
        assertTrue(manager.removeWatcher(PATH_A, watcher));

        assertTrue(manager.addWatch(PATH_A, watcher));

        assertEquals(1, manager.size());
        assertWatchPresent(PATH_A, watcher);
    }

    @Test
    void containsWatcherReturnsFalseForUnknownPath() {
        RecordingWatcher watcher = new RecordingWatcher();

        assertFalse(manager.containsWatcher(MISSING_PATH, watcher));

        assertEquals(0, manager.size());
    }

    @Test

    void containsWatcherReturnsFalseForUnregisteredWatcher() {
        RecordingWatcher registered = new RecordingWatcher();
        RecordingWatcher unknown = new RecordingWatcher();

        manager.addWatch(PATH_A, registered);

        assertFalse(manager.containsWatcher(PATH_A, unknown));
        assertTrue(manager.containsWatcher(PATH_A, registered));
        assertEquals(1, manager.size());
    }

    @Test
    void containsWatcherDistinguishesPaths() {
        RecordingWatcher watcher = new RecordingWatcher();

        manager.addWatch(PATH_A, watcher);

        assertTrue(manager.containsWatcher(PATH_A, watcher));
        assertFalse(manager.containsWatcher(PATH_B, watcher));

    }

    @Test
    void containsWatcherDoesNotModifyRegistrations() {
        RecordingWatcher watcher = new RecordingWatcher();

        manager.addWatch(PATH_A, watcher);

        assertTrue(manager.containsWatcher(PATH_A, watcher));
        assertTrue(manager.containsWatcher(PATH_A, watcher));
        assertFalse(manager.containsWatcher(PATH_B, watcher));

        assertEquals(1, manager.size());

    }

    @Test
    void containsWatcherReturnsFalseAfterRemoval() {
        RecordingWatcher watcher = new RecordingWatcher();

        manager.addWatch(PATH_A, watcher);
        assertTrue(manager.containsWatcher(PATH_A, watcher));

        manager.removeWatcher(PATH_A, watcher);

        assertFalse(manager.containsWatcher(PATH_A, watcher));
        assertEquals(0, manager.size());
    }

    @Test
    void removeWatcherByPathReturnsFalseForUnknownPath() {

        RecordingWatcher watcher = new RecordingWatcher();

        assertFalse(manager.removeWatcher(MISSING_PATH, watcher));
        assertEquals(0, manager.size());
    }

    @Test
    void removeWatcherByPathReturnsFalseForUnknownWatcher() {

        RecordingWatcher registered = new RecordingWatcher();

        RecordingWatcher unknown = new RecordingWatcher();

        manager.addWatch(PATH_A, registered);

        assertFalse(manager.removeWatcher(PATH_A, unknown));

        assertWatchPresent(PATH_A, registered);
        assertEquals(1, manager.size());
    }

    @Test
    void removeWatcherByPathRemovesOnlyRegistration() {
        RecordingWatcher watcher = new RecordingWatcher();

        manager.addWatch(PATH_A, watcher);
        manager.addWatch(PATH_B, watcher);

        assertTrue(manager.removeWatcher(PATH_A, watcher));

        assertWatchAbsent(PATH_A, watcher);
        assertWatchPresent(PATH_B, watcher);
        assertEquals(1, manager.size());
    }

    @Test
    void removeWatcherByPathPreservesOtherWatchers() {
        RecordingWatcher first = new RecordingWatcher();
        RecordingWatcher second = new RecordingWatcher();

        manager.addWatch(PATH_A, first);
        manager.addWatch(PATH_A, second);

        assertTrue(manager.removeWatcher(PATH_A, first));

        assertWatchAbsent(PATH_A, first);
        assertWatchPresent(PATH_A, second);
        assertEquals(1, manager.size());
    }

    @Test
    void removeWatcherByPathRemovesLastRegistration() {
        RecordingWatcher watcher = new RecordingWatcher();

        manager.addWatch(PATH_A, watcher);

        assertTrue(manager.removeWatcher(PATH_A, watcher));

        assertEquals(0, manager.size());
        assertWatchAbsent(PATH_A, watcher);
        assertNull(manager.triggerWatch(
                PATH_A, EventType.NodeDeleted, ZXID, EMPTY_ACL));
    }

    @Test
    void removeWatcherByPathReturnsFalseOnRepeatedRemoval() {
        RecordingWatcher watcher = new RecordingWatcher();

        manager.addWatch(PATH_A, watcher);

        assertTrue(manager.removeWatcher(PATH_A, watcher));
        assertFalse(manager.removeWatcher(PATH_A, watcher));

        assertEquals(0, manager.size());
    }

    @Test
    void removeWatcherByPathDoesNotNotifyRemovedWatcher() {
        RecordingWatcher watcher = new RecordingWatcher();

        manager.addWatch(PATH_A, watcher);
        manager.removeWatcher(PATH_A, watcher);

        assertNull(manager.triggerWatch(
                PATH_A, EventType.NodeCreated, ZXID, EMPTY_ACL));

        assertEquals(0, watcher.eventCount());

    }

    @Test
    void removeWatcherWithoutPathDoesNothingForUnknownWatcher() {
        RecordingWatcher registered = new RecordingWatcher();
        RecordingWatcher unknown = new RecordingWatcher();

        manager.addWatch(PATH_A, registered);

        assertDoesNotThrow(() -> manager.removeWatcher(unknown));

        assertWatchPresent(PATH_A, registered);
        assertEquals(1, manager.size());
    }

    @Test
    void removeWatcherWithoutPathDoesNothingInEmptyManager() {
        RecordingWatcher watcher = new RecordingWatcher();

        assertDoesNotThrow(() -> manager.removeWatcher(watcher));

        assertEquals(0, manager.size());
    }

    @Test

    void removeWatcherWithoutPathDoesNotSynchronouslyRemoveRegistration() {
        RecordingWatcher watcher = new RecordingWatcher();

        manager.addWatch(PATH_A, watcher);

        assertDoesNotThrow(() -> manager.removeWatcher(watcher));

        /*
         * This overload schedules asynchronous cleanup.
         * No immediate size or membership assertion is valid.
         */
    }

    @Test
    void removeWatcherWithoutPathCanBeCalledRepeatedly() {
        RecordingWatcher watcher = new RecordingWatcher();

        manager.addWatch(PATH_A, watcher);

        assertDoesNotThrow(() -> {
            manager.removeWatcher(watcher);
            manager.removeWatcher(watcher);
        });

    }

    @Test
    void triggerWatchWithoutSuppressionReturnsNullForUnknownPath() {
        WatcherOrBitSet result = manager.triggerWatch(
                MISSING_PATH,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL);

        assertNull(result);
        assertEquals(0, manager.size());

    }

    @Test
    void triggerWatchWithoutSuppressionNotifiesSingleWatcher() {
        RecordingWatcher watcher = new RecordingWatcher();

        manager.addWatch(PATH_A, watcher);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL);

        assertNotNull(result);
        assertEquals(1, result.size());
        assertEquals(1, watcher.eventCount());
        assertEvent(watcher, 0, PATH_A, EventType.NodeCreated, ZXID);

        assertEquals(0, manager.size());
        assertWatchAbsent(PATH_A, watcher);
    }

    @Test
    void triggerWatchWithoutSuppressionNotifiesAllWatchers() {
        RecordingWatcher first = new RecordingWatcher();
        RecordingWatcher second = new RecordingWatcher();
        RecordingWatcher third = new RecordingWatcher();

        manager.addWatch(PATH_A, first);
        manager.addWatch(PATH_A, second);
        manager.addWatch(PATH_A, third);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                EMPTY_ACL);

        assertNotNull(result);
        assertEquals(3, result.size());

        for (RecordingWatcher watcher : Arrays.asList(first, second, third)) {

            assertEquals(1, watcher.eventCount());
            assertEvent(watcher, 0, PATH_A, EventType.NodeDataChanged, ZXID);
        }

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithoutSuppressionRemovesOnlyTriggeredPath() {
        RecordingWatcher watcher = new RecordingWatcher();

        manager.addWatch(PATH_A, watcher);
        manager.addWatch(PATH_B, watcher);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDeleted,
                ZXID,
                EMPTY_ACL);

        assertNotNull(result);
        assertEquals(1, result.size());

        assertWatchAbsent(PATH_A, watcher);
        assertWatchPresent(PATH_B, watcher);
        assertEquals(1, manager.size());

        assertEquals(1, watcher.eventCount());
        assertEvent(watcher, 0, PATH_A, EventType.NodeDeleted, ZXID);
    }

    @Test
    void triggerWatchWithoutSuppressionIsOneShot() {
        RecordingWatcher watcher = new RecordingWatcher();

        manager.addWatch(PATH_A, watcher);

        WatcherOrBitSet first = manager.triggerWatch(

                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL);

        WatcherOrBitSet second = manager.triggerWatch(
                PATH_A,
                EventType.NodeDeleted,
                ZXID + 1,
                EMPTY_ACL);

        assertNotNull(first);

        assertEquals(1, first.size());

        assertNull(second);

        assertEquals(1, watcher.eventCount());
        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithoutSuppressionAllowsReregistration() {
        RecordingWatcher watcher = new RecordingWatcher();

        manager.addWatch(PATH_A, watcher);

        manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL);

        assertTrue(manager.addWatch(PATH_A, watcher));

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,

                ZXID + 1,
                EMPTY_ACL);

        assertNotNull(result);
        assertEquals(1, result.size());

        assertEquals(2, watcher.eventCount());

        assertEvent(watcher, 0, PATH_A, EventType.NodeCreated, ZXID);
        assertEvent(watcher, 1, PATH_A, EventType.NodeDataChanged, ZXID + 1);

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithoutSuppressionSupportsAllNodeEventTypes() {
        List<EventType> types = Arrays.asList(
                EventType.NodeCreated,
                EventType.NodeDeleted,
                EventType.NodeDataChanged,
                EventType.NodeChildrenChanged);

        for (int i = 0; i < types.size(); i++) {
            String path = "/events/" + i;
            EventType type = types.get(i);

            RecordingWatcher watcher = new RecordingWatcher();

            assertTrue(manager.addWatch(path, watcher));

            WatcherOrBitSet result = manager.triggerWatch(
                    path,
                    type,
                    ZXID + i,

                    EMPTY_ACL);

            assertNotNull(result);
            assertEquals(1, result.size());
            assertEquals(1, watcher.eventCount());

            assertEvent(watcher, 0, path, type, ZXID + i);

            assertWatchAbsent(path, watcher);

        }

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithoutSuppressionPreservesZxidBoundaryValues() {

        long[] zxids = {

                Long.MIN_VALUE,
                -1L,
                0L,

                1L,
                Long.MAX_VALUE
        };

        for (int i = 0; i < zxids.length; i++) {
            String path = "/zxid/" + i;
            RecordingWatcher watcher = new RecordingWatcher();

            manager.addWatch(path, watcher);

            WatcherOrBitSet result = manager.triggerWatch(
                    path,
                    EventType.NodeDataChanged,
                    zxids[i],

                    EMPTY_ACL);

            assertNotNull(result);

            assertEquals(1, result.size());
            assertEquals(1, watcher.eventCount());
            assertEvent(
                    watcher,

                    0,
                    path,
                    EventType.NodeDataChanged,
                    zxids[i]);
        }

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithoutSuppressionSupportsNullAcl() {
        RecordingWatcher watcher = new RecordingWatcher();

        manager.addWatch(PATH_A, watcher);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                null);

        assertNotNull(result);

        assertEquals(1, result.size());
        assertEquals(1, watcher.eventCount());
        assertEvent(watcher, 0, PATH_A, EventType.NodeCreated, ZXID);
    }

    @Test
    void triggerWatchWithoutSuppressionSupportsEmptyAndNonEmptyAcl() {
        List<List<ACL>> aclLists = Arrays.asList(
                Collections.emptyList(),
                Collections.singletonList(new ACL()),
                Arrays.asList(new ACL(), new ACL()));

        for (int i = 0; i < aclLists.size(); i++) {
            String path = "/acl/" + i;
            RecordingWatcher watcher = new RecordingWatcher();

            manager.addWatch(path, watcher);

            WatcherOrBitSet result = manager.triggerWatch(
                    path,
                    EventType.NodeCreated,
                    ZXID,

                    aclLists.get(i));

            assertNotNull(result);
            assertEquals(1, result.size());
            assertEquals(1, watcher.eventCount());
            assertEvent(watcher, 0, path, EventType.NodeCreated, ZXID);
        }

    }

    @Test
    void triggerWatchWithoutSuppressionDoesNotNotifyOtherPaths() {
        RecordingWatcher first = new RecordingWatcher();

        RecordingWatcher second = new RecordingWatcher();

        manager.addWatch(PATH_A, first);
        manager.addWatch(PATH_B, second);

        manager.triggerWatch(
                PATH_A,

                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL);

        assertEquals(1, first.eventCount());
        assertEquals(0, second.eventCount());

        assertWatchAbsent(PATH_A, first);
        assertWatchPresent(PATH_B, second);
        assertEquals(1, manager.size());
    }

    @Test
    void triggerWatchWithNullSuppressionNotifiesAllWatchers() {

        RecordingWatcher first = new RecordingWatcher();
        RecordingWatcher second = new RecordingWatcher();

        manager.addWatch(PATH_A, first);
        manager.addWatch(PATH_A, second);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL,
                null);

        assertNotNull(result);
        assertEquals(2, result.size());

        assertEquals(1, first.eventCount());
        assertEquals(1, second.eventCount());

        assertEvent(first, 0, PATH_A, EventType.NodeCreated, ZXID);
        assertEvent(second, 0, PATH_A, EventType.NodeCreated, ZXID);

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithEmptySuppressionNotifiesAllWatchers() {
        RecordingWatcher first = new RecordingWatcher();
        RecordingWatcher second = new RecordingWatcher();

        manager.addWatch(PATH_A, first);
        manager.addWatch(PATH_A, second);

        WatcherOrBitSet suppress = new WatcherOrBitSet(
                Collections.<Watcher>emptySet());

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,
                EMPTY_ACL,

                suppress);

        assertNotNull(result);
        assertEquals(2, result.size());

        assertEquals(1, first.eventCount());
        assertEquals(1, second.eventCount());

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressionExcludesSelectedWatcher() {
        RecordingWatcher suppressed = new RecordingWatcher();

        RecordingWatcher notified = new RecordingWatcher();

        manager.addWatch(PATH_A, suppressed);
        manager.addWatch(PATH_A, notified);

        Set<Watcher> suppressedWatchers = new HashSet<>();
        suppressedWatchers.add(suppressed);

        WatcherOrBitSet suppress = new WatcherOrBitSet(suppressedWatchers);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDeleted,
                ZXID,
                EMPTY_ACL,
                suppress);

        assertNotNull(result);
        assertEquals(2, result.size());

        assertEquals(0, suppressed.eventCount());
        assertEquals(1, notified.eventCount());

        assertEvent(notified, 0, PATH_A, EventType.NodeDeleted, ZXID);

        assertEquals(0, manager.size());
        assertWatchAbsent(PATH_A, suppressed);
        assertWatchAbsent(PATH_A, notified);
    }

    @Test
    void triggerWatchWithSuppressionExcludesAllWatchers() {

        RecordingWatcher first = new RecordingWatcher();
        RecordingWatcher second = new RecordingWatcher();

        manager.addWatch(PATH_A, first);
        manager.addWatch(PATH_A, second);

        Set<Watcher> suppressedWatchers = new HashSet<>();
        suppressedWatchers.add(first);

        suppressedWatchers.add(second);

        WatcherOrBitSet suppress = new WatcherOrBitSet(suppressedWatchers);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeChildrenChanged,
                ZXID,
                EMPTY_ACL,
                suppress);

        assertNotNull(result);
        assertEquals(2, result.size());

        assertEquals(0, first.eventCount());
        assertEquals(0, second.eventCount());

        assertEquals(0, manager.size());
        assertWatchAbsent(PATH_A, first);
        assertWatchAbsent(PATH_A, second);
    }

    @Test
    void triggerWatchWithSuppressionIgnoresUnrelatedWatcher() {
        RecordingWatcher registered = new RecordingWatcher();
        RecordingWatcher unrelated = new RecordingWatcher();

        manager.addWatch(PATH_A, registered);

        Set<Watcher> suppressedWatchers = new HashSet<>();
        suppressedWatchers.add(unrelated);

        WatcherOrBitSet suppress = new WatcherOrBitSet(suppressedWatchers);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL,
                suppress);

        assertNotNull(result);
        assertEquals(1, result.size());

        assertEquals(1, registered.eventCount());
        assertEquals(0, unrelated.eventCount());

        assertEvent(registered, 0, PATH_A, EventType.NodeCreated, ZXID);
        assertEquals(0, manager.size());

    }

    @Test
    void triggerWatchWithSuppressionReturnsNullForUnknownPath() {
        RecordingWatcher watcher = new RecordingWatcher();

        Set<Watcher> suppressedWatchers = new HashSet<>();
        suppressedWatchers.add(watcher);

        WatcherOrBitSet suppress = new WatcherOrBitSet(suppressedWatchers);

        WatcherOrBitSet result = manager.triggerWatch(
                MISSING_PATH,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL,
                suppress);

        assertNull(result);
        assertEquals(0, watcher.eventCount());
        assertEquals(0, manager.size());

    }

    @Test
    void triggerWatchWithSuppressionDoesNotPreserveSuppressedRegistration() {
        RecordingWatcher watcher = new RecordingWatcher();

        manager.addWatch(PATH_A, watcher);

        Set<Watcher> suppressedWatchers = new HashSet<>();
        suppressedWatchers.add(watcher);

        WatcherOrBitSet suppress = new WatcherOrBitSet(suppressedWatchers);

        WatcherOrBitSet first = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL,
                suppress);

        WatcherOrBitSet second = manager.triggerWatch(
                PATH_A,
                EventType.NodeDeleted,
                ZXID + 1,
                EMPTY_ACL);

        assertNotNull(first);
        assertEquals(1, first.size());
        assertNull(second);

        assertEquals(0, watcher.eventCount());
        assertEquals(0, manager.size());

    }

    @Test
    void triggerWatchWithSuppressionSupportsPartialSuppression() {
        RecordingWatcher first = new RecordingWatcher();

        RecordingWatcher second = new RecordingWatcher();
        RecordingWatcher third = new RecordingWatcher();

        manager.addWatch(PATH_A, first);
        manager.addWatch(PATH_A, second);
        manager.addWatch(PATH_A, third);

        Set<Watcher> suppressedWatchers = new HashSet<>();
        suppressedWatchers.add(first);

        suppressedWatchers.add(third);

        WatcherOrBitSet suppress = new WatcherOrBitSet(suppressedWatchers);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,

                EMPTY_ACL,
                suppress);

        assertNotNull(result);
        assertEquals(3, result.size());

        assertEquals(0, first.eventCount());

        assertEquals(1, second.eventCount());
        assertEquals(0, third.eventCount());

        assertEvent(second, 0, PATH_A, EventType.NodeDataChanged, ZXID);

        assertEquals(0, manager.size());
    }

    @Test

    void triggerWatchWithSuppressionPreservesOtherPaths() {
        RecordingWatcher shared = new RecordingWatcher();
        RecordingWatcher other = new RecordingWatcher();

        manager.addWatch(PATH_A, shared);
        manager.addWatch(PATH_B, shared);
        manager.addWatch(PATH_B, other);

        Set<Watcher> suppressedWatchers = new HashSet<>();
        suppressedWatchers.add(shared);

        WatcherOrBitSet suppress = new WatcherOrBitSet(suppressedWatchers);

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL,
                suppress);

        assertNotNull(result);
        assertEquals(1, result.size());

        assertEquals(0, shared.eventCount());

        assertEquals(0, other.eventCount());

        assertWatchAbsent(PATH_A, shared);
        assertWatchPresent(PATH_B, shared);
        assertWatchPresent(PATH_B, other);

        assertEquals(2, manager.size());
    }

    @Test
    void triggerWatchWithSuppressionSupportsNullAcl() {
        RecordingWatcher watcher = new RecordingWatcher();

        manager.addWatch(PATH_A, watcher);

        WatcherOrBitSet suppress = new WatcherOrBitSet(
                Collections.<Watcher>emptySet());

        WatcherOrBitSet result = manager.triggerWatch(
                PATH_A,
                EventType.NodeDeleted,
                ZXID,
                null,
                suppress);

        assertNotNull(result);
        assertEquals(1, result.size());

        assertEquals(1, watcher.eventCount());
        assertEvent(watcher, 0, PATH_A, EventType.NodeDeleted, ZXID);

        assertEquals(0, manager.size());
    }

    @Test

    void triggerWatchWithSuppressionSupportsZxidBoundaryValues() {
        long[] zxids = {
                Long.MIN_VALUE,
                0L,
                Long.MAX_VALUE

        };

        for (int i = 0; i < zxids.length; i++) {
            String path = "/suppressed-zxid/" + i;

            RecordingWatcher watcher = new RecordingWatcher();

            manager.addWatch(path, watcher);

            WatcherOrBitSet suppress = new WatcherOrBitSet(
                    Collections.<Watcher>emptySet());

            WatcherOrBitSet result = manager.triggerWatch(
                    path,
                    EventType.NodeChildrenChanged,
                    zxids[i],
                    EMPTY_ACL,
                    suppress);

            assertNotNull(result);
            assertEquals(1, result.size());

            assertEquals(1, watcher.eventCount());
            assertEvent(
                    watcher,
                    0,
                    path,
                    EventType.NodeChildrenChanged,
                    zxids[i]);
        }

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressionSupportsAllNodeEventTypes() {
        List<EventType> types = Arrays.asList(
                EventType.NodeCreated,
                EventType.NodeDeleted,
                EventType.NodeDataChanged,
                EventType.NodeChildrenChanged);

        for (int i = 0; i < types.size(); i++) {
            String path = "/suppressed-events/" + i;

            RecordingWatcher suppressed = new RecordingWatcher();
            RecordingWatcher notified = new RecordingWatcher();

            manager.addWatch(path, suppressed);
            manager.addWatch(path, notified);

            Set<Watcher> suppressedWatchers = new HashSet<>();
            suppressedWatchers.add(suppressed);

            WatcherOrBitSet suppress = new WatcherOrBitSet(suppressedWatchers);

            WatcherOrBitSet result = manager.triggerWatch(
                    path,
                    types.get(i),
                    ZXID + i,
                    EMPTY_ACL,
                    suppress);

            assertNotNull(result);
            assertEquals(2, result.size());

            assertEquals(0, suppressed.eventCount());
            assertEquals(1, notified.eventCount());

            assertEvent(
                    notified,
                    0,
                    path,
                    types.get(i),
                    ZXID + i);

        }

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressionSupportsBitSetFromPreviousTrigger() {
        RecordingWatcher shared = new RecordingWatcher();
        RecordingWatcher firstOnly = new RecordingWatcher();
        RecordingWatcher secondOnly = new RecordingWatcher();

        manager.addWatch(PATH_A, shared);
        manager.addWatch(PATH_A, firstOnly);

        manager.addWatch(PATH_B, shared);
        manager.addWatch(PATH_B, secondOnly);

        WatcherOrBitSet firstResult = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,

                ZXID,
                EMPTY_ACL);

        assertNotNull(firstResult);
        assertEquals(2, firstResult.size());

        WatcherOrBitSet secondResult = manager.triggerWatch(
                PATH_B,
                EventType.NodeDataChanged,
                ZXID + 1,
                EMPTY_ACL,
                firstResult);

        assertNotNull(secondResult);
        assertEquals(2, secondResult.size());

        assertEquals(1, shared.eventCount());
        assertEquals(1, firstOnly.eventCount());

        assertEquals(1, secondOnly.eventCount());

        assertEvent(shared, 0, PATH_A, EventType.NodeCreated, ZXID);
        assertEvent(firstOnly, 0, PATH_A, EventType.NodeCreated, ZXID);

        assertEvent(
                secondOnly,
                0,
                PATH_B,
                EventType.NodeDataChanged,
                ZXID + 1);

        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithSuppressionDoesNotAffectLaterReregistration() {
        RecordingWatcher watcher = new RecordingWatcher();

        manager.addWatch(PATH_A, watcher);

        Set<Watcher> suppressedWatchers = new HashSet<>();
        suppressedWatchers.add(watcher);

        WatcherOrBitSet suppress = new WatcherOrBitSet(suppressedWatchers);

        WatcherOrBitSet first = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,
                ZXID,
                EMPTY_ACL,

                suppress);

        assertNotNull(first);
        assertEquals(0, watcher.eventCount());

        assertTrue(manager.addWatch(PATH_A, watcher));

        WatcherOrBitSet second = manager.triggerWatch(
                PATH_A,
                EventType.NodeDeleted,
                ZXID + 1,
                EMPTY_ACL);

        assertNotNull(second);
        assertEquals(1, second.size());

        assertEquals(1, watcher.eventCount());

        assertEvent(
                watcher,
                0,
                PATH_A,
                EventType.NodeDeleted,
                ZXID + 1);

        assertEquals(0, manager.size());
    }

    @Test

    void combinedOperationsMaintainConsistentState() {
        RecordingWatcher first = new RecordingWatcher();
        RecordingWatcher second = new RecordingWatcher();

        RecordingWatcher third = new RecordingWatcher();

        assertEquals(0, manager.size());

        assertTrue(manager.addWatch(PATH_A, first));
        assertTrue(manager.addWatch(PATH_A, second));
        assertTrue(manager.addWatch(PATH_B, first));
        assertTrue(manager.addWatch(PATH_C, third));

        assertEquals(4, manager.size());

        assertFalse(manager.addWatch(PATH_A, first));
        assertEquals(4, manager.size());

        assertTrue(manager.removeWatcher(PATH_A, second));
        assertEquals(3, manager.size());

        assertWatchAbsent(PATH_A, second);
        assertWatchPresent(PATH_A, first);
        assertWatchPresent(PATH_B, first);
        assertWatchPresent(PATH_C, third);

        WatcherOrBitSet firstResult = manager.triggerWatch(
                PATH_A,
                EventType.NodeDataChanged,
                ZXID,

                EMPTY_ACL);

        assertNotNull(firstResult);
        assertEquals(1, firstResult.size());

        assertEquals(1, first.eventCount());
        assertEquals(0, second.eventCount());

        assertEquals(0, third.eventCount());

        assertEquals(2, manager.size());

        assertTrue(manager.removeWatcher(PATH_B, first));
        assertEquals(1, manager.size());

        WatcherOrBitSet thirdResult = manager.triggerWatch(
                PATH_C,
                EventType.NodeDeleted,
                ZXID + 1,

                EMPTY_ACL);

        assertNotNull(thirdResult);
        assertEquals(1, thirdResult.size());

        assertEquals(1, third.eventCount());
        assertEvent(
                third,
                0,
                PATH_C,
                EventType.NodeDeleted,

                ZXID + 1);

        assertEquals(0, manager.size());

        assertWatchAbsent(PATH_A, first);
        assertWatchAbsent(PATH_A, second);
        assertWatchAbsent(PATH_B, first);
        assertWatchAbsent(PATH_C, third);
    }

    @Test
    void multipleWatchersAndPathsMaintainIndependentRegistrations() {
        RecordingWatcher first = new RecordingWatcher();

        RecordingWatcher second = new RecordingWatcher();
        RecordingWatcher third = new RecordingWatcher();

        manager.addWatch(PATH_A, first);
        manager.addWatch(PATH_A, second);

        manager.addWatch(PATH_B, first);
        manager.addWatch(PATH_B, third);

        manager.addWatch(PATH_C, second);

        manager.addWatch(PATH_C, third);

        assertEquals(6, manager.size());

        WatcherOrBitSet resultA = manager.triggerWatch(
                PATH_A,
                EventType.NodeCreated,

                ZXID,
                EMPTY_ACL);

        assertNotNull(resultA);
        assertEquals(2, resultA.size());

        assertEquals(4, manager.size());

        assertEquals(1, first.eventCount());
        assertEquals(1, second.eventCount());
        assertEquals(0, third.eventCount());

        WatcherOrBitSet resultB = manager.triggerWatch(
                PATH_B,
                EventType.NodeDataChanged,
                ZXID + 1,
                EMPTY_ACL);

        assertNotNull(resultB);
        assertEquals(2, resultB.size());
        assertEquals(2, manager.size());

        assertEquals(2, first.eventCount());
        assertEquals(1, second.eventCount());
        assertEquals(1, third.eventCount());

        WatcherOrBitSet resultC = manager.triggerWatch(
                PATH_C,
                EventType.NodeDeleted,
                ZXID + 2,
                EMPTY_ACL);

        assertNotNull(resultC);
        assertEquals(2, resultC.size());

        assertEquals(2, first.eventCount());

        assertEquals(2, second.eventCount());
        assertEquals(2, third.eventCount());

        assertEvent(first, 0, PATH_A, EventType.NodeCreated, ZXID);
        assertEvent(first, 1, PATH_B, EventType.NodeDataChanged, ZXID + 1);

        assertEvent(second, 0, PATH_A, EventType.NodeCreated, ZXID);
        assertEvent(second, 1, PATH_C, EventType.NodeDeleted, ZXID + 2);

        assertEvent(third, 0, PATH_B, EventType.NodeDataChanged, ZXID + 1);
        assertEvent(third, 1, PATH_C, EventType.NodeDeleted, ZXID + 2);

        assertEquals(0, manager.size());

    }


}