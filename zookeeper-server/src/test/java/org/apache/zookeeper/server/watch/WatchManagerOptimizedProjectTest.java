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

package org.apache.zookeeper.server.watch;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;
import org.apache.zookeeper.WatchedEvent;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.Watcher.Event.EventType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertFalse;
import java.util.Collections;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;


import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import static org.mockito.Mockito.clearInvocations;

class WatchManagerOptimizedProjectTest {

    private final WatchManagerOptimized manager = new WatchManagerOptimized();
    @Mock
    private Watcher w1;
    @Mock
    private Watcher w2;
    @Mock
    private Watcher w3;

    @Captor
    private ArgumentCaptor<WatchedEvent> eventCaptor;

    private AutoCloseable mockitoSession;

    @BeforeEach
    void initializeMockito() {
        mockitoSession = MockitoAnnotations.openMocks(this);
    }

    private static final long ZXID = 1L;


    @AfterEach
    void tearDown() throws Exception {
        try {
            manager.shutdown();
        } finally {
            mockitoSession.close();
        }
    }

    // test del costruttore per verificare che alla creazione non ci siano registrazioni
    @Test
    void newManagerHasNoRegistrations() {
        assertEquals(0, manager.size());
    }


    //METODO addWatch(path, watcher):

    @Test
    void addWatchRegistersANewPair() {
        // T1 addWatch : A1, B1, C1
        Watcher w1 = event -> {}; //quando arriva un evento, esegue questo blocco vuoto

        boolean added = manager.addWatch("/a", w1);

        assertTrue(added); //verifico se il metodo addWatch ha restituto true come previsto
        assertTrue(manager.containsWatcher("/a", w1)); //verifico che w1 sia registrato su /a
        assertEquals(1, manager.size()); //partendo da un manager vuoto verifico se ora la size é 1
    }

    @Test
    void addWatchReturnsFalseForAnAlreadyRegisteredPair() {
        // T2 addWatch: A2, B1, C1
        Watcher w1 = event -> {};
        manager.addWatch("/a", w1);

        boolean addedAgain = manager.addWatch("/a", w1);

        assertFalse(addedAgain);
        assertTrue(manager.containsWatcher("/a", w1));
        assertEquals(1, manager.size());
    }

    @Test
    void addWatchRejectsRelativePath() {
        // T3 addWatch: A1, B2, C1
        Watcher w1 = event -> {};

        boolean added = manager.addWatch("a", w1);

        assertFalse(added);
        assertEquals(0, manager.size());
    }

    @Test
    void addWatchRejectsEmptyPath() {
        // T4 addWatch: A1, B3, C1
        Watcher w1 = event -> {};

        boolean added = manager.addWatch("", w1);

        assertFalse(added);
        assertEquals(0, manager.size());
    }

    //Test vecchio raffinato successivamente (black box)
//    @Test
//    void addWatchRejectsNullPath() {
//        // T5 addWatch: A1, B4, C1
//        Watcher w1 = event -> {};
//
//        boolean added = manager.addWatch(null, w1);
//
//        assertFalse(added);
//        assertEquals(0, manager.size());
//    }

    @Test
    void addWatchRejectsNullWatcher() {
        // T6 addWatch: A1, B1, C2
        boolean added = manager.addWatch("/a", null);

        assertFalse(added);
        assertEquals(0, manager.size());
    }

    //TEST nuovo raffinato (Black Box)


    @Test
    void addWatchWithNullPathThrowsNullPointerException() {
        // T5 addWatch: A1, B4, C1
        Watcher w1 = event -> {};

        assertThrows(NullPointerException.class, () -> manager.addWatch(null, w1));

        assertEquals(0, manager.size()); // verifico che dopo l'eccezione il numero di watch sia ancora zero
    }


    @Test
    void addWatchRegistersSameWatcherOnAnotherPath() {
        // T7: A1, B1, C1
        manager.addWatch("/a", w1);

        boolean added = manager.addWatch("/b", w1);

        assertTrue(added);
        assertTrue(manager.containsWatcher("/a", w1));
        assertTrue(manager.containsWatcher("/b", w1));
        assertEquals(2, manager.size());
    }


    @Test
    void addWatchRegistersAnotherWatcherOnSamePath() {
        // T8: A1, B1, C1
        manager.addWatch("/a", w1);

        boolean added = manager.addWatch("/a", w2);

        assertTrue(added);
        assertTrue(manager.containsWatcher("/a", w1));
        assertTrue(manager.containsWatcher("/a", w2));
        assertEquals(2, manager.size());
    }

    //METODO containsWatcher(path, watcher):

    @Test
    void containsWatcherFindsWatcherOnRequestedPath() {
        // containsWatcher T1: A1, B1
        Watcher w1 = event -> {};
        manager.addWatch("/a", w1);

        boolean present = manager.containsWatcher("/a", w1);

        assertTrue(present);
        assertEquals(1, manager.size());
    }

    @Test
    void containsWatcherReturnsFalseWhenWatcherIsOnAnotherPath() {
        // containsWatcher T2: A2, B1
        Watcher w1 = event -> {};
        manager.addWatch("/b", w1);

        boolean present = manager.containsWatcher("/a", w1);

        assertFalse(present);
        assertEquals(1, manager.size());
    }

    @Test
    void containsWatcherReturnsFalseForEmptyManager() {
        // containsWatcher T3: A3, B1
        Watcher w1 = event -> {};

        boolean present = manager.containsWatcher("/a", w1);

        assertFalse(present);
        assertEquals(0, manager.size());
    }

    @Test
    void containsWatcherFindsWatcherOnSharedPath() {
        // containsWatcher T4: A1, B2
        Watcher w1 = event -> {};
        Watcher w2 = event -> {};
        manager.addWatch("/a", w1);
        manager.addWatch("/a", w2);

        boolean present = manager.containsWatcher("/a", w1);

        assertTrue(present);
        assertEquals(2, manager.size());
    }

    @Test
    void containsWatcherReturnsFalseWhenOnlyOtherWatcherMatchesPath() {
        // containsWatcher T5: A2, B2
        Watcher w1 = event -> {};
        Watcher w2 = event -> {};
        manager.addWatch("/b", w1);
        manager.addWatch("/a", w2);

        boolean present = manager.containsWatcher("/a", w1);

        assertFalse(present);
        assertEquals(2, manager.size());
    }

    @Test
    void containsWatcherReturnsFalseForUnregisteredWatcherOnOccupiedPath() {
        // containsWatcher T6: A3, B2
        Watcher w1 = event -> {};
        Watcher w2 = event -> {};
        manager.addWatch("/a", w2);

        boolean present = manager.containsWatcher("/a", w1);

        assertFalse(present);
        assertEquals(1, manager.size());
    }

    @Test
    void containsWatcherFindsSameWatcherOnBothRegisteredPaths() {
        // T7 containsWatcher: A1, B1
        //registro lo stesso watcher su due path distinti.
        manager.addWatch("/a", w1);
        manager.addWatch("/b", w1);

        // cerco w1 separatamente su ciascun path.
        boolean presentOnA = manager.containsWatcher("/a", w1);
        boolean presentOnB = manager.containsWatcher("/b", w1);

        //entrambe le ricerche hanno successo e il totale resta 2.
        assertTrue(presentOnA);
        assertTrue(presentOnB);
        assertEquals(2, manager.size());
    }



    //METODO removeWatcher(path, watcher):

    @Test
    void removeWatcherOnPathReturnsFalseForEmptyManager() {
        // removeWatcher(path, watcher) T1: A1, B1, C1, D1
        boolean removed = manager.removeWatcher("/a", w1);

        assertFalse(removed);
        assertEquals(0, manager.size());
    }

    @Test
    void removeWatcherOnPathPreservesSameWatcherOnAnotherPath() {
        // T2: A1, B2, C1, D1
        manager.addWatch("/b", w1);

        boolean removed = manager.removeWatcher("/a", w1);

        assertFalse(removed);
        assertTrue(manager.containsWatcher("/b", w1));
        assertEquals(1, manager.size());
    }

    @Test
    void removeWatcherOnPathPreservesAnotherWatcherOnRequestedPath() {
        // T3: A1, B1, C2, D1
        manager.addWatch("/a", w2);

        boolean removed = manager.removeWatcher("/a", w1);

        assertFalse(removed);
        assertTrue(manager.containsWatcher("/a", w2));
        assertEquals(1, manager.size());
    }

    @Test
    void removeWatcherOnPathReturnsFalseWhenOnlyOtherPairsExist() {
        // T4: A1, B2, C2, D1
        manager.addWatch("/b", w1);
        manager.addWatch("/a", w2);

        boolean removed = manager.removeWatcher("/a", w1);

        assertFalse(removed);
        assertTrue(manager.containsWatcher("/b", w1));
        assertTrue(manager.containsWatcher("/a", w2));
        assertEquals(2, manager.size());
    }

    @Test
    void removeWatcherOnPathRemovesOnlyRegistration() {
        // T5: A2, B1, C1, D1
        manager.addWatch("/a", w1);

        boolean removed = manager.removeWatcher("/a", w1);

        assertTrue(removed);
        assertFalse(manager.containsWatcher("/a", w1));
        assertEquals(0, manager.size());
    }

    @Test
    void removeWatcherOnPathKeepsSameWatcherOnAnotherPath() {
        // T6: A2, B2, C1, D1
        manager.addWatch("/a", w1);
        manager.addWatch("/b", w1);

        boolean removed = manager.removeWatcher("/a", w1);

        assertTrue(removed);
        assertFalse(manager.containsWatcher("/a", w1));
        assertTrue(manager.containsWatcher("/b", w1));
        assertEquals(1, manager.size());
    }

    @Test
    void removeWatcherOnPathKeepsOtherWatcherOnSharedPath() {
        // T7: A2, B1, C2, D1
        manager.addWatch("/a", w1);
        manager.addWatch("/a", w2);

        boolean removed = manager.removeWatcher("/a", w1);

        assertTrue(removed);
        assertFalse(manager.containsWatcher("/a", w1));
        assertTrue(manager.containsWatcher("/a", w2));
        assertEquals(1, manager.size());
    }

    @Test
    void removeWatcherOnPathRemovesOnlyRequestedPair() {
        // T8: A2, B2, C2, D1
        manager.addWatch("/a", w1);
        manager.addWatch("/b", w1);
        manager.addWatch("/a", w2);

        boolean removed = manager.removeWatcher("/a", w1);

        assertTrue(removed);
        assertFalse(manager.containsWatcher("/a", w1));
        assertTrue(manager.containsWatcher("/b", w1));
        assertTrue(manager.containsWatcher("/a", w2));
        assertEquals(2, manager.size());
    }

    @Test
    void removeWatcherWithRelativePathReturnsFalseAndPreservesRegistration() {
        // T9: A2, B1, C1, D2
        manager.addWatch("/a", w1);

        boolean removed = manager.removeWatcher("a", w1);

        assertFalse(removed);
        assertTrue(manager.containsWatcher("/a", w1));
        assertEquals(1, manager.size());
    }

    //METODO: triggerWatch(path, type, zxid, acl)

    @Test
    void triggerWatchOnEmptyManagerSendsNoNotification() {
        // T1: A1, B1, C1
        manager.triggerWatch("/a", EventType.NodeDataChanged, ZXID, Collections.emptyList());

        verifyNoInteractions(w1, w2, w3); //chiedo a mockito di verificare che nessuno dei 3 mock abbia ricevuto chiamate
        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchNotifiesAndConsumesSingleRegistration() {
        // T2: A2, B1, C1
        manager.addWatch("/a", w1);

        manager.triggerWatch("/a", EventType.NodeDataChanged, ZXID, Collections.emptyList());

        verify(w1).process(eventCaptor.capture()); //verifico che il manager abbia notificato w1 e che w1 abbia usato process (altrimenti test fallisce)

        WatchedEvent event = eventCaptor.getValue(); //se ha chiamato process adesso controlliamo che valore effettivo ha usato
        assertEquals("/a", event.getPath());
        assertEquals(EventType.NodeDataChanged, event.getType());

        assertFalse(manager.containsWatcher("/a", w1));
        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchNotifiesBothWatchersOnSharedPath() {
        // T3: A3, B1, C1
        manager.addWatch("/a", w1);
        manager.addWatch("/a", w2);

        manager.triggerWatch("/a", EventType.NodeDataChanged, ZXID, Collections.emptyList());

        verify(w1).process(eventCaptor.capture());
        WatchedEvent eventW1 = eventCaptor.getValue();
        assertEquals("/a", eventW1.getPath());
        assertEquals(EventType.NodeDataChanged, eventW1.getType());

        verify(w2).process(eventCaptor.capture());
        WatchedEvent eventW2 = eventCaptor.getValue();
        assertEquals("/a", eventW2.getPath());
        assertEquals(EventType.NodeDataChanged, eventW2.getType());

        assertFalse(manager.containsWatcher("/a", w1));
        assertFalse(manager.containsWatcher("/a", w2));
        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchLeavesWatcherOnAnotherPathUntouched() {
        // T4: A1, B2, C1
        manager.addWatch("/b", w3);

        manager.triggerWatch("/a", EventType.NodeDataChanged, ZXID, Collections.emptyList());

        verifyNoInteractions(w3);
        assertTrue(manager.containsWatcher("/b", w3));
        assertEquals(1, manager.size());
    }

    @Test
    void triggerWatchNotifiesOnlyWatcherOnRequestedPath() {
        // T5: A2, B2, C1
        manager.addWatch("/a", w1);
        manager.addWatch("/b", w3);

        manager.triggerWatch("/a", EventType.NodeDataChanged, ZXID, Collections.emptyList());

        verify(w1).process(eventCaptor.capture());
        WatchedEvent eventW1 = eventCaptor.getValue();
        assertEquals("/a", eventW1.getPath());
        assertEquals(EventType.NodeDataChanged, eventW1.getType());

        verifyNoInteractions(w3);
        assertFalse(manager.containsWatcher("/a", w1));
        assertTrue(manager.containsWatcher("/b", w3));
        assertEquals(1, manager.size());
    }

    @Test
    void triggerWatchNotifiesBothWatchersAndPreservesUnrelatedRegistration() {
        // T6: A3, B2, C1
        manager.addWatch("/a", w1);
        manager.addWatch("/a", w2);
        manager.addWatch("/b", w3);

        manager.triggerWatch("/a", EventType.NodeDataChanged, ZXID, Collections.emptyList());

        verify(w1).process(eventCaptor.capture());
        WatchedEvent eventW1 = eventCaptor.getValue();
        assertEquals("/a", eventW1.getPath());
        assertEquals(EventType.NodeDataChanged, eventW1.getType());

        verify(w2).process(eventCaptor.capture());
        WatchedEvent eventW2 = eventCaptor.getValue();
        assertEquals("/a", eventW2.getPath());
        assertEquals(EventType.NodeDataChanged, eventW2.getType());

        verifyNoInteractions(w3);
        assertFalse(manager.containsWatcher("/a", w1));
        assertFalse(manager.containsWatcher("/a", w2));
        assertTrue(manager.containsWatcher("/b", w3));
        assertEquals(1, manager.size());
    }

    @Test
    void triggerWatchPreservesSameWatcherOnAnotherPath() {
        // T7: A2, B1, C2
        manager.addWatch("/a", w1);
        manager.addWatch("/b", w1);

        manager.triggerWatch("/a", EventType.NodeDataChanged, ZXID, Collections.emptyList());

        verify(w1).process(eventCaptor.capture());
        WatchedEvent event = eventCaptor.getValue();
        assertEquals("/a", event.getPath());
        assertEquals(EventType.NodeDataChanged, event.getType());

        assertFalse(manager.containsWatcher("/a", w1));
        assertTrue(manager.containsWatcher("/b", w1));
        assertEquals(1, manager.size());
    }

    //METODO triggerWatch(..., suppress)

    @Test
    void triggerWatchWithNullSuppressOnEmptyManagerSendsNoNotification() {
        // T1: A1, B1, C1
        manager.triggerWatch("/a", EventType.NodeDataChanged, ZXID, Collections.emptyList(), null);

        verifyNoInteractions(w1, w2, w3);
        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithEmptySuppressOnEmptyManagerSendsNoNotification() {
        // T2: A1, B2, C1
        WatcherOrBitSet suppress = new WatcherOrBitSet(Collections.emptySet());

        manager.triggerWatch("/a", EventType.NodeDataChanged, ZXID, Collections.emptyList(), suppress);

        verifyNoInteractions(w1, w2, w3);
        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithUnrelatedSuppressedWatcherPreservesOtherPath() {
        // T3: A1, B3, C1
        manager.addWatch("/b", w3); // L'unica registrazione attiva è su "/b".
        WatcherOrBitSet suppress = new WatcherOrBitSet(Collections.singleton(w3)); // {w3}

        manager.triggerWatch("/a", EventType.NodeDataChanged, ZXID,
                Collections.emptyList(), suppress); // Nessun watcher osserva "/a".

        verifyNoInteractions(w3);                      // w3 non ha ricevuto notifiche.
        assertTrue(manager.containsWatcher("/b", w3)); // La sua registrazione su "/b" è rimasta attiva.
        assertEquals(1, manager.size());
    }

    @Test
    void triggerWatchWithNullSuppressNotifiesSingleWatcher() {
        // T4: A2, B1, C1
        manager.addWatch("/a", w1); // w1 è l’unico watcher registrato su "/a".

        manager.triggerWatch("/a", EventType.NodeDataChanged, ZXID,
                Collections.emptyList(), null); // Il quinto argomento è nullo: nessun watcher da sopprimere.

        verify(w1).process(eventCaptor.capture()); // Verifica una chiamata a process e ne cattura l’argomento.
        WatchedEvent event = eventCaptor.getValue(); // Recupera l’evento effettivamente consegnato a w1.
        assertEquals("/a", event.getPath()); // L’evento deve riferirsi al path richiesto.
        assertEquals(EventType.NodeDataChanged, event.getType()); // Deve avere il tipo richiesto.

        assertFalse(manager.containsWatcher("/a", w1)); // Il trigger ha consumato la watch one-shot.
        assertEquals(0, manager.size()); // Era l’unica registrazione.
    }

    @Test
    void triggerWatchWithEmptySuppressNotifiesSingleWatcher() {
        // T5: A2, B2, C1
        manager.addWatch("/a", w1); // Stesso stato iniziale di T4.
        WatcherOrBitSet suppress = new WatcherOrBitSet(Collections.emptySet()); // Insieme presente ma vuoto.

        manager.triggerWatch("/a", EventType.NodeDataChanged, ZXID,
                Collections.emptyList(), suppress); // Passo ∅ come quinto argomento.

        verify(w1).process(eventCaptor.capture()); // w1 deve ricevere una notifica anche con suppress vuoto.
        WatchedEvent event = eventCaptor.getValue(); // Leggo l’evento ricevuto.
        assertEquals("/a", event.getPath()); // Verifico il percorso.
        assertEquals(EventType.NodeDataChanged, event.getType()); // Verifico il tipo.

        assertFalse(manager.containsWatcher("/a", w1)); // La registrazione di w1 è stata consumata.
        assertEquals(0, manager.size()); // Il manager è vuoto.
    }

    @Test
    void triggerWatchWithUnrelatedSuppressNotifiesWatcherOnRequestedPath() {
        // T6: A2, B3, C1
        manager.addWatch("/a", w1); // w1 osserva il path del trigger.
        manager.addWatch("/b", w3); // w3 osserva soltanto un altro path.
        WatcherOrBitSet suppress = new WatcherOrBitSet(Collections.singleton(w3)); // suppress = {w3}.

        manager.triggerWatch("/a", EventType.NodeDataChanged, ZXID,
                Collections.emptyList(), suppress); // Un insieme non vuoto deve comunque lasciar passare w1.

        verify(w1).process(eventCaptor.capture()); // w1 deve ricevere una chiamata a process.
        WatchedEvent event = eventCaptor.getValue(); // Recupero l’evento consegnato a w1.
        assertEquals("/a", event.getPath()); // Controllo il percorso ricevuto.
        assertEquals(EventType.NodeDataChanged, event.getType()); // Controllo il tipo ricevuto.
        verifyNoInteractions(w3); // w3 deve rimanere silenzioso.

        assertFalse(manager.containsWatcher("/a", w1)); // La watch su "/a" è stata consumata.
        assertTrue(manager.containsWatcher("/b", w3)); // La watch estranea su "/b" è ancora attiva.
        assertEquals(1, manager.size()); // Rimane soltanto ("/b", w3).
    }

    @Test
    void triggerWatchConsumesRegistrationWithoutNotifyingSuppressedWatcher() {
        // T7: A2, B5, C1

        // costruisco suppress = {w1} tramite lo stesso manager del test. solo cosi suppress contiene id w1
        manager.addWatch("/setup", w1);
        WatcherOrBitSet suppress = manager.triggerWatch(
                "/setup", EventType.NodeDataChanged, ZXID, Collections.emptyList());
        clearInvocations(w1); // Cancello la notifica ricevuta su "/setup".

        manager.addWatch("/a", w1); // Unica registrazione attiva prima del trigger.

        // Act: scateno l’evento sul path osservato da w1.
        manager.triggerWatch("/a", EventType.NodeDataChanged, ZXID,
                Collections.emptyList(), suppress);

        // Assert: w1 è soppresso e la sua registrazione su "/a" è consumata.
        verifyNoInteractions(w1);
        assertFalse(manager.containsWatcher("/a", w1));
        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithNullSuppressNotifiesBothWatchers() {
        // T8: A3, B1, C1
        manager.addWatch("/a", w1); // Primo destinatario.
        manager.addWatch("/a", w2); // Secondo destinatario sullo stesso path.

        manager.triggerWatch("/a", EventType.NodeDataChanged, ZXID,
                Collections.emptyList(), null); // Nessuna soppressione.

        verify(w1).process(eventCaptor.capture()); // Verifico una notifica a w1.
        WatchedEvent eventW1 = eventCaptor.getValue(); // Salvo l’evento di w1 prima di riutilizzare il captor.
        assertEquals("/a", eventW1.getPath()); // Verifico il path comunicato a w1.
        assertEquals(EventType.NodeDataChanged, eventW1.getType()); // Verifico il tipo comunicato a w1.

        verify(w2).process(eventCaptor.capture()); // Verifico separatamente una notifica a w2.
        WatchedEvent eventW2 = eventCaptor.getValue(); // Ora l’ultima cattura riguarda w2.
        assertEquals("/a", eventW2.getPath()); // Verifico il path comunicato a w2.
        assertEquals(EventType.NodeDataChanged, eventW2.getType()); // Verifico il tipo comunicato a w2.

        assertFalse(manager.containsWatcher("/a", w1)); // Consumata la registrazione di w1.
        assertFalse(manager.containsWatcher("/a", w2)); // Consumata anche quella di w2.
        assertEquals(0, manager.size()); // Entrambe le registrazioni iniziali sono sparite.
    }

    @Test
    void triggerWatchWithEmptySuppressNotifiesBothWatchers() {
        // T9: A3, B2, C1
        manager.addWatch("/a", w1); // Primo watcher su "/a".
        manager.addWatch("/a", w2); // Secondo watcher su "/a".
        WatcherOrBitSet suppress = new WatcherOrBitSet(Collections.emptySet()); // suppress = ∅.

        manager.triggerWatch("/a", EventType.NodeDataChanged, ZXID,
                Collections.emptyList(), suppress); // L’insieme vuoto deve lasciar passare entrambi.

        verify(w1).process(eventCaptor.capture()); // Una notifica al primo watcher.
        WatchedEvent eventW1 = eventCaptor.getValue(); // Recupero l’evento di w1.
        assertEquals("/a", eventW1.getPath()); // Path ricevuto da w1.
        assertEquals(EventType.NodeDataChanged, eventW1.getType()); // Tipo ricevuto da w1.

        verify(w2).process(eventCaptor.capture()); // Una notifica al secondo watcher.
        WatchedEvent eventW2 = eventCaptor.getValue(); // Recupero l’evento di w2.
        assertEquals("/a", eventW2.getPath()); // Path ricevuto da w2.
        assertEquals(EventType.NodeDataChanged, eventW2.getType()); // Tipo ricevuto da w2.

        assertFalse(manager.containsWatcher("/a", w1)); // La prima watch è stata consumata.
        assertFalse(manager.containsWatcher("/a", w2)); // Anche la seconda è stata consumata.
        assertEquals(0, manager.size()); // Non rimangono registrazioni.
    }

    @Test
    void triggerWatchWithUnrelatedSuppressNotifiesBothWatchersOnRequestedPath() {
        // T10: A3, B3, C1
        manager.addWatch("/a", w1); // Primo destinatario sul path richiesto.
        manager.addWatch("/a", w2); // Secondo destinatario sul path richiesto.
        manager.addWatch("/b", w3); // Watcher estraneo al trigger.
        WatcherOrBitSet suppress = new WatcherOrBitSet(Collections.singleton(w3)); // suppress = {w3}.

        manager.triggerWatch("/a", EventType.NodeDataChanged, ZXID,
                Collections.emptyList(), suppress); // L’evento riguarda soltanto "/a".

        verify(w1).process(eventCaptor.capture()); // w1 deve essere notificato una volta.
        WatchedEvent eventW1 = eventCaptor.getValue(); // Leggo l’evento ricevuto da w1.
        assertEquals("/a", eventW1.getPath()); // Verifico il path per w1.
        assertEquals(EventType.NodeDataChanged, eventW1.getType()); // Verifico il tipo per w1.

        verify(w2).process(eventCaptor.capture()); // Anche w2 deve essere notificato una volta.
        WatchedEvent eventW2 = eventCaptor.getValue(); // Leggo l’evento ricevuto da w2.
        assertEquals("/a", eventW2.getPath()); // Verifico il path per w2.
        assertEquals(EventType.NodeDataChanged, eventW2.getType()); // Verifico il tipo per w2.

        verifyNoInteractions(w3); // Nessuna notifica al watcher di "/b".
        assertFalse(manager.containsWatcher("/a", w1)); // Consumata la prima registrazione su "/a".
        assertFalse(manager.containsWatcher("/a", w2)); // Consumata la seconda registrazione su "/a".
        assertTrue(manager.containsWatcher("/b", w3)); // Preservata la registrazione su "/b".
        assertEquals(1, manager.size()); // Delle tre coppie iniziali rimane solo ("/b", w3).
    }

    @Test
    void triggerWatchWithPartialSuppressNotifiesOnlyUnsuppressedWatcher() {
        // T11: A3, B4, C1

        // Arrange: un solo trigger preparatorio costruisce suppress = {w1, w3}.
        manager.addWatch("/setup", w1);
        manager.addWatch("/setup", w3);
        WatcherOrBitSet suppress = manager.triggerWatch(
                "/setup", EventType.NodeDataChanged, ZXID, Collections.emptyList());
        clearInvocations(w1, w3); // Entrambi hanno ricevuto l’evento su "/setup".

        manager.addWatch("/a", w1); // Osserva il path del trigger ed è soppresso.
        manager.addWatch("/a", w2); // Osserva il path del trigger e deve essere notificato.
        manager.addWatch("/b", w3); // Osserva soltanto l’altro path.

        // Act
        manager.triggerWatch("/a", EventType.NodeDataChanged, ZXID,
                Collections.emptyList(), suppress);

        // Assert: w2 riceve una volta l’evento atteso.
        verify(w2).process(eventCaptor.capture());
        WatchedEvent event = eventCaptor.getValue();
        assertEquals("/a", event.getPath());
        assertEquals(EventType.NodeDataChanged, event.getType());
        verifyNoInteractions(w1, w3);

        // Entrambe le registrazioni su "/a" sono consumate. Rimane quella su "/b".
        assertFalse(manager.containsWatcher("/a", w1));
        assertFalse(manager.containsWatcher("/a", w2));
        assertTrue(manager.containsWatcher("/b", w3));
        assertEquals(1, manager.size());
    }

    @Test
    void triggerWatchWithAllWatchersSuppressedConsumesBothRegistrations() {
        // T12: A3, B5, C1

        // Arrange: costruisco suppress = {w1, w2}.
        manager.addWatch("/setup", w1);
        manager.addWatch("/setup", w2);
        WatcherOrBitSet suppress = manager.triggerWatch(
                "/setup", EventType.NodeDataChanged, ZXID, Collections.emptyList());
        clearInvocations(w1, w2);

        manager.addWatch("/a", w1);
        manager.addWatch("/a", w2);

        // Act
        manager.triggerWatch("/a", EventType.NodeDataChanged, ZXID,
                Collections.emptyList(), suppress);

        // Assert: nessuno dei due riceve l’evento su "/a".
        verifyNoInteractions(w1, w2);

        // Entrambe le registrazioni sul path del trigger sono consumate.
        assertFalse(manager.containsWatcher("/a", w1));
        assertFalse(manager.containsWatcher("/a", w2));
        assertEquals(0, manager.size());
    }

    @Test
    void triggerWatchWithEmptySuppressPreservesSameWatcherOnAnotherPath() {
        // T13: A2, B2, C2
        manager.addWatch("/a", w1); // w1 osserva il path del trigger.
        manager.addWatch("/b", w1); // Lo stesso w1 osserva anche "/b".
        WatcherOrBitSet suppress = new WatcherOrBitSet(Collections.emptySet()); // suppress = ∅.

        manager.triggerWatch("/a", EventType.NodeDataChanged, ZXID,
                Collections.emptyList(), suppress); // Scateno l’evento soltanto su "/a".

        verify(w1).process(eventCaptor.capture()); // w1 deve ricevere una sola notifica.
        WatchedEvent event = eventCaptor.getValue(); // Recupero l’evento consegnato a w1.
        assertEquals("/a", event.getPath()); // La notifica deve riferirsi proprio a "/a".
        assertEquals(EventType.NodeDataChanged, event.getType()); // Verifico il tipo ricevuto.

        assertFalse(manager.containsWatcher("/a", w1)); // La watch sul path del trigger è consumata.
        assertTrue(manager.containsWatcher("/b", w1)); // Lo stesso watcher continua a osservare "/b".
        assertEquals(1, manager.size()); // Delle due registrazioni rimane solo ("/b", w1).
    }

    @Test
    void triggerWatchWithMatchingSuppressPreservesSameWatcherOnAnotherPath() {
        // T14: A2, B5, C2

        // Arrange: costruisco suppress = {w1}.
        manager.addWatch("/setup", w1);
        WatcherOrBitSet suppress = manager.triggerWatch(
                "/setup", EventType.NodeDataChanged, ZXID, Collections.emptyList());
        clearInvocations(w1);

        manager.addWatch("/a", w1);
        manager.addWatch("/b", w1); // Lo stesso watcher osserva due path distinti.

        // Act: scateno l’evento soltanto su "/a".
        manager.triggerWatch("/a", EventType.NodeDataChanged, ZXID,
                Collections.emptyList(), suppress);

        // Assert: w1 non riceve l’evento. Verifico separatamente le sue due registrazioni.
        verifyNoInteractions(w1);
        assertFalse(manager.containsWatcher("/a", w1));
        assertTrue(manager.containsWatcher("/b", w1));
        assertEquals(1, manager.size());
    }

    //METODO: removeWatcher(watcher) -> attenzione: chiamata asincrona, gestire l'attesa e il ritardo dell'assert

    // Attendo al massimo 20 minuti per la rimozione di un watcher da tutti i suoi path.
    // Il limite riguarda il singolo test ed è condiviso tra i path.
    private void awaitWatcherRemoval(Watcher watcher, String... paths) throws InterruptedException {
        long start = System.nanoTime();
        long timeout = TimeUnit.MINUTES.toNanos(20);

        for (String path : paths) {
            // Finché la coppia esiste, lascio al cleaner il tempo di rimuoverla.
            while (manager.containsWatcher(path, watcher)
                    && System.nanoTime() - start < timeout) {
                TimeUnit.SECONDS.sleep(1);
            }

            // Se il timeout è scaduto e la coppia esiste ancora, il test fallisce
            assertFalse(manager.containsWatcher(path, watcher),
                    "Il watcher risulta ancora registrato sul path " + path);
        }
    }

    @Test
    void removeWatcherOnEmptyManagerLeavesItEmpty() {
        // T1: A1, B1, C1
        manager.removeWatcher(w1); // w1 non è mai stato registrato.

        assertEquals(0, manager.size()); // Nessuna registrazione dopo la chiamata.

    }

    @Test
    void removeUnregisteredWatcherPreservesOtherWatcher() {
        // T2: A1, B1, C2
        manager.addWatch("/c", w2); // L'unico watcher registrato è w2.

        manager.removeWatcher(w1); // Chiedo di rimuovere un watcher assente.

        assertTrue(manager.containsWatcher("/c", w2)); // La coppia iniziale è ancora presente.
        assertEquals(1, manager.size());
    }

    @Test
    void removeWatcherClearsItsOnlyRegistration() throws InterruptedException {
        // T3: A2, B1, C1
        manager.addWatch("/a", w1); // w1 osserva soltanto "/a"

        manager.removeWatcher(w1);

        awaitWatcherRemoval(w1, "/a"); // Verifico che ("/a", w1) scompaia
        assertEquals(0, manager.size()); // Era l'unica registrazione
    }

    @Test
    void removeWatcherPreservesWatcherOnUnrelatedPath() throws InterruptedException {
        // T4: A2, B1, C2
        manager.addWatch("/a", w1);
        manager.addWatch("/c", w2); // w2 osserva un path estraneo a w1.

        manager.removeWatcher(w1);

        awaitWatcherRemoval(w1, "/a");
        assertTrue(manager.containsWatcher("/c", w2)); // "/c" mantiene il suo watcher
        assertEquals(1, manager.size());
    }

    @Test
    void removeWatcherPreservesOtherWatcherOnSharedPath() throws InterruptedException {
        // T5: A2, B2, C1
        manager.addWatch("/a", w1);
        manager.addWatch("/a", w2); // Lo stesso path ha due watcher

        manager.removeWatcher(w1);

        awaitWatcherRemoval(w1, "/a");
        assertTrue(manager.containsWatcher("/a", w2)); // Su "/a" deve rimanere w2.
        assertEquals(1, manager.size());
    }

    @Test
    void removeWatcherPreservesBothRegistrationsOfOtherWatcher() throws InterruptedException {
        // T6: A2, B2, C2
        manager.addWatch("/a", w1);
        manager.addWatch("/a", w2); // Path condiviso con w1
        manager.addWatch("/c", w2); // Path osservato soltanto da w2.

        manager.removeWatcher(w1);

        awaitWatcherRemoval(w1, "/a");
        assertTrue(manager.containsWatcher("/a", w2)); // Conservata sul path condiviso.
        assertTrue(manager.containsWatcher("/c", w2)); // Conservata anche sul path estraneo
        assertEquals(2, manager.size());
    }

    @Test
    void removeWatcherClearsItsRegistrationsFromAllPaths() throws InterruptedException {
        // T7: A3, B1, C1
        manager.addWatch("/a", w1);
        manager.addWatch("/b", w1); // Lo stesso watcher osserva due path

        manager.removeWatcher(w1); // Una sola chiamata deve rimuovere entrambe le coppie

        awaitWatcherRemoval(w1, "/a", "/b");
        assertEquals(0, manager.size()); // Non erano presenti altri watcher
    }

    @Test
    void removeWatcherFromMultiplePathsPreservesUnrelatedWatcher() throws InterruptedException {
        // T8: A3, B1, C2
        manager.addWatch("/a", w1);
        manager.addWatch("/b", w1);
        manager.addWatch("/c", w2); // w2 osserva solo il path estraneo

        manager.removeWatcher(w1);

        awaitWatcherRemoval(w1, "/a", "/b");
        assertTrue(manager.containsWatcher("/c", w2)); // Rimane soltanto ("/c", w2).
        assertEquals(1, manager.size());
    }

    @Test
    void removeWatcherFromMultiplePathsPreservesWatcherOnSharedPath() throws InterruptedException {
        // T9: A3, B2, C1
        manager.addWatch("/a", w1);
        manager.addWatch("/b", w1);
        manager.addWatch("/a", w2); // Soltanto "/a" è condiviso.

        manager.removeWatcher(w1);

        awaitWatcherRemoval(w1, "/a", "/b");
        assertTrue(manager.containsWatcher("/a", w2)); // w2 continua a osservare "/a"
        assertEquals(1, manager.size());
    }

    @Test
    void removeWatcherFromMultiplePathsPreservesSharedAndUnrelatedRegistrations()
            throws InterruptedException {
        // T10: A3, B2, C2
        manager.addWatch("/a", w1);
        manager.addWatch("/b", w1);
        manager.addWatch("/a", w2); // w2 condivide "/a" con w1.
        manager.addWatch("/c", w2); // w2 osserva anche un path estraneo.

        manager.removeWatcher(w1);

        awaitWatcherRemoval(w1, "/a", "/b"); // Devono sparire entrambe le coppie di w1.
        assertTrue(manager.containsWatcher("/a", w2)); // Rimane la coppia sul path condiviso.
        assertTrue(manager.containsWatcher("/c", w2)); // Rimane la coppia sul path estraneo.
        assertEquals(2, manager.size()); // Delle quattro coppie iniziali rimangono le due di w2.
    }
}
