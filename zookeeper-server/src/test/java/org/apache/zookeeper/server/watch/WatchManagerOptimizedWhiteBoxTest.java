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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.zookeeper.server.ServerCnxn;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class WatchManagerOptimizedWhiteBoxTest {

    private final WatchManagerOptimized manager = new WatchManagerOptimized();

    @AfterEach
    void tearDown() {
        manager.shutdown();
    }

    @Test
    void addWatchRejectsStaleConnection() {
        ServerCnxn connection = mock(ServerCnxn.class);
        // WB1 addWatch: simulo una connessione già marcata come stale
        when(connection.isStale()).thenReturn(true); //Quando chiedo a questa connessione mockata se è stale, risponde true

        //in questo modo quando chiamo addWatch, che a usa volta chiama connection.isStale() riceve il true precedente e va nel ramo mancante
        boolean added = manager.addWatch("/a", connection);

        assertFalse(added);
        assertEquals(0, manager.size()); // Verifico che il manager sia rimasto vuoto.
    }

    @Test
    void addWatchRegistersActiveConnection() {
        ServerCnxn connection = mock(ServerCnxn.class);
        // WB2 addWatch: simulo una connessione ancora attiva
        when(connection.isStale()).thenReturn(false);

        boolean added = manager.addWatch("/a", connection);

        assertTrue(added);
        // Il path esiste già: la stessa coppia non viene aggiunta due volte
        assertFalse(manager.addWatch("/a", connection));
        assertEquals(1, manager.size());
        assertTrue(manager.containsWatcher("/a", connection)); // Verifico la registrazione su /a.
    }
}
