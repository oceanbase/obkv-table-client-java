/*-
 * #%L
 * OBKV Table Client Framework
 * %%
 * Copyright (C) 2021 OceanBase
 * %%
 * OBKV Table Client Framework is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 * #L%
 */

package com.alipay.oceanbase.rpc.location;

import com.alipay.oceanbase.rpc.ObVersionInfo;
import com.alipay.oceanbase.rpc.exception.ObTableEntryRefreshException;
import com.alipay.oceanbase.rpc.location.model.ObServerAddr;
import com.alipay.oceanbase.rpc.location.model.ObUserAuth;
import com.alipay.oceanbase.rpc.location.model.TableEntryKey;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.*;

public class LocationUtilMetadataVersionTest {
    private final ObServerAddr server = new ObServerAddr("127.0.0.1", 2881, 2882);
    private final TableEntryKey key = TableEntryKey.getDummyEntryKey("cluster", "tenant");
    private final ObUserAuth auth = new ObUserAuth("user", "password");
    private List<Driver> drivers;
    private Driver driver;
    private long tableId = 1;
    private int probes;
    private boolean closed;
    private String partitionSql;

    private static <T> T proxy(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] { type },
            handler));
    }

    @Before
    public void setup() throws Exception {
        Class.forName(LocationUtil.class.getName());
        drivers = Collections.list(DriverManager.getDrivers());
        for (Driver original : drivers) {
            DriverManager.deregisterDriver(original);
        }
        driver = proxy(Driver.class, (d, method, args) -> {
            if ("connect".equals(method.getName())) {
                return proxy(Connection.class, (c, call, params) -> {
                    if ("close".equals(call.getName())) {
                        closed = true;
                    } else if ("prepareStatement".equals(call.getName())) {
                        return statement((String) params[0]);
                    }
                    return null;
                });
            }
            return null;
        });
        DriverManager.registerDriver(driver);
    }

    @After
    public void restoreDrivers() throws Exception {
        DriverManager.deregisterDriver(driver);
        for (Driver original : drivers) {
            DriverManager.registerDriver(original);
        }
    }

    private PreparedStatement statement(String sql) {
        boolean partition = sql.contains("__all_virtual_proxy_partition_info");
        if (partition) {
            partitionSql = sql;
        } else if (sql.contains("OB_VERSION()")) {
            probes++;
        }
        return proxy(PreparedStatement.class, (s, method, args) -> {
            if (!"executeQuery".equals(method.getName())) {
                return null;
            }
            // One active replica for the dummy table, no partition rows.
            boolean[] available = { !partition };
            return proxy(ResultSet.class, (r, read, columns) -> {
                switch (read.getName()) {
                    case "next":
                        boolean next = available[0];
                        available[0] = false;
                        return next;
                    case "getString":
                        if ("CLUSTER_VERSION".equals(columns[0])) {
                            return "4.4.2.3";
                        }
                        return "status".equals(columns[0]) ? "active" : "127.0.0.1";
                    case "getLong":
                        if ("table_id".equals(columns[0])) {
                            return tableId;
                        }
                        return "stop_time".equals(columns[0]) ? 0L : 1L;
                    case "getInt":
                        return "replica_type".equals(columns[0]) ? 0 : 1;
                    default:
                        return null;
                }
            });
        });
    }

    @Test
    public void invalidRootDoesNotPublishProbedVersion() throws Exception {
        tableId = 0;
        AtomicReference<ObVersionInfo> published = new AtomicReference<>();
        try {
            LocationUtil.loadTableEntryRandomly(server, key, 100, 100, auth, true,
                ObVersionInfo.UNKNOWN, published::set);
            fail("invalid root accepted");
        } catch (ObTableEntryRefreshException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains("table entry is invalid"));
        }
        assertEquals(1, probes);
        assertTrue(partitionSql.contains("spare1 as schema_version"));
        assertTrue(closed);
        assertNull(published.get());
    }

    @Test
    public void validatedRootPublishesVersionOnceAndRefreshReusesIt() throws Exception {
        List<ObVersionInfo> published = new ArrayList<>();
        LocationUtil.loadTableEntryRandomly(server, key, 100, 100, auth, false,
            ObVersionInfo.UNKNOWN, published::add);
        assertEquals(Collections.singletonList(LocationUtil.parseObVersionFromSQL("4.4.2.3")),
            published);
        assertTrue(closed);

        closed = false;
        partitionSql = null;
        LocationUtil.loadTableEntryRandomly(server, key, 100, 100, auth, true, published.get(0), null);
        assertEquals(1, probes);
        assertTrue(partitionSql.contains("spare1 as schema_version"));
        assertTrue(closed);
    }

    @Test
    public void knownOldVersionSkipsProbeAndSchemaColumn() throws Exception {
        ObVersionInfo old = LocationUtil.parseObVersionFromSQL("4.2.1.0");
        assertTrue(LocationUtil.loadTableEntryRandomly(server, key, 100, 100, auth, true, old,
            null).isValid());
        assertEquals(0, probes);
        assertFalse(partitionSql.contains("spare1 as schema_version"));
        assertTrue(closed);
    }

    @Test
    public void legacyEntryPointProbesOnItsOwnConnection() throws Exception {
        assertTrue(LocationUtil.loadTableEntryRandomly(server, key, 100, 100, auth, true).isValid());
        assertEquals(1, probes);
        assertTrue(partitionSql.contains("spare1 as schema_version"));
        assertTrue(closed);
    }
}
